// Package sievedrv is the ManageSieve driver (RFC 5804): persistent sessions
// that store, read, list, activate, rename and delete the client's own
// scripts, and check that what the server answers is what the client stored.
//
// Persistent, as the IMAP driver is: a ManageSieve client stays connected
// while its user edits filters, and a session that lives through a server
// restart is what this driver exists to measure. A session per operation
// would measure the login path.
package sievedrv

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/yarilomail/yarilo-loadtest/internal/conncut"
)

// Config describes a ManageSieve run.
type Config struct {
	Addr     string
	Users    []string
	Password string
	// StartTLS upgrades the connection before the login, as port 4190 asks.
	StartTLS bool
	Insecure bool
	Timeout  time.Duration
	// Scripts is how many scripts each client keeps, named for the client, so
	// two clients of one user never write the same script.
	Scripts int
	// ScriptSize pads each script to about this many bytes.
	ScriptSize int
	Profile    Profile
}

// Driver runs persistent ManageSieve sessions.
type Driver struct {
	cfg     Config
	weights []weighted
	// seq numbers operations across all sessions, so the command mix is a
	// property of the run, not of one client.
	seq atomic.Uint64
}

func New(cfg Config) (*Driver, error) {
	if len(cfg.Users) == 0 {
		return nil, fmt.Errorf("managesieve: no users configured")
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 30 * time.Second
	}
	if cfg.Scripts < 1 {
		return nil, fmt.Errorf("managesieve: -scripts must be at least 1")
	}
	if cfg.ScriptSize < 0 {
		return nil, fmt.Errorf("managesieve: -script-size must not be negative")
	}
	if cfg.Profile == (Profile{}) {
		cfg.Profile = DefaultProfile()
	}
	if cfg.Profile.Delete > 0 && cfg.Scripts < 2 {
		return nil, fmt.Errorf("managesieve: delete needs -scripts 2 or more: the first script is the one SETACTIVE uses")
	}
	d := &Driver{cfg: cfg, weights: cfg.Profile.weights()}
	if len(d.weights) == 0 {
		return nil, fmt.Errorf("managesieve: every command has zero weight")
	}
	return d, nil
}

// client speaks as much ManageSieve as the driver needs.
type client struct {
	conn net.Conn
	br   *bufio.Reader
	cut  *conncut.Cut
	stop func() bool
	ctx  context.Context
	tout time.Duration
}

func dial(ctx context.Context, cfg Config) (*client, error) {
	d := net.Dialer{Timeout: cfg.Timeout}
	conn, err := d.DialContext(ctx, "tcp", cfg.Addr)
	if err != nil {
		return nil, fmt.Errorf("managesieve: dial %s: %w", cfg.Addr, err)
	}
	cut, stop := conncut.Watch(ctx, conn, cfg.Timeout)
	return &client{conn: conn, br: bufio.NewReaderSize(conn, 64<<10), cut: cut, stop: stop, ctx: ctx, tout: cfg.Timeout}, nil
}

func (c *client) close() {
	c.stop()
	c.conn.Close() //nolint:errcheck
}

// startTLS upgrades the connection and reads the capabilities the server
// sends again after the handshake (RFC 5804 §2.2).
func (c *client) startTLS(cfg Config) error {
	if _, err := c.do("STARTTLS"); err != nil {
		return err
	}
	host, _, err := net.SplitHostPort(cfg.Addr)
	if err != nil {
		host = cfg.Addr
	}
	c.stop()
	tc := tls.Client(c.conn, &tls.Config{
		ServerName:         host,
		InsecureSkipVerify: cfg.Insecure, //nolint:gosec // opt-in, for sandbox certs
		MinVersion:         tls.VersionTLS12,
	})
	c.conn = tc
	c.cut, c.stop = conncut.Watch(c.ctx, tc, c.tout)
	if err := c.cut.Arm(); err != nil {
		return err
	}
	if err := tc.HandshakeContext(c.ctx); err != nil {
		return fmt.Errorf("managesieve: TLS handshake: %w", err)
	}
	c.br = bufio.NewReaderSize(tc, 64<<10)
	_, err = c.reply()
	return err
}

// shown is a command as an error may print it: AUTHENTICATE without its
// credentials, a script command without its script.
func shown(cmd string) string {
	verb, _, _ := strings.Cut(cmd, " ")
	if strings.EqualFold(verb, "AUTHENTICATE") || strings.Contains(cmd, "\r\n") {
		return verb
	}
	return cmd
}

// do sends cmd and reads its reply: the lines before the OK, the literals
// inside them taken whole.
func (c *client) do(cmd string) ([]string, error) {
	if err := c.cut.Arm(); err != nil {
		return nil, fmt.Errorf("managesieve: %s: %w: %w", shown(cmd), errLost, err)
	}
	if _, err := io.WriteString(c.conn, cmd+"\r\n"); err != nil {
		return nil, fmt.Errorf("managesieve: write %s: %w: %w", shown(cmd), errLost, err)
	}
	lines, err := c.reply()
	if err != nil {
		return lines, fmt.Errorf("managesieve: %s: %w", shown(cmd), err)
	}
	return lines, nil
}

// The three outcomes of a command that did not end in OK.
var (
	// errNo is a NO: the command failed and the session goes on.
	errNo = errors.New("refused")
	// errLost is a BYE, the end of the stream or a timeout: the session is gone.
	errLost = errors.New("session lost")
	// errWrong is an answer that differs from what the client stored.
	errWrong = errors.New("wrong answer")
)

// refusal is a NO reply; code is its response code, such as TRYLATER.
type refusal struct {
	code string
	line string
}

func (r *refusal) Error() string        { return "refused: " + r.line }
func (r *refusal) Is(target error) bool { return target == errNo }

// responseCode is the first atom of a "(CODE ...)" after NO.
func responseCode(line string) string {
	rest := strings.TrimSpace(line[2:])
	if !strings.HasPrefix(rest, "(") {
		return ""
	}
	end := strings.IndexAny(rest, ") /")
	if end < 0 {
		return ""
	}
	return strings.ToUpper(rest[1:end])
}

// reply reads up to the line that ends a reply: OK, NO or BYE. A literal's
// content is one entry, read by its count, so a script line that starts with
// OK does not end the reply.
func (c *client) reply() ([]string, error) {
	var lines []string
	for {
		line, err := c.br.ReadString('\n')
		if err != nil {
			return lines, fmt.Errorf("%w: read: %w", errLost, err)
		}
		up := strings.ToUpper(line)
		text := strings.TrimRight(line, "\r\n")
		switch {
		case strings.HasPrefix(up, "OK"):
			return lines, nil
		case strings.HasPrefix(up, "NO"):
			return lines, &refusal{code: responseCode(text), line: text}
		case strings.HasPrefix(up, "BYE"):
			return lines, fmt.Errorf("%w: %s", errLost, text)
		}
		if n, ok := literalSize(line); ok {
			p := make([]byte, n)
			if _, err := io.ReadFull(c.br, p); err != nil {
				return lines, fmt.Errorf("%w: read literal: %w", errLost, err)
			}
			lines = append(lines, string(p))
			continue
		}
		lines = append(lines, strings.TrimRight(line, "\r\n"))
	}
}

// literalSize is the size of a literal that a line ends with: {n} or {n+}.
func literalSize(line string) (int, bool) {
	l := strings.TrimRight(line, "\r\n")
	if !strings.HasSuffix(l, "}") {
		return 0, false
	}
	open := strings.LastIndexByte(l, '{')
	if open < 0 {
		return 0, false
	}
	n, err := strconv.Atoi(strings.TrimSuffix(l[open+1:len(l)-1], "+"))
	return n, err == nil && n >= 0
}
