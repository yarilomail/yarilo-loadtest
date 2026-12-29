// Package sievedrv is the ManageSieve driver (RFC 5804): persistent sessions
// that store, read, list and activate the client's own scripts, and check
// that what the server answers is what the client stored.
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
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/yarilomail/yarilo-loadtest/internal/conncut"
	"github.com/yarilomail/yarilo-loadtest/internal/stats"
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
	d := &Driver{cfg: cfg, weights: cfg.Profile.weights()}
	if len(d.weights) == 0 {
		return nil, fmt.Errorf("managesieve: every command has zero weight")
	}
	return d, nil
}

// session is one client's connection and what it stored.
type session struct {
	user string
	cl   *client
	// stored is the content of each script as this client last put it; a
	// script not put yet is absent.
	stored map[string]string
	// version makes each put of a script differ from the one before.
	version int
	last    string
}

// RunClient is one persistent client: it logs in once and issues commands
// over the same connection until the run ends. A failed command drops the
// session; the next call logs in again.
func (d *Driver) RunClient(ctx context.Context, id int, c *stats.Collector) error {
	s := &session{user: d.cfg.Users[id%len(d.cfg.Users)], stored: map[string]string{}}
	defer func() {
		if s.cl != nil {
			s.cl.close()
		}
	}()
	if err := d.connect(ctx, s, c); err != nil {
		if ctx.Err() == nil {
			dropped(id, s, err)
		}
		return err
	}
	for ctx.Err() == nil {
		if err := d.step(id, s, c); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			dropped(id, s, err)
			return err
		}
	}
	return nil
}

// dropped logs why a client lost its session, with the time, so a run across
// a server restart can be read against the restart.
func dropped(id int, s *session, err error) {
	slog.Info("managesieve: session dropped, the client logs in again", "client", id, "user", s.user,
		"command", s.last, "err", err.Error(), "at", time.Now().UTC().Format(time.RFC3339Nano))
}

func (d *Driver) connect(ctx context.Context, s *session, c *stats.Collector) error {
	s.last = "connect"
	t0 := time.Now()
	cl, err := dial(ctx, d.cfg)
	c.Observe("connect", time.Since(t0), err)
	if err != nil {
		return err
	}
	s.cl = cl
	s.last = "greeting"
	t0 = time.Now()
	_, err = cl.reply()
	c.Observe("greeting", time.Since(t0), err)
	if err != nil {
		return err
	}
	if d.cfg.StartTLS {
		s.last = "STARTTLS"
		t0 = time.Now()
		err = cl.startTLS(d.cfg)
		c.Observe("STARTTLS", time.Since(t0), err)
		if err != nil {
			return err
		}
	}
	s.last = "AUTHENTICATE"
	t0 = time.Now()
	plain := base64.StdEncoding.EncodeToString([]byte("\x00" + s.user + "\x00" + d.cfg.Password))
	_, err = cl.do(`AUTHENTICATE "PLAIN" "` + plain + `"`)
	c.Observe("AUTHENTICATE", time.Since(t0), err)
	if err != nil {
		return fmt.Errorf("managesieve: login %s: %w", s.user, err)
	}
	return nil
}

// scriptName is the k-th script of client id.
func scriptName(id, k int) string { return fmt.Sprintf("loadtest-%d-%d", id, k) }

// script is a valid Sieve script that names its client and version, padded
// to about size bytes.
func script(id, version, size int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "require \"fileinto\";\r\n# loadtest client %d version %d\r\n", id, version)
	fmt.Fprintf(&b, "if header :contains \"subject\" \"loadtest-%d-%d\" { fileinto \"INBOX\"; }\r\n", id, version)
	for b.Len()+4 < size {
		b.WriteString("# " + strings.Repeat("x", min(70, size-b.Len()-4)) + "\r\n")
	}
	return b.String()
}

// step issues one command of the profile. A command that reads a script the
// client has not stored stores it first: there is nothing to check before.
func (d *Driver) step(id int, s *session, c *stats.Collector) error {
	n := d.seq.Add(1) - 1
	cmd := pick(d.weights, n)
	name := scriptName(id, int(n)%d.cfg.Scripts)
	if _, ok := s.stored[name]; !ok && cmd != cmdNoop && cmd != cmdHaveSpace && cmd != cmdCheck {
		cmd = cmdPut
	}
	s.last = string(cmd)
	t0 := time.Now()
	err := d.run(id, s, cmd, name)
	c.Observe(string(cmd), time.Since(t0), err)
	return err
}

func (d *Driver) run(id int, s *session, cmd command, name string) error {
	cl := s.cl
	switch cmd {
	case cmdPut:
		s.version++
		body := script(id, s.version, d.cfg.ScriptSize)
		if _, err := cl.do(fmt.Sprintf("PUTSCRIPT %q {%d+}\r\n%s", name, len(body), body)); err != nil {
			return err
		}
		s.stored[name] = body
		return nil
	case cmdGet:
		lines, err := cl.do(fmt.Sprintf("GETSCRIPT %q", name))
		if err != nil {
			return err
		}
		if got := strings.Join(lines, ""); got != s.stored[name] {
			return fmt.Errorf("managesieve: GETSCRIPT %s answered other content than this client stored (%d bytes, stored %d)", name, len(got), len(s.stored[name]))
		}
		return nil
	case cmdList:
		lines, err := cl.do("LISTSCRIPTS")
		if err != nil {
			return err
		}
		listed := map[string]bool{}
		for _, l := range lines {
			if q, err := strconv.Unquote(strings.Fields(l + " ")[0]); err == nil {
				listed[q] = true
			}
		}
		for want := range s.stored {
			if !listed[want] {
				return fmt.Errorf("managesieve: LISTSCRIPTS does not list %s, which this client stored", want)
			}
		}
		return nil
	case cmdActivate:
		_, err := cl.do(fmt.Sprintf("SETACTIVE %q", name))
		return err
	case cmdCheck:
		body := script(id, 0, d.cfg.ScriptSize)
		_, err := cl.do(fmt.Sprintf("CHECKSCRIPT {%d+}\r\n%s", len(body), body))
		return err
	case cmdHaveSpace:
		_, err := cl.do(fmt.Sprintf("HAVESPACE %q %d", name, max(d.cfg.ScriptSize, 1)))
		return err
	default:
		_, err := cl.do("NOOP")
		return err
	}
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
		return nil, fmt.Errorf("managesieve: %s: %w", shown(cmd), err)
	}
	if _, err := io.WriteString(c.conn, cmd+"\r\n"); err != nil {
		return nil, fmt.Errorf("managesieve: write %s: %w", shown(cmd), err)
	}
	lines, err := c.reply()
	if err != nil {
		return lines, fmt.Errorf("managesieve: %s: %w", shown(cmd), err)
	}
	return lines, nil
}

// errReply is a reply that ended with NO or BYE.
var errReply = errors.New("refused")

// reply reads up to the line that ends a reply: OK, NO or BYE. A literal's
// content is one entry, read by its count, so a script line that starts with
// OK does not end the reply.
func (c *client) reply() ([]string, error) {
	var lines []string
	for {
		line, err := c.br.ReadString('\n')
		if err != nil {
			return lines, fmt.Errorf("read: %w", err)
		}
		up := strings.ToUpper(line)
		switch {
		case strings.HasPrefix(up, "OK"):
			return lines, nil
		case strings.HasPrefix(up, "NO"), strings.HasPrefix(up, "BYE"):
			return lines, fmt.Errorf("%w: %s", errReply, strings.TrimRight(line, "\r\n"))
		}
		if n, ok := literalSize(line); ok {
			p := make([]byte, n)
			if _, err := io.ReadFull(c.br, p); err != nil {
				return lines, fmt.Errorf("read literal: %w", err)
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
