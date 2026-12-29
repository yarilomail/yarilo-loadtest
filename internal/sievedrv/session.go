package sievedrv

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/yarilomail/yarilo-loadtest/internal/stats"
)

// session is one client's connection and what it knows of its own scripts.
type session struct {
	id   int
	user string
	cl   *client
	col  *stats.Collector
	// names is the current name of each script slot; a rename moves a slot
	// between its two names.
	names []string
	// held is every script of the client the server holds, with the contents
	// it can have; an empty list is a script whose content is not known.
	held map[string][]string
	// gone is what this session deleted or renamed away.
	gone    map[string]bool
	version int
	last    string
}

// RunClient is one persistent client: it logs in once and issues commands
// over the same connection until the run ends. A lost session returns; the
// next call logs in again.
func (d *Driver) RunClient(ctx context.Context, id int, c *stats.Collector) error {
	s := &session{id: id, user: d.cfg.Users[id%len(d.cfg.Users)], col: c,
		names: make([]string, d.cfg.Scripts), held: map[string][]string{}, gone: map[string]bool{}}
	for k := range s.names {
		s.names[k] = scriptName(id, k)
	}
	defer func() {
		if s.cl != nil {
			s.cl.close()
		}
	}()
	if err := d.connect(ctx, s); err != nil {
		if ctx.Err() == nil {
			dropped(s, err)
		}
		return err
	}
	for ctx.Err() == nil {
		if err := d.step(s); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			dropped(s, err)
			return err
		}
	}
	return nil
}

// dropped logs why a client lost its session, with the time, so a run across
// a server restart can be read against the restart.
func dropped(s *session, err error) {
	slog.Info("managesieve: session lost, the client logs in again", "client", s.id, "user", s.user,
		"command", s.last, "err", err.Error(), "at", time.Now().UTC().Format(time.RFC3339Nano))
}

func (d *Driver) connect(ctx context.Context, s *session) error {
	c := s.col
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
	plain := base64.StdEncoding.EncodeToString([]byte("\x00" + s.user + "\x00" + d.cfg.Password))
	if _, err := s.call("AUTHENTICATE", `AUTHENTICATE "PLAIN" "`+plain+`"`); err != nil {
		return fmt.Errorf("managesieve: login %s: %w", s.user, err)
	}
	return s.adopt()
}

// adopt takes the client's scripts an earlier session left on the server:
// their names are known, their content is not.
func (s *session) adopt() error {
	s.last = "LISTSCRIPTS"
	listed, err := s.list()
	if err != nil {
		return err
	}
	for name := range listed {
		k, ok := s.slot(name)
		if !ok {
			continue
		}
		s.held[name] = nil
		if s.names[k] != name {
			if _, both := listed[s.names[k]]; !both {
				s.names[k] = name
			}
		}
	}
	for k := range s.names {
		s.unpair(k, listed)
	}
	return nil
}

// unpair keeps one name of a slot that has both on the server, the active one
// if either is, and deletes the other: a pair refuses every rename (#71).
func (s *session) unpair(k int, listed map[string]bool) {
	base := scriptName(s.id, k)
	active, ok := listed[base+"-r"]
	if _, both := listed[base]; !both || !ok {
		return
	}
	keep, drop := base, base+"-r"
	if active {
		keep, drop = drop, keep
	}
	if _, err := s.call("DELETESCRIPT pair", fmt.Sprintf("DELETESCRIPT %q", drop)); err != nil {
		slog.Warn("managesieve: a slot keeps both its names, one could not be deleted", "client", s.id, "user", s.user, "name", drop, "err", err.Error())
		return
	}
	delete(s.held, drop)
	s.gone[drop] = true
	s.names[k] = keep
}

// slot is the slot of one of this client's script names.
func (s *session) slot(name string) (int, bool) {
	rest, ok := strings.CutPrefix(name, fmt.Sprintf("loadtest-%d-", s.id))
	if !ok {
		return 0, false
	}
	k, err := strconv.Atoi(strings.TrimSuffix(rest, "-r"))
	return k, err == nil && k >= 0 && k < len(s.names)
}

// scriptName is the k-th script of client id.
func scriptName(id, k int) string { return fmt.Sprintf("loadtest-%d-%d", id, k) }

// renamed is the other name of a slot.
func renamed(name string) string {
	if base, ok := strings.CutSuffix(name, "-r"); ok {
		return base
	}
	return name + "-r"
}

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

// call issues one command and times it in the row of its name.
func (s *session) call(row, line string) ([]string, error) {
	t0 := time.Now()
	lines, err := s.cl.do(line)
	s.col.Observe(row, time.Since(t0), err)
	return lines, err
}

// step issues one command of the profile. A NO and a wrong answer leave the
// session going; only a lost session returns an error.
func (d *Driver) step(s *session) error {
	n := d.seq.Add(1) - 1
	cmd := pick(d.weights, n)
	k := int(n % uint64(d.cfg.Scripts))
	switch cmd {
	case cmdActivate:
		k = 0
	case cmdDelete:
		// The first slot is never deleted: it may be the active script.
		k = 1 + int(n%uint64(d.cfg.Scripts-1))
	}
	name := s.names[k]
	held, present := s.held[name]
	switch {
	case cmd == cmdGet && len(held) == 0, (cmd == cmdActivate || cmd == cmdDelete || cmd == cmdRename) && !present:
		cmd = cmdPut
	}
	s.last = string(cmd)
	err := d.run(s, cmd, k)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, errWrong):
		slog.Warn("managesieve: wrong answer, the session goes on", "client", s.id, "user", s.user, "err", err.Error())
		return nil
	case errors.Is(err, errNo):
		slog.Info("managesieve: command refused, the session goes on", "client", s.id, "user", s.user, "err", err.Error())
		return nil
	}
	return err
}

func (d *Driver) run(s *session, cmd command, k int) error {
	name := s.names[k]
	switch cmd {
	case cmdPut:
		s.version++
		body := script(s.id, s.version, d.cfg.ScriptSize)
		old, existed := s.held[name]
		_, err := s.call(string(cmd), fmt.Sprintf("PUTSCRIPT %q {%d+}\r\n%s", name, len(body), body))
		if err == nil {
			s.held[name] = []string{body}
			delete(s.gone, name)
			return nil
		}
		if !tryLater(err) {
			return err
		}
		if existed {
			// A listing cannot tell the old content from the new.
			return s.settle(err, func() (bool, error) {
				got, gerr := s.get(name)
				if gerr != nil {
					return false, gerr
				}
				switch {
				case got == body:
					return true, nil
				case len(old) == 0 || slices.Contains(old, got):
					s.held[name] = []string{got}
					return false, nil
				}
				return false, fmt.Errorf("managesieve: GETSCRIPT %s after TRYLATER answered neither the old nor the new content: %w", name, errWrong)
			}, func() { s.held[name] = []string{body} })
		}
		return s.settle(err, s.listedAs(map[string]bool{name: true}), func() {
			s.held[name] = []string{body}
			delete(s.gone, name)
		})
	case cmdGet:
		got, err := s.get(name)
		if err != nil {
			return err
		}
		if !slices.Contains(s.held[name], got) {
			err = fmt.Errorf("managesieve: GETSCRIPT %s answered other content than this client stored (%d bytes): %w", name, len(got), errWrong)
			s.col.Observe("GETSCRIPT check", 0, err)
			return err
		}
		s.held[name] = []string{got}
		s.col.Observe("GETSCRIPT check", 0, nil)
		return nil
	case cmdList:
		listed, err := s.list()
		if err != nil {
			return err
		}
		err = s.checkListing(listed)
		s.col.Observe("LISTSCRIPTS check", 0, err)
		return err
	case cmdActivate:
		_, err := s.call(string(cmd), fmt.Sprintf("SETACTIVE %q", name))
		if !tryLater(err) {
			return err
		}
		return s.settle(err, func() (bool, error) {
			listed, lerr := s.list()
			return listed[name], lerr
		}, func() {})
	case cmdDelete:
		_, err := s.call(string(cmd), fmt.Sprintf("DELETESCRIPT %q", name))
		done := func() {
			delete(s.held, name)
			s.gone[name] = true
		}
		if err == nil {
			done()
			return nil
		}
		if !tryLater(err) {
			return err
		}
		return s.settle(err, s.listedAs(map[string]bool{name: false}), done)
	case cmdRename:
		to := renamed(name)
		_, err := s.call(string(cmd), fmt.Sprintf("RENAMESCRIPT %q %q", name, to))
		done := func() {
			s.held[to] = s.held[name]
			delete(s.held, name)
			s.gone[name] = true
			delete(s.gone, to)
			s.names[k] = to
		}
		if err == nil {
			done()
			return nil
		}
		if !tryLater(err) {
			return err
		}
		return s.settle(err, s.listedAs(map[string]bool{name: false, to: true}), done)
	case cmdCheck:
		body := script(s.id, 0, d.cfg.ScriptSize)
		_, err := s.call(string(cmd), fmt.Sprintf("CHECKSCRIPT {%d+}\r\n%s", len(body), body))
		return err
	case cmdHaveSpace:
		_, err := s.call(string(cmd), fmt.Sprintf("HAVESPACE %q %d", name, max(d.cfg.ScriptSize, 1)))
		return err
	default:
		_, err := s.call(string(cmd), "NOOP")
		return err
	}
}

// tryLater is a NO (TRYLATER): the server cannot say whether the command ran.
func tryLater(err error) bool {
	var r *refusal
	return errors.As(err, &r) && r.code == "TRYLATER"
}

// settle finds out whether a command refused with TRYLATER ran, records it in
// the rows "TRYLATER done" and "TRYLATER not done", and applies it if it did.
func (s *session) settle(refused error, ran func() (bool, error), apply func()) error {
	done, err := ran()
	if errors.Is(err, errWrong) {
		s.col.Observe("TRYLATER check", 0, err)
	}
	if err != nil {
		return err
	}
	row := "TRYLATER not done"
	if done {
		apply()
		row = "TRYLATER done"
	}
	s.col.Observe(row, 0, nil)
	slog.Info("managesieve: TRYLATER settled", "client", s.id, "user", s.user, "command", s.last, "done", done)
	return refused
}

// listedAs settles by a listing: done when each name is listed or not as
// given, not done when each is the other way round.
func (s *session) listedAs(want map[string]bool) func() (bool, error) {
	return func() (bool, error) {
		listed, err := s.list()
		if err != nil {
			return false, err
		}
		done, notDone := true, true
		for name, in := range want {
			_, got := listed[name]
			done = done && got == in
			notDone = notDone && got != in
		}
		if !done && !notDone {
			return false, fmt.Errorf("managesieve: LISTSCRIPTS after TRYLATER shows the command half done: %w", errWrong)
		}
		return done, nil
	}
}

func (s *session) get(name string) (string, error) {
	lines, err := s.call(string(cmdGet), fmt.Sprintf("GETSCRIPT %q", name))
	if err != nil {
		return "", err
	}
	return strings.Join(lines, ""), nil
}

// list is the server's listing: each script name and whether it is active.
func (s *session) list() (map[string]bool, error) {
	lines, err := s.call(string(cmdList), "LISTSCRIPTS")
	if err != nil {
		return nil, err
	}
	listed := map[string]bool{}
	for _, l := range lines {
		quoted, rest, _ := strings.Cut(l, " ")
		if q, err := strconv.Unquote(quoted); err == nil {
			listed[q] = strings.EqualFold(strings.TrimSpace(rest), "ACTIVE")
		}
	}
	return listed, nil
}

// checkListing holds the listing against what the client knows of its own
// scripts.
func (s *session) checkListing(listed map[string]bool) error {
	for name := range s.held {
		if _, ok := listed[name]; !ok {
			return fmt.Errorf("managesieve: LISTSCRIPTS does not list %s, which this client stored: %w", name, errWrong)
		}
	}
	for name := range s.gone {
		if _, ok := listed[name]; ok {
			return fmt.Errorf("managesieve: LISTSCRIPTS lists %s, which this client removed: %w", name, errWrong)
		}
	}
	return nil
}
