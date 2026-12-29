package pop3drv

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/yarilomail/yarilo-loadtest/internal/stats"
)

// Held runs one held session: a session that lasts Hold, so a backend restart
// falls inside it, and checks what the server says against what it said at
// the start.
//
// Client id owns user id: two sessions of one user would wait on the maildrop
// lock, so a held run needs one user per client.
func (d *Driver) Held(ctx context.Context, id int, c *stats.Collector) error {
	user := d.cfg.Users[id%len(d.cfg.Users)]
	h := &held{d: d, id: id, user: user, col: c, deleted: map[int]bool{}}
	cl, err := d.login(ctx, c, user)
	if err != nil {
		return err
	}
	defer func() { cl.close() }()
	h.cl = cl
	if h.start, err = cl.uidl(c, "UIDL"); err != nil {
		return err
	}
	for n := range h.start {
		h.order = append(h.order, n)
	}
	// Newest first, as a client fetching what arrived works through it.
	slices.SortFunc(h.order, func(a, b int) int { return b - a })

	until := time.Now().Add(d.cfg.Hold)
	for step := 0; time.Now().Before(until); step++ {
		if !pause(ctx, d.cfg.Pace) {
			return nil
		}
		if err := h.step(step); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if errors.Is(err, errRefused) || errors.Is(err, errWrong) {
				continue
			}
			h.ended(false)
			h.check(ctx, "drop check", false)
			return err
		}
	}
	if ctx.Err() != nil {
		return nil
	}
	if err := cl.cmd(c, "QUIT", "QUIT"); err != nil {
		// A QUIT with no reply may or may not have run its update.
		h.ended(false)
		return err
	}
	h.ended(true)
	h.check(ctx, "QUIT check", true)
	return nil
}

// errWrong is an answer that differs from what the session saw at its start.
var errWrong = errors.New("wrong answer")

type held struct {
	d     *Driver
	id    int
	user  string
	col   *stats.Collector
	cl    *client
	start map[int]string
	order []int
	next  int
	// deleted is what this session marked with DELE.
	deleted   map[int]bool
	retrieved []string
}

// step is one command of the cycle RETR, UIDL check, STAT check, NOOP. With
// Delete, every second message retrieved is marked.
func (h *held) step(step int) error {
	switch step % 4 {
	case 0:
		if h.next >= len(h.order) || len(h.retrieved) >= h.d.cfg.MessagesPerSession {
			return h.cl.cmd(h.col, "NOOP", "NOOP")
		}
		n := h.order[h.next]
		h.next++
		if err := h.cl.retr(h.col, n); err != nil {
			return err
		}
		h.retrieved = append(h.retrieved, h.start[n])
		if !h.d.cfg.Delete || len(h.retrieved)%2 == 1 {
			return nil
		}
		if err := h.cl.cmd(h.col, "DELE", "DELE "+strconv.Itoa(n)); err != nil {
			return err
		}
		h.deleted[n] = true
		return nil
	case 1:
		got, err := h.cl.uidl(h.col, "UIDL")
		if err != nil {
			return err
		}
		return h.observe("UIDL check", h.numbering(got))
	case 2:
		count, err := h.cl.stat(h.col)
		if err != nil {
			return err
		}
		var werr error
		if want := len(h.start) - len(h.deleted); count != want {
			werr = fmt.Errorf("pop3: STAT counts %d messages, want %d (%d at the start, %d marked deleted): %w", count, want, len(h.start), len(h.deleted), errWrong)
		}
		return h.observe("STAT check", werr)
	default:
		return h.cl.cmd(h.col, "NOOP", "NOOP")
	}
}

// numbering holds a UIDL listing in the session against the one at its
// start: the same number names the same message, and a marked one is hidden.
func (h *held) numbering(got map[int]string) error {
	for n, uid := range h.start {
		g, listed := got[n]
		switch {
		case h.deleted[n] && listed:
			return fmt.Errorf("pop3: UIDL lists message %d, which this session deleted: %w", n, errWrong)
		case !h.deleted[n] && !listed:
			return fmt.Errorf("pop3: UIDL leaves out message %d (%s): %w", n, uid, errWrong)
		case listed && g != uid:
			return fmt.Errorf("pop3: UIDL numbers %s as %d, which was %s at the start: %w", g, n, uid, errWrong)
		}
	}
	for n := range got {
		if _, ok := h.start[n]; !ok {
			return fmt.Errorf("pop3: UIDL lists message %d, not there at the start: %w", n, errWrong)
		}
	}
	return nil
}

func (h *held) observe(row string, err error) error {
	h.col.Observe(row, 0, err)
	if err != nil {
		slog.Warn("pop3: wrong answer, the session goes on", "client", h.id, "user", h.user, "err", err.Error())
	}
	return err
}

// ended logs what the session retrieved and deleted, for a check of the read
// marks after the run.
func (h *held) ended(quit bool) {
	var deleted []string
	for n := range h.deleted {
		deleted = append(deleted, h.start[n])
	}
	slog.Info("pop3: held session ended", "client", h.id, "user", h.user, "quit", quit,
		"retrieved", strings.Join(h.retrieved, ","), "deleted", strings.Join(deleted, ","),
		"at", time.Now().UTC().Format(time.RFC3339Nano))
}

// check logs in again and holds the maildrop against the start: after a QUIT
// exactly the deleted messages are gone, after a lost session none is. Mail
// that arrived since is not counted.
func (h *held) check(ctx context.Context, row string, quit bool) {
	t0 := time.Now()
	err := h.recheck(ctx, quit)
	h.col.Observe(row, time.Since(t0), err)
	if err != nil {
		slog.Warn("pop3: "+row+" failed", "client", h.id, "user", h.user, "err", err.Error())
	}
}

func (h *held) recheck(ctx context.Context, quit bool) error {
	// The check's own commands stay out of the run's rows.
	scratch := stats.New()
	var cl *client
	var err error
	// A lost session may hold the maildrop lock until the server notices.
	for until := time.Now().Add(h.d.cfg.Timeout); ; {
		cl, err = h.d.login(ctx, scratch, h.user)
		if err == nil || !errors.Is(err, errRefused) || time.Now().After(until) || !pause(ctx, h.d.cfg.Pace) {
			break
		}
	}
	if err != nil {
		return err
	}
	defer cl.close()
	got, err := cl.uidl(scratch, "UIDL")
	if err != nil {
		return err
	}
	present := map[string]bool{}
	for _, uid := range got {
		present[uid] = true
	}
	for n, uid := range h.start {
		gone := quit && h.deleted[n]
		switch {
		case gone && present[uid]:
			return fmt.Errorf("pop3: %s is still there after the QUIT of the session that deleted it: %w", uid, errWrong)
		case !gone && !present[uid]:
			return fmt.Errorf("pop3: %s is gone, and no QUIT deleted it: %w", uid, errWrong)
		}
	}
	return cl.cmd(scratch, "QUIT", "QUIT")
}

// login opens a session for user.
func (d *Driver) login(ctx context.Context, col *stats.Collector, user string) (*client, error) {
	t0 := time.Now()
	cl, err := dial(ctx, d.cfg)
	col.Observe("connect", time.Since(t0), err)
	if err != nil {
		return nil, err
	}
	if err = cl.greeting(col); err == nil {
		if err = cl.cmd(col, "USER", "USER "+user); err == nil {
			err = cl.cmd(col, "PASS", "PASS "+d.cfg.Password)
		}
	}
	if err != nil {
		cl.close()
		return nil, err
	}
	return cl, nil
}

// uidl reads the unique-id listing: message number to unique id.
func (c *client) uidl(col *stats.Collector, row string) (map[int]string, error) {
	t0 := time.Now()
	lines, err := c.lines("UIDL")
	col.Observe(row, time.Since(t0), err)
	if err != nil {
		return nil, err
	}
	out := map[int]string{}
	for _, l := range lines {
		f := strings.Fields(l)
		if len(f) != 2 {
			return nil, fmt.Errorf("pop3: UIDL line %q is not a number and an id", l)
		}
		n, cerr := strconv.Atoi(f[0])
		if cerr != nil {
			return nil, fmt.Errorf("pop3: UIDL line %q is not a number and an id", l)
		}
		out[n] = f[1]
	}
	return out, nil
}

// lines issues a multiline command and returns its lines, unstuffed.
func (c *client) lines(line string) ([]string, error) {
	if err := c.send(line); err != nil {
		return nil, err
	}
	if _, err := c.readStatus(); err != nil {
		return nil, err
	}
	var out []string
	for {
		l, err := c.br.ReadString('\n')
		if err != nil {
			return out, fmt.Errorf("pop3: read multiline: %w", err)
		}
		l = strings.TrimRight(l, "\r\n")
		if l == "." {
			return out, nil
		}
		out = append(out, strings.TrimPrefix(l, "."))
	}
}

// pause waits d, false when the run ends first.
func pause(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
