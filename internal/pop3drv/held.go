package pop3drv

import (
	"context"
	"crypto/sha256"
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
	h := &held{d: d, id: id, user: user, col: c, deleted: map[int]bool{}, ref: map[string][sha256.Size]byte{}}
	// The reference session sets read marks: every way out is logged.
	defer func() {
		if !h.logged {
			h.ended(false)
		}
	}()
	if err := h.reference(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	cl, err := d.login(ctx, c, user)
	if err != nil {
		return err
	}
	defer func() { cl.close() }()
	h.cl = cl
	if h.start, err = cl.uidl(c, "UIDL"); err != nil {
		return err
	}
	h.order = newestFirst(h.start)

	until := time.Now().Add(d.cfg.Hold)
	for step := 0; time.Now().Before(until); step++ {
		if !pause(ctx, d.cfg.Pace) {
			return nil
		}
		err := h.step(step)
		switch {
		case err == nil:
			h.refused = ""
			continue
		case ctx.Err() != nil:
			return nil
		case errors.Is(err, errRefused):
			h.refused = err.Error()
			continue
		case errors.Is(err, errWrong):
			continue
		}
		h.lost(err)
		h.ended(false)
		h.check(ctx, "drop check", false)
		return err
	}
	if ctx.Err() != nil {
		return nil
	}
	h.last = "QUIT"
	if err := cl.cmd(c, "QUIT", "QUIT"); err != nil {
		// A QUIT with no reply may or may not have run its update.
		h.lost(err)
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
	// ref is the digest of each message as the reference session read it.
	ref        map[string][sha256.Size]byte
	readBefore []string
	// last is the command in flight; refused the -ERR line of the last
	// command when it failed.
	last    string
	refused string
	logged  bool
}

// reference reads, in a short session before the held one, the messages the
// held session will retrieve, as the digests its RETR replies must match. It
// removes nothing, so the checks after QUIT and after a drop do not see it.
func (h *held) reference(ctx context.Context) error {
	t0 := time.Now()
	err := h.readReference(ctx)
	h.col.Observe("RETR reference", time.Since(t0), err)
	return err
}

func (h *held) readReference(ctx context.Context) error {
	scratch := stats.New()
	cl, err := h.d.loginWhenFree(ctx, scratch, h.user)
	if err != nil {
		return err
	}
	defer cl.close()
	listing, err := cl.uidl(scratch, "UIDL")
	if err != nil {
		return err
	}
	for _, n := range newestFirst(listing) {
		if len(h.readBefore) >= h.d.cfg.MessagesPerSession {
			break
		}
		sum, err := cl.body(scratch, n)
		if err != nil {
			return err
		}
		h.ref[listing[n]] = sum
		h.readBefore = append(h.readBefore, listing[n])
	}
	return cl.cmd(scratch, "QUIT", "QUIT")
}

// newestFirst is the message numbers of a listing, newest first, as a client
// fetching what arrived works through them.
func newestFirst(listing map[int]string) []int {
	var out []int
	for n := range listing {
		out = append(out, n)
	}
	slices.SortFunc(out, func(a, b int) int { return b - a })
	return out
}

// lost logs why the session was lost, with the -ERR line it ended after.
func (h *held) lost(err error) {
	slog.Info("pop3: session lost, the client logs in again", "client", h.id, "user", h.user,
		"command", h.last, "err", err.Error(), "after", h.refused, "at", time.Now().UTC().Format(time.RFC3339Nano))
}

// step is one command of the cycle RETR, UIDL check, STAT check, NOOP. With
// Delete, every second message retrieved is marked.
func (h *held) step(step int) error {
	switch step % 4 {
	case 0:
		if h.next >= len(h.order) || len(h.retrieved) >= h.d.cfg.MessagesPerSession {
			h.last = "NOOP"
			return h.cl.cmd(h.col, "NOOP", "NOOP")
		}
		n := h.order[h.next]
		h.next++
		h.last = "RETR"
		sum, err := h.cl.body(h.col, n)
		if err != nil {
			return err
		}
		uid := h.start[n]
		h.retrieved = append(h.retrieved, uid)
		if ref, ok := h.ref[uid]; ok {
			var werr error
			if sum != ref {
				werr = fmt.Errorf("pop3: RETR %d (%s) answered other bytes than an uncut RETR of it: %w", n, uid, errWrong)
			}
			if err := h.observe("RETR check", werr); err != nil {
				return err
			}
		}
		if !h.d.cfg.Delete || len(h.retrieved)%2 == 1 {
			return nil
		}
		h.last = "DELE"
		if err := h.cl.cmd(h.col, "DELE", "DELE "+strconv.Itoa(n)); err != nil {
			return err
		}
		h.deleted[n] = true
		return nil
	case 1:
		h.last = "UIDL"
		got, err := h.cl.uidl(h.col, "UIDL")
		if err != nil {
			return err
		}
		return h.observe("UIDL check", h.numbering(got))
	case 2:
		h.last = "STAT"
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
		h.last = "NOOP"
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
	h.logged = true
	var deleted []string
	for n := range h.deleted {
		deleted = append(deleted, h.start[n])
	}
	slog.Info("pop3: held session ended", "client", h.id, "user", h.user, "quit", quit,
		"retrieved", strings.Join(h.retrieved, ","), "deleted", strings.Join(deleted, ","),
		"read_before", strings.Join(h.readBefore, ","),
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
	cl, err := h.d.loginWhenFree(ctx, scratch, h.user)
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

// loginWhenFree logs in, trying again every Pace until Timeout while the
// maildrop is locked: a lost session may hold the lock until the server
// notices.
func (d *Driver) loginWhenFree(ctx context.Context, col *stats.Collector, user string) (*client, error) {
	until := time.Now().Add(d.cfg.Timeout)
	for {
		cl, err := d.login(ctx, col, user)
		if err == nil || !errors.Is(err, errRefused) || time.Now().After(until) || !pause(ctx, d.cfg.Pace) {
			return cl, err
		}
	}
}

// body retrieves message n and returns the digest of its unstuffed lines.
func (c *client) body(col *stats.Collector, n int) ([sha256.Size]byte, error) {
	t0 := time.Now()
	lines, err := c.lines("RETR " + strconv.Itoa(n))
	col.Observe("RETR", time.Since(t0), err)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return sha256.Sum256([]byte(strings.Join(lines, "\r\n"))), nil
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
