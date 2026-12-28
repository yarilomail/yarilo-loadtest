package imapdrv

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/yarilomail/yarilo-loadtest/internal/stats"
)

// IdleConfig is the IDLE profile: clients that each hold one session in IDLE
// for the whole run, next to the command mix.
type IdleConfig struct {
	Clients int
	// Refresh is how often a client ends its IDLE with DONE and starts it
	// again. The tagged OK to DONE is what shows the session is still served:
	// an IDLE the server forgot reads as a quiet one until then.
	Refresh time.Duration
	// Reopen is the pause before a failed open is tried again.
	Reopen time.Duration
	// Deliver, when set, delivers to the folder the sessions watch and times
	// each delivery to its EXISTS.
	Deliver *DeliverConfig
}

var (
	errIdleEnded  = errors.New("imap idle: the server ended the session")
	errIdleShrank = errors.New("imap idle: EXISTS fell below the count with no EXPUNGE")
)

// RunIdle holds the IDLE sessions until ctx ends. Its rows:
//
//	IDLE open    connect, LOGIN, SELECT and IDLE up to its "+"
//	IDLE stream  a session's life; an error when the server ended it
//	IDLE done    DONE up to its tagged OK
//	IDLE count   each EXISTS; an error when it is below the count the
//	             session holds, with no EXPUNGE to explain it
//	IDLE seen    with Deliver: for each delivered message, the time from
//	             the end of its delivery to the EXISTS that shows it, in
//	             each session
//
// With Deliver the sessions watch one folder of one user, and the run's
// deliveries are the only change to it (DELIVER and DELIVER late rows).
//
// A dropped session is opened again at once, as a client does.
func (d *Driver) RunIdle(ctx context.Context, cfg IdleConfig, col *stats.Collector) error {
	if cfg.Clients < 0 {
		return fmt.Errorf("imap idle: -idle must not be negative")
	}
	if cfg.Clients == 0 {
		return nil
	}
	if cfg.Refresh <= 0 {
		return fmt.Errorf("imap idle: -idle-refresh must be positive")
	}
	if cfg.Reopen <= 0 {
		return fmt.Errorf("imap idle: -idle-reopen must be positive")
	}
	var l *ledger
	if cfg.Deliver != nil {
		if cfg.Deliver.Rate <= 0 {
			return fmt.Errorf("imap idle: -idle-deliver-rate must be positive")
		}
		if len(d.cfg.Users) != 1 || len(d.mailboxes) != 1 || d.mailboxes[0] != "INBOX" {
			return fmt.Errorf("imap idle: delivering needs one user and -mailboxes=INBOX, the folder LMTP delivers to")
		}
		base, err := d.messageCount(d.cfg.Users[0], "INBOX")
		if err != nil {
			return err
		}
		l = newLedger(base)
		user := d.cfg.Users[0]
		cfg.Deliver.Count = func() (int, error) { return d.messageCount(user, "INBOX") }
	}
	var wg sync.WaitGroup
	for i := range cfg.Clients {
		wg.Go(func() { d.holdIdle(ctx, i, cfg, l, col) })
	}
	if l != nil {
		wg.Go(func() { deliver(ctx, *cfg.Deliver, l, col) })
	}
	wg.Wait()
	return nil
}

func (d *Driver) holdIdle(ctx context.Context, id int, cfg IdleConfig, l *ledger, col *stats.Collector) {
	user := d.cfg.Users[id%len(d.cfg.Users)]
	mbox := d.mailboxes[id%len(d.mailboxes)]
	for ctx.Err() == nil {
		t0 := time.Now()
		cl, count, err := d.openIdle(user, mbox)
		col.Observe("IDLE open", time.Since(t0), err)
		if err != nil {
			if !sleepCtx(ctx, cfg.Reopen) {
				return
			}
			continue
		}
		start := time.Now()
		cmd, err := idle(ctx, cl, count, cfg.Refresh, l, col)
		cl.close()
		if ctx.Err() != nil {
			return
		}
		col.Observe("IDLE stream", time.Since(start), err)
		if err != nil {
			slog.Info("imap idle: stream ended, the client opens it again", "client", id, "user", user,
				"command", cmd, "err", err.Error(), "at", time.Now().UTC().Format(time.RFC3339Nano),
				"life_ms", time.Since(start).Milliseconds())
		}
	}
}

// openIdle logs in, selects mbox and enters IDLE; it returns the message
// count SELECT reported.
func (d *Driver) openIdle(user, mbox string) (*client, int, error) {
	cl, err := dial(d.cfg.Addr, d.cfg.TLS, d.cfg.Insecure, d.cfg.Timeout)
	if err != nil {
		return nil, 0, err
	}
	if err := cl.login(user, d.cfg.Password); err != nil {
		cl.close()
		return nil, 0, fmt.Errorf("imap idle: login %s: %w", user, err)
	}
	lines, err := cl.do("SELECT " + quoted(mbox))
	if err != nil {
		cl.close()
		return nil, 0, err
	}
	count := 0
	for _, l := range lines {
		if n, rest, ok := splitNum(l); ok && strings.HasPrefix(rest, "EXISTS") {
			count = n
		}
	}
	if err := cl.startIdle(d.cfg.Timeout); err != nil {
		cl.close()
		return nil, 0, err
	}
	return cl, count, nil
}

// startIdle sends IDLE and reads up to its continuation.
func (c *client) startIdle(timeout time.Duration) error {
	tag := c.nextTag()
	if err := c.deadline(timeout); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(c.conn, "%s IDLE\r\n", tag); err != nil {
		return fmt.Errorf("imap idle: write IDLE: %w", err)
	}
	for {
		line, err := c.br.ReadString('\n')
		if err != nil {
			return fmt.Errorf("imap idle: IDLE continuation: %w", err)
		}
		switch {
		case strings.HasPrefix(line, "+"):
			c.idleTag = tag
			return nil
		case strings.HasPrefix(line, tag+" "):
			return fmt.Errorf("imap idle: IDLE refused: %s", strings.TrimSpace(line))
		}
	}
}

// endIdle sends DONE and reads up to the IDLE's tagged OK.
func (c *client) endIdle(timeout time.Duration) ([]string, error) {
	if err := c.deadline(timeout); err != nil {
		return nil, err
	}
	if _, err := fmt.Fprint(c.conn, "DONE\r\n"); err != nil {
		return nil, fmt.Errorf("imap idle: write DONE: %w", err)
	}
	return c.readUntilTagged(c.idleTag, "IDLE")
}

// idle reads the session until the server ends it or ctx does; every refresh
// it ends the IDLE with DONE and starts another. It returns the command the
// session was in when it ended.
func idle(ctx context.Context, cl *client, count int, refresh time.Duration, l *ledger, col *stats.Collector) (string, error) {
	cmd := "IDLE"
	err := idleLoop(ctx, cl, count, refresh, l, col, &cmd)
	return cmd, err
}

func idleLoop(ctx context.Context, cl *client, count int, refresh time.Duration, l *ledger, col *stats.Collector, cmd *string) error {
	stop := context.AfterFunc(ctx, func() { _ = cl.conn.SetReadDeadline(time.Now()) })
	defer stop()
	timeout := cl.timeout
	tr := tracker{count: count, col: col, ledger: l}
	var partial string
	next := time.Now().Add(refresh)
	for {
		if err := cl.conn.SetReadDeadline(next); err != nil {
			return fmt.Errorf("imap idle: deadline: %w", err)
		}
		line, err := cl.br.ReadString('\n')
		partial += line
		var ne net.Error
		if err != nil && errors.As(err, &ne) && ne.Timeout() {
			if ctx.Err() != nil {
				return nil
			}
			*cmd = "DONE"
			t0 := time.Now()
			lines, err := cl.endIdle(timeout)
			col.Observe("IDLE done", time.Since(t0), err)
			if err != nil {
				return err
			}
			partial = ""
			tr.apply(lines)
			*cmd = "IDLE"
			if err := cl.startIdle(timeout); err != nil {
				return err
			}
			next = time.Now().Add(refresh)
			continue
		}
		if err != nil {
			return fmt.Errorf("%w: %w", errIdleEnded, err)
		}
		l := strings.TrimRight(partial, "\r\n")
		partial = ""
		if !strings.HasPrefix(l, "* ") {
			continue
		}
		if strings.HasPrefix(l, "* BYE") {
			return fmt.Errorf("%w: %s", errIdleEnded, l)
		}
		if n, ok := literalSize(l); ok {
			if err := cl.discard(n); err != nil {
				return err
			}
		}
		tr.apply([]string{l[2:]})
	}
}

// tracker holds the count an IDLE session has been told, and checks each
// EXISTS against it.
type tracker struct {
	count  int
	col    *stats.Collector
	ledger *ledger
}

func (t *tracker) apply(lines []string) {
	for _, l := range lines {
		n, rest, ok := splitNum(l)
		if !ok {
			continue
		}
		switch {
		case strings.HasPrefix(rest, "EXISTS"):
			var err error
			if n < t.count {
				err = fmt.Errorf("%w: %d after %d", errIdleShrank, n, t.count)
			}
			t.col.Observe("IDLE count", 0, err)
			if t.ledger != nil {
				at := time.Now()
				for k := t.count + 1; k <= n; k++ {
					if d, ok := t.ledger.seen(k, at); ok {
						t.col.Observe("IDLE seen", d, nil)
					}
				}
			}
			t.count = n
		case strings.HasPrefix(rest, "EXPUNGE"):
			if t.count > 0 {
				t.count--
			}
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
