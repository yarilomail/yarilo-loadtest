package imapdrv

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/yarilomail/yarilo-loadtest/internal/stats"
)

// Deliverer delivers one message to the IDLE user's INBOX; *lmtp.Driver is
// one.
type Deliverer interface {
	Deliver(ctx context.Context, id int, c *stats.Collector) error
}

// DeliverConfig makes the IDLE run deliver to the folder its sessions
// watch, at a fixed rate, and time each delivery to the EXISTS that shows
// it. The folder must change by these deliveries alone: the message count
// is how a session tells which delivery an EXISTS shows.
type DeliverConfig struct {
	LMTP Deliverer
	// Rate is deliveries a second, one at a time.
	Rate float64
}

// ledger holds when each delivery ended. Delivery i is message base+i+1 of
// the folder.
type ledger struct {
	mu   sync.Mutex
	base int
	ends []time.Time // zero while the delivery runs
}

// start reserves the next delivery and says its index.
func (l *ledger) start() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ends = append(l.ends, time.Time{})
	return len(l.ends) - 1
}

func (l *ledger) end(i int, at time.Time) {
	l.mu.Lock()
	l.ends[i] = at
	l.mu.Unlock()
}

// seen is the time from the end of the delivery that made message k to at,
// and whether k is a message of this run. An EXISTS that comes before the
// LMTP reply counts as 0.
func (l *ledger) seen(k int, at time.Time) (time.Duration, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	i := k - l.base - 1
	if i < 0 || i >= len(l.ends) {
		return 0, false
	}
	if l.ends[i].IsZero() || at.Before(l.ends[i]) {
		return 0, true
	}
	return at.Sub(l.ends[i]), true
}

// deliver runs the deliveries until ctx ends. Its rows:
//
//	DELIVER       one delivery, whole
//	DELIVER late  a delivery that started more than one interval after its
//	              slot: the previous one was still running
func deliver(ctx context.Context, cfg DeliverConfig, l *ledger, col *stats.Collector) {
	interval := time.Duration(float64(time.Second) / cfg.Rate)
	start := time.Now()
	for n := 0; ctx.Err() == nil; n++ {
		slot := start.Add(time.Duration(n) * interval)
		if wait := time.Until(slot); wait > 0 && !sleepCtx(ctx, wait) {
			return
		}
		if late := time.Since(slot); late > interval {
			col.Observe("DELIVER late", late, nil)
		}
		i := l.start()
		t0 := time.Now()
		err := cfg.LMTP.Deliver(ctx, n, col)
		// A delivery the end of the run cut is no measurement. One that got
		// its reply as the run ended is: its message is in the folder, and an
		// EXISTS for it is timed from that reply.
		if err != nil && ctx.Err() != nil {
			return
		}
		l.end(i, time.Now())
		col.Observe("DELIVER", time.Since(t0), err)
	}
}

// messageCount is what STATUS says the folder holds.
func (d *Driver) messageCount(user, mbox string) (int, error) {
	cl, err := dial(d.cfg.Addr, d.cfg.TLS, d.cfg.Insecure, d.cfg.Timeout)
	if err != nil {
		return 0, err
	}
	defer cl.close()
	if err := cl.login(user, d.cfg.Password); err != nil {
		return 0, fmt.Errorf("imap deliver: login %s: %w", user, err)
	}
	lines, err := cl.do("STATUS " + quoted(mbox) + " (MESSAGES)")
	if err != nil {
		return 0, err
	}
	for _, l := range lines {
		if _, rest, ok := strings.Cut(l, "(MESSAGES "); ok && strings.HasPrefix(l, "STATUS ") {
			return strconv.Atoi(strings.TrimRight(rest, ")"))
		}
	}
	return 0, fmt.Errorf("imap deliver: no MESSAGES in STATUS %s: %q", mbox, lines)
}
