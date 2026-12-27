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
	// Count reads how many messages the folder holds. A failed delivery
	// can have made a message or not; the count after it says which, and
	// the next delivery's message is the one after that count.
	Count func() (int, error)
}

// ledger holds, for each message a delivery of the run made, when that
// delivery ended. A message the ledger does not hold was there before the
// run, or came from a failed delivery.
type ledger struct {
	mu   sync.Mutex
	next int               // the message the next delivery makes
	ends map[int]time.Time // zero while the delivery runs
}

// newLedger starts the ledger on a folder that holds count messages.
func newLedger(count int) *ledger {
	return &ledger{next: count + 1, ends: map[int]time.Time{}}
}

// start reserves the next delivery and says its message.
func (l *ledger) start() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	k := l.next
	l.next++
	l.ends[k] = time.Time{}
	return k
}

func (l *ledger) end(k int, at time.Time) {
	l.mu.Lock()
	l.ends[k] = at
	l.mu.Unlock()
}

// drop takes out a delivery that failed, and goes on from count, what the
// folder holds after it.
func (l *ledger) drop(k, count int) {
	l.mu.Lock()
	delete(l.ends, k)
	l.next = count + 1
	l.mu.Unlock()
}

// seen is the time from the end of the delivery that made message k to at,
// and whether a delivery of this run made k. An EXISTS that comes before the
// LMTP reply counts as 0.
func (l *ledger) seen(k int, at time.Time) (time.Duration, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	end, ok := l.ends[k]
	if !ok {
		return 0, false
	}
	if end.IsZero() || at.Before(end) {
		return 0, true
	}
	return at.Sub(end), true
}

// deliver runs the deliveries until ctx ends. Its rows:
//
//	DELIVER        one delivery, whole
//	DELIVER late   a delivery that started more than one interval after its
//	               slot: the previous one was still running
//	DELIVER count  the folder could not be counted after a failed delivery;
//	               the deliveries stop, since no EXISTS after it can be told
//	               apart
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
		k := l.start()
		t0 := time.Now()
		err := cfg.LMTP.Deliver(ctx, n, col)
		// A delivery the end of the run cut is no measurement. One that got
		// its reply as the run ended is: its message is in the folder, and an
		// EXISTS for it is timed from that reply.
		if err != nil && ctx.Err() != nil {
			return
		}
		col.Observe("DELIVER", time.Since(t0), err)
		if err == nil {
			l.end(k, time.Now())
			continue
		}
		t1 := time.Now()
		count, cerr := cfg.Count()
		col.Observe("DELIVER count", time.Since(t1), cerr)
		if cerr != nil {
			return
		}
		l.drop(k, count)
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
