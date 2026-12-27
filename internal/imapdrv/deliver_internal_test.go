package imapdrv

import (
	"context"
	"testing"
	"time"

	"github.com/yarilomail/yarilo-loadtest/internal/stats"
)

// An EXISTS is matched to the delivery that made its message: the folder
// held base messages, so message base+i+1 is delivery i.
func TestTheLedgerMatchesAMessageToItsDelivery(t *testing.T) {
	l := &ledger{base: 10}
	t0 := time.Now()
	i := l.start()
	l.end(i, t0)
	j := l.start() // still running

	if _, ok := l.seen(10, t0); ok {
		t.Error("message 10 was there before the run, and counts")
	}
	if d, ok := l.seen(11, t0.Add(30*time.Millisecond)); !ok || d != 30*time.Millisecond {
		t.Errorf("message 11: %v %v, want 30ms", d, ok)
	}
	if d, ok := l.seen(11, t0.Add(-time.Millisecond)); !ok || d != 0 {
		t.Errorf("an EXISTS before the LMTP reply: %v %v, want 0", d, ok)
	}
	if d, ok := l.seen(12, t0); !ok || d != 0 {
		t.Errorf("a delivery still running (%d): %v %v, want 0", j, d, ok)
	}
	if _, ok := l.seen(13, t0); ok {
		t.Error("message 13 was not delivered, and counts")
	}
}

// An IDLE session gives one IDLE seen row for each delivered message an
// EXISTS shows, also when one EXISTS shows two.
func TestAnExistsGivesARowForEachDeliveredMessage(t *testing.T) {
	l := &ledger{base: 5}
	now := time.Now()
	for range 3 {
		l.end(l.start(), now)
	}
	col := stats.New()
	tr := tracker{count: 5, col: col, ledger: l}
	tr.apply([]string{"6 EXISTS"})
	tr.apply([]string{"8 EXISTS"})
	if n := col.Summary().Commands["IDLE seen"].Count; n != 3 {
		t.Fatalf("IDLE seen rows %d, want 3", n)
	}
}

type countingDeliverer struct{ n int }

func (c *countingDeliverer) Deliver(context.Context, int, *stats.Collector) error {
	c.n++
	return nil
}

// The deliveries keep their slots: a run of five intervals makes about five,
// each in the ledger with its end.
func TestTheDeliveriesKeepTheirRate(t *testing.T) {
	l := &ledger{}
	lm := &countingDeliverer{}
	col := stats.New()
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	deliver(ctx, DeliverConfig{LMTP: lm, Rate: 20}, l, col)
	if lm.n < 4 || lm.n > 7 {
		t.Fatalf("%d deliveries in 250ms at 20/s", lm.n)
	}
	s := col.Summary()
	if s.Commands["DELIVER"].Count != len(l.ends) || s.Commands["DELIVER late"].Count != 0 {
		t.Fatalf("DELIVER %d for %d in the ledger, late %d", s.Commands["DELIVER"].Count, len(l.ends), s.Commands["DELIVER late"].Count)
	}
	for i, e := range l.ends {
		if e.IsZero() {
			t.Errorf("delivery %d has no end", i)
		}
	}
}
