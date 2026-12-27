package imapdrv

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/yarilomail/yarilo-loadtest/internal/stats"
)

// An EXISTS is matched to the delivery that made its message: the folder
// held 10 messages, so message 11 is the first delivery.
func TestTheLedgerMatchesAMessageToItsDelivery(t *testing.T) {
	l := newLedger(10)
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
	l := newLedger(5)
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
	l := newLedger(0)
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
	for k, e := range l.ends {
		if e.IsZero() {
			t.Errorf("message %d has no end", k)
		}
	}
}

// endingDeliverer ends the run while its delivery is in flight, then returns
// what the server answered.
type endingDeliverer struct {
	cancel context.CancelFunc
	err    error
}

func (e *endingDeliverer) Deliver(context.Context, int, *stats.Collector) error {
	e.cancel()
	return e.err
}

// A delivery that got its reply as the run ended is in the ledger with its end
// and in the row DELIVER; one the end of the run cut is in neither.
func TestTheLastDeliveryOfTheRun(t *testing.T) {
	for _, tc := range []struct {
		name      string
		err       error
		delivered int
	}{
		{"replied", nil, 1},
		{"cut", context.Canceled, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := newLedger(0)
			col := stats.New()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			deliver(ctx, DeliverConfig{LMTP: &endingDeliverer{cancel: cancel, err: tc.err}, Rate: 20}, l, col)
			if n := col.Summary().Commands["DELIVER"].Count; n != tc.delivered {
				t.Errorf("DELIVER %d, want %d", n, tc.delivered)
			}
			if tc.delivered == 1 && (len(l.ends) != 1 || l.ends[1].IsZero()) {
				t.Errorf("the ledger %v, want the delivery with its end", l.ends)
			}
		})
	}
}

// scriptedDeliverer answers each delivery with the next of errs, and keeps
// the folder's count as a server would: a delivery that made its message
// adds one, made or not.
type scriptedDeliverer struct {
	errs   []error
	made   []bool
	count  int
	cancel context.CancelFunc
	n      int
	ended  []time.Time // when each delivery returned
}

func (s *scriptedDeliverer) Deliver(context.Context, int, *stats.Collector) error {
	i := s.n
	s.n++
	if s.made[i] {
		s.count++
	}
	if s.n == len(s.errs) {
		s.cancel()
	}
	s.ended = append(s.ended, time.Now())
	return s.errs[i]
}

// A failed delivery between two that worked leaves no message in the ledger,
// and the IDLE seen of the second is timed from its own end. Made or not by
// the failed delivery, the count after it says which message is next.
func TestAFailedDeliveryKeepsTheLedgerOnTheFolder(t *testing.T) {
	refused := errors.New("452 4.2.2 mailbox full")
	for _, tc := range []struct {
		name string
		made bool // the failed delivery made its message anyway
	}{
		{"no message", false},
		{"a message", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			lm := &scriptedDeliverer{errs: []error{nil, refused, nil}, made: []bool{true, tc.made, true}, count: 10, cancel: cancel}
			l := newLedger(lm.count)
			col := stats.New()
			deliver(ctx, DeliverConfig{LMTP: lm, Rate: 50, Count: func() (int, error) { return lm.count, nil }}, l, col)

			second := 12
			if tc.made {
				second = 13
			}
			if lm.count != second {
				t.Fatalf("the folder holds %d, want %d", lm.count, second)
			}
			// The second delivery that worked is the third; an EXISTS 7 ms
			// after it returned. Timed from the failed delivery, 20 ms
			// earlier at 50/s, it would read about 27 ms.
			at := lm.ended[2].Add(7 * time.Millisecond)
			if d, ok := l.seen(second, at); !ok || d > 7*time.Millisecond {
				t.Errorf("IDLE seen of message %d: %v %v, want at most 7ms, from its own end", second, d, ok)
			}
			if tc.made {
				if _, ok := l.seen(12, at); ok {
					t.Error("message 12 came from the failed delivery, and counts")
				}
			}
			if len(l.ends) != 2 {
				t.Errorf("the ledger holds %d messages, want 2: %v", len(l.ends), l.ends)
			}
			s := col.Summary()
			if s.Commands["DELIVER"].Count != 3 || s.Commands["DELIVER"].Errors != 1 || s.Commands["DELIVER count"].Count != 1 {
				t.Errorf("DELIVER %d (%d errors), DELIVER count %d; want 3 (1), 1",
					s.Commands["DELIVER"].Count, s.Commands["DELIVER"].Errors, s.Commands["DELIVER count"].Count)
			}
		})
	}
}

// When the folder cannot be counted after a failed delivery, the deliveries
// stop: no EXISTS after it could be matched.
func TestNoCountStopsTheDeliveries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	lm := &scriptedDeliverer{errs: []error{errors.New("421"), nil, nil}, made: []bool{false, true, true}, cancel: func() {}}
	col := stats.New()
	deliver(ctx, DeliverConfig{LMTP: lm, Rate: 50, Count: func() (int, error) { return 0, errors.New("imap down") }}, newLedger(0), col)
	if ctx.Err() != nil {
		t.Fatal("the deliveries went on after the count failed")
	}
	if lm.n != 1 || col.Summary().Commands["DELIVER count"].Errors != 1 {
		t.Errorf("%d deliveries, DELIVER count errors %d; want 1, 1", lm.n, col.Summary().Commands["DELIVER count"].Errors)
	}
}
