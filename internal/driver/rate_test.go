package driver

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yarilomail/yarilo-loadtest/internal/stats"
)

// With a rate, the clients start no faster than it: five starts at 20/s take
// at least four intervals, however many clients there are.
func TestARateSpacesTheStarts(t *testing.T) {
	var n atomic.Int32
	start := time.Now()
	err := Run(context.Background(), Options{Concurrency: 8, Iterations: 5, Rate: 20}, stats.New(),
		func(context.Context, int, *stats.Collector) error { n.Add(1); return nil })
	if err != nil {
		t.Fatal(err)
	}
	if got, took := n.Load(), time.Since(start); got != 5 || took < 4*50*time.Millisecond {
		t.Fatalf("%d starts in %v, want 5 in at least 200ms", got, took)
	}
}

func TestANegativeRateIsRefused(t *testing.T) {
	if err := Run(context.Background(), Options{Iterations: 1, Rate: -1}, stats.New(),
		func(context.Context, int, *stats.Collector) error { return nil }); err == nil {
		t.Fatal("a negative rate ran")
	}
}
