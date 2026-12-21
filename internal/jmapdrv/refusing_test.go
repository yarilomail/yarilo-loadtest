package jmapdrv_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yarilomail/yarilo-loadtest/internal/driver"
	"github.com/yarilomail/yarilo-loadtest/internal/jmapdrv"
	"github.com/yarilomail/yarilo-loadtest/internal/stats"
)

// A server that refuses everything: the run ends on its own, each client
// stopping at the threshold, and sends no more requests than that. Before the
// threshold a client called again at once, and the stand saw 291 925 requests
// in 45 s from one job.
func TestARefusingServerEndsTheRunAtTheThreshold(t *testing.T) {
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	t.Cleanup(srv.Close)

	const clients, threshold = 4, 5
	d := testDriver(t, srv.URL, jmapdrv.Config{})
	cl := make([]*jmapdrv.Client, clients)
	for i := range cl {
		cl[i] = d.NewClient()
	}
	start := time.Now()
	err := driver.Run(context.Background(), driver.Options{
		Concurrency: clients, Duration: 30 * time.Second, MaxErrorsInARow: threshold,
	}, stats.New(), func(ctx context.Context, id int, c *stats.Collector) error {
		return d.Iterate(ctx, cl[id], c)
	})
	if err == nil {
		t.Fatal("a run against a server refusing everything reported no error")
	}
	if took := time.Since(start); took > 10*time.Second {
		t.Errorf("the run took %v of its 30 s bound; it should end when its clients stop", took)
	}
	if n := requests.Load(); n > clients*threshold {
		t.Errorf("%d requests reached the server, want at most %d clients x %d", n, clients, threshold)
	}
}
