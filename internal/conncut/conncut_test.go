package conncut

import (
	"context"
	"errors"
	"net"
	"os"
	"testing"
	"time"
)

// Once the run is done the connection stays cut: a command armed after the
// cut gets the context's error and does not get a new timeout.
func TestACutConnectionIsNotArmedAgain(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cancel bool
	}{
		{name: "run going on", cancel: false},
		{name: "run done", cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := net.Pipe()
			defer a.Close() //nolint:errcheck
			defer b.Close() //nolint:errcheck
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			c, stop := Watch(ctx, a, time.Minute)
			defer stop()
			if tc.cancel {
				cancel()
			}
			var err error
			for end := time.Now().Add(time.Second); time.Now().Before(end); time.Sleep(time.Millisecond) {
				if err = c.Arm(); err != nil || !tc.cancel {
					break
				}
			}
			if tc.cancel != (err != nil) {
				t.Fatalf("Arm = %v, want an error only after the cut", err)
			}
			if !tc.cancel {
				return
			}
			if !errors.Is(err, context.Canceled) {
				t.Errorf("Arm = %v, want the context's error", err)
			}
			if _, rerr := a.Read(make([]byte, 1)); !errors.Is(rerr, os.ErrDeadlineExceeded) {
				t.Errorf("read after the cut = %v, want the deadline already passed", rerr)
			}
		})
	}
}
