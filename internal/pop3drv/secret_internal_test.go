package pop3drv

import (
	"bufio"
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/yarilomail/yarilo-loadtest/internal/conncut"
)

// A PASS that fails names the command, never its password: on a failed write
// and on the cut at the end of the run.
func TestAFailedPassDoesNotPrintThePassword(t *testing.T) {
	const pass = "s3cret-stand-pw"
	for _, tc := range []struct {
		name string
		cut  bool
	}{
		{name: "write fails", cut: false},
		{name: "cut by the end of the run", cut: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := net.Pipe()
			defer a.Close() //nolint:errcheck
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			cut, stop := conncut.Watch(ctx, a, 2*time.Second)
			defer stop()
			if tc.cut {
				cancel()
				for end := time.Now().Add(time.Second); cut.Arm() == nil && time.Now().Before(end); {
					time.Sleep(time.Millisecond)
				}
			} else {
				b.Close() //nolint:errcheck
			}
			c := &client{conn: a, br: bufio.NewReader(a), cut: cut, stop: stop}
			err := c.send("PASS " + pass)
			if err == nil {
				t.Fatal("send passed")
			}
			if strings.Contains(err.Error(), pass) || !strings.Contains(err.Error(), "PASS") {
				t.Errorf("error = %q, want PASS named without the password", err)
			}
		})
	}
}
