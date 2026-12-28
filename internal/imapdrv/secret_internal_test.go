package imapdrv

import (
	"bufio"
	"net"
	"strings"
	"testing"
	"time"
)

// A LOGIN that fails names the command, never its password: the error goes
// into the summary's first error and into the line of a dropped session.
func TestAFailedLoginDoesNotPrintThePassword(t *testing.T) {
	const pass = "s3cret-stand-pw"
	for _, tc := range []struct {
		name string
		peer func(net.Conn, *bufio.Reader)
	}{
		{name: "write fails", peer: func(c net.Conn, _ *bufio.Reader) { c.Close() }},                             //nolint:errcheck
		{name: "read fails", peer: func(c net.Conn, br *bufio.Reader) { _, _ = br.ReadString('\n'); c.Close() }}, //nolint:errcheck
		{name: "server says NO", peer: func(c net.Conn, br *bufio.Reader) {
			l, _ := br.ReadString('\n')
			tag, _, _ := strings.Cut(l, " ")
			_, _ = c.Write([]byte(tag + " NO [UNAVAILABLE] try later\r\n"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := net.Pipe()
			defer a.Close() //nolint:errcheck
			defer b.Close() //nolint:errcheck
			timeout := 2 * time.Second
			if tc.name == "write fails" {
				// A closed pipe refuses the deadline too; no timeout skips it.
				timeout = 0
				tc.peer(b, nil)
			} else {
				go tc.peer(b, bufio.NewReader(b))
			}
			cl := &client{conn: a, br: bufio.NewReader(a), timeout: timeout}
			err := cl.login("u1@example.com", pass)
			if err == nil {
				t.Fatal("login passed")
			}
			if strings.Contains(err.Error(), pass) || !strings.Contains(err.Error(), "LOGIN") {
				t.Errorf("error = %q, want LOGIN named without the password", err)
			}
		})
	}
}
