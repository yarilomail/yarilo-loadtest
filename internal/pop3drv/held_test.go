package pop3drv_test

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/yarilomail/yarilo-loadtest/internal/pop3drv"
	"github.com/yarilomail/yarilo-loadtest/internal/stats"
)

// maildrop is one user's POP3 server that keeps its messages across sessions,
// applies DELE at QUIT and locks the maildrop for a session. Its faults are
// the defects the held session must report.
type maildrop struct {
	mu       sync.Mutex
	uids     []string
	locked   bool
	sessions int
	verbs    map[string]int

	renumberAt  int  // from this command of the first session, UIDL shifts the numbers
	statDeleted bool // STAT counts the messages marked deleted
	quitKeeps   bool // QUIT removes nothing
	quitExtra   bool // QUIT also removes a message nobody deleted
	dropApplies bool // a session that ends without QUIT still removes what it marked
	cutAt       int  // the first session's connection closes at this command
	retrRefused bool // the first RETR answers -ERR
	// lingers refuses this many logins with IN-USE after a session ends
	// without QUIT, as a server that has not noticed the drop yet.
	lingers int
}

func newMaildrop(n int) *maildrop {
	m := &maildrop{verbs: map[string]int{}}
	for i := 1; i <= n; i++ {
		m.uids = append(m.uids, fmt.Sprintf("uid%03d", i))
	}
	return m
}

func (m *maildrop) serve(t *testing.T) string {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { ln.Close() }) //nolint:errcheck
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go m.handle(conn)
		}
	}()
	return ln.Addr().String()
}

func (m *maildrop) count(verb string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.verbs[verb]
}

func (m *maildrop) handle(conn net.Conn) {
	defer conn.Close() //nolint:errcheck
	fmt.Fprint(conn, "+OK fake\r\n")
	br := bufio.NewReader(conn)
	var (
		msgs    []string
		deleted = map[int]bool{}
		mine    bool
		session int
		n       int
	)
	defer func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		if !mine {
			return
		}
		m.locked = false
		if m.lingers > 0 {
			m.locked = true
		}
		if m.dropApplies {
			m.remove(msgs, deleted)
		}
	}()
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return
		}
		verb, arg, _ := strings.Cut(strings.TrimRight(line, "\r\n"), " ")
		num, _ := strconv.Atoi(arg)
		n++
		m.mu.Lock()
		m.verbs[verb]++
		if mine && session == 1 && m.cutAt > 0 && n >= m.cutAt {
			m.mu.Unlock()
			return
		}
		var reply string
		switch verb {
		case "USER":
			reply = "+OK"
		case "PASS":
			if m.locked && !mine && m.lingers > 0 && m.sessions > 0 {
				m.lingers--
				if m.lingers == 0 {
					m.locked = false
				}
				reply = "-ERR [IN-USE] locked"
				break
			}
			if m.locked {
				reply = "-ERR [IN-USE] locked"
				break
			}
			m.locked, mine = true, true
			m.sessions++
			session = m.sessions
			msgs = append([]string(nil), m.uids...)
			reply = "+OK"
		case "STAT":
			c := 0
			for i := range msgs {
				if !deleted[i+1] || m.statDeleted {
					c++
				}
			}
			reply = fmt.Sprintf("+OK %d %d", c, c*100)
		case "UIDL":
			var b strings.Builder
			b.WriteString("+OK\r\n")
			for i, u := range msgs {
				if deleted[i+1] {
					continue
				}
				no := i + 1
				if session == 1 && m.renumberAt > 0 && n >= m.renumberAt {
					no = len(msgs) - i
				}
				fmt.Fprintf(&b, "%d %s\r\n", no, u)
			}
			reply = b.String() + "."
		case "RETR":
			switch {
			case m.retrRefused && m.verbs["RETR"] == 1:
				reply = "-ERR no such message"
			case num < 1 || num > len(msgs) || deleted[num]:
				reply = "-ERR no such message"
			default:
				reply = "+OK\r\nSubject: x\r\n\r\nbody\r\n."
			}
		case "DELE":
			deleted[num] = true
			reply = "+OK"
		case "NOOP":
			reply = "+OK"
		case "QUIT":
			if !m.quitKeeps {
				m.remove(msgs, deleted)
			}
			if m.quitExtra {
				for i, u := range m.uids {
					if !slicesHas(msgs, deleted, u) {
						m.uids = append(m.uids[:i], m.uids[i+1:]...)
						break
					}
				}
			}
			m.locked, mine = false, false
			m.mu.Unlock()
			fmt.Fprint(conn, "+OK bye\r\n")
			return
		default:
			reply = "-ERR unknown"
		}
		m.mu.Unlock()
		fmt.Fprint(conn, reply+"\r\n")
	}
}

// slicesHas says whether uid is one the session marked deleted.
func slicesHas(msgs []string, deleted map[int]bool, uid string) bool {
	for i, u := range msgs {
		if u == uid && deleted[i+1] {
			return true
		}
	}
	return false
}

// remove takes out of the maildrop what a session marked; caller holds mu.
func (m *maildrop) remove(msgs []string, deleted map[int]bool) {
	gone := map[string]bool{}
	for i, u := range msgs {
		if deleted[i+1] {
			gone[u] = true
		}
	}
	kept := m.uids[:0]
	for _, u := range m.uids {
		if !gone[u] {
			kept = append(kept, u)
		}
	}
	m.uids = kept
}

// A held session checks its numbering, STAT and the maildrop after it; a
// wrong answer counts in its own row and the session goes on, a lost session
// is checked for nothing removed.
func TestHeldSession(t *testing.T) {
	for _, tc := range []struct {
		name    string
		setup   func(*maildrop)
		hold    time.Duration
		rows    map[string][2]int // row: count (-1 at least one), errors (-1 at least one)
		wantErr string
		left    int // messages in the maildrop after the session; -1 not checked
	}{
		{name: "clean", left: 8,
			rows: map[string][2]int{"UIDL check": {-1, 0}, "STAT check": {-1, 0}, "QUIT check": {1, 0}, "RETR": {4, 0}, "DELE": {2, 0}, "drop check": {0, 0}}},
		{name: "numbers shift in the session", setup: func(m *maildrop) { m.renumberAt = 12 }, left: -1,
			rows: map[string][2]int{"UIDL check": {-1, -1}, "QUIT check": {1, 0}}},
		{name: "STAT counts the deleted", setup: func(m *maildrop) { m.statDeleted = true }, left: 8,
			rows: map[string][2]int{"STAT check": {-1, -1}, "UIDL check": {-1, 0}, "QUIT check": {1, 0}}},
		{name: "QUIT keeps the deleted", setup: func(m *maildrop) { m.quitKeeps = true }, left: 10,
			rows: map[string][2]int{"QUIT check": {1, 1}}},
		{name: "QUIT removes a kept message", setup: func(m *maildrop) { m.quitExtra = true }, left: 7,
			rows: map[string][2]int{"QUIT check": {1, 1}}},
		{name: "a refused RETR leaves the session going", setup: func(m *maildrop) { m.retrRefused = true }, left: -1,
			rows: map[string][2]int{"RETR": {-1, 1}, "QUIT check": {1, 0}}},
		{name: "lost: nothing removed, once the lock is free", setup: func(m *maildrop) { m.cutAt = 20; m.lingers = 3 }, wantErr: "EOF", left: 10,
			rows: map[string][2]int{"drop check": {1, 0}, "QUIT check": {0, 0}}},
		{name: "lost: the marks removed with no QUIT", setup: func(m *maildrop) { m.cutAt = 20; m.dropApplies = true }, wantErr: "EOF", left: -1,
			rows: map[string][2]int{"drop check": {1, 1}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newMaildrop(10)
			if tc.setup != nil {
				tc.setup(m)
			}
			d, err := pop3drv.New(pop3drv.Config{
				Addr: m.serve(t), Users: []string{"u1@example.com"}, Password: "pw", Timeout: 2 * time.Second,
				MessagesPerSession: 4, Delete: true, Hold: 120 * time.Millisecond, Pace: time.Millisecond,
			})
			if err != nil {
				t.Fatal(err)
			}
			c := stats.New()
			err = d.Held(context.Background(), 0, c)
			if tc.wantErr == "" && err != nil {
				t.Fatalf("Held: %v", err)
			}
			if tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
				t.Fatalf("Held: %v, want %q", err, tc.wantErr)
			}
			sum := c.Summary().Commands
			for name, want := range tc.rows {
				got := sum[name]
				if (want[0] < 0 && got.Count == 0) || (want[0] >= 0 && got.Count != want[0]) ||
					(want[1] < 0 && got.Errors == 0) || (want[1] >= 0 && got.Errors != want[1]) {
					t.Errorf("row %q = %d, %d errors (%s); want %v (-1 = at least one)", name, got.Count, got.Errors, got.FirstError, want)
				}
			}
			if tc.left >= 0 {
				m.mu.Lock()
				left := len(m.uids)
				m.mu.Unlock()
				if left != tc.left {
					t.Errorf("%d messages left, want %d", left, tc.left)
				}
			}
		})
	}
}

// The end of the run ends a held session without QUIT: nothing is removed
// and nothing is checked.
func TestHeldSessionEndsWithTheRun(t *testing.T) {
	m := newMaildrop(10)
	d, err := pop3drv.New(pop3drv.Config{
		Addr: m.serve(t), Users: []string{"u1@example.com"}, Password: "pw", Timeout: 2 * time.Second,
		MessagesPerSession: 4, Delete: true, Hold: time.Hour, Pace: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	c := stats.New()
	if err := d.Held(ctx, 0, c); err != nil {
		t.Fatalf("Held: %v", err)
	}
	if m.count("QUIT") != 0 {
		t.Errorf("QUIT issued %d times at the end of the run", m.count("QUIT"))
	}
	if n := c.Summary().Commands["drop check"].Count + c.Summary().Commands["QUIT check"].Count; n != 0 {
		t.Errorf("%d checks at the end of the run", n)
	}
}
