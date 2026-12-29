package pop3drv_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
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

	// seen is what a RETR read, as the server's read marks.
	seen map[string]bool
	// The faults below act in session faultIn.
	faultIn     int
	renumberAt  int  // from this command, UIDL shifts every number
	swapAt      int  // from this command, UIDL swaps the messages of numbers 1 and 2
	bodyLose    bool // every second RETR leaves out a line of the body
	bodyRepeat  bool // every second RETR sends a line of the body twice
	errThenCut  bool // the second RETR answers -ERR, and the connection closes at the next command
	statDeleted bool // STAT counts the messages marked deleted
	quitKeeps   bool // QUIT removes nothing
	quitExtra   bool // QUIT also removes a message nobody deleted
	dropApplies bool // a session that ends without QUIT still removes what it marked
	cutAt       int  // the connection closes at this command
	retrRefused bool // the first RETR answers -ERR
	// lingers refuses this many logins with IN-USE after a session ends
	// without QUIT, as a server that has not noticed the drop yet.
	lingers int
}

func newMaildrop(n int) *maildrop {
	m := &maildrop{verbs: map[string]int{}, seen: map[string]bool{}, faultIn: 1}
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
		retrs   int
		cutNext bool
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
		faulty := mine && session == m.faultIn
		if faulty && ((m.cutAt > 0 && n >= m.cutAt) || cutNext) {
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
				if faulty && m.renumberAt > 0 && n >= m.renumberAt {
					no = len(msgs) - i
				}
				if faulty && m.swapAt > 0 && n >= m.swapAt && no <= 2 && !deleted[1] && !deleted[2] {
					no = 3 - no
				}
				fmt.Fprintf(&b, "%d %s\r\n", no, u)
			}
			reply = b.String() + "."
		case "RETR":
			if faulty {
				retrs++
			}
			switch {
			case faulty && m.retrRefused && retrs == 1:
				reply = "-ERR no such message"
			case faulty && m.errThenCut && retrs == 2:
				reply = "-ERR [SYS/TEMP] try later"
				cutNext = true
			case num < 1 || num > len(msgs) || deleted[num]:
				reply = "-ERR no such message"
			default:
				lines := []string{"Subject: " + msgs[num-1], "", "one", "two", "three", "four"}
				switch {
				case faulty && m.bodyLose && retrs%2 == 0:
					lines = append(lines[:3], lines[4:]...)
				case faulty && m.bodyRepeat && retrs%2 == 0:
					lines = append(lines[:4], lines[3:]...)
				}
				m.seen[msgs[num-1]] = true
				reply = "+OK\r\n" + strings.Join(lines, "\r\n") + "\r\n."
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
			if faulty && m.quitExtra {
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
			rows: map[string][2]int{"UIDL check": {-1, 0}, "STAT check": {-1, 0}, "QUIT check": {1, 0}, "RETR": {8, 0}, "RETR check": {4, 0}, "DELE": {2, 0}, "drop check": {0, 0}}},
		{name: "two numbers swap their messages", setup: func(m *maildrop) { m.swapAt = 4 }, left: 8,
			rows: map[string][2]int{"UIDL check": {-1, -1}, "STAT check": {-1, 0}, "QUIT check": {1, 0}}},
		{name: "RETR loses a piece of the body", setup: func(m *maildrop) { m.bodyLose = true }, left: 10,
			rows: map[string][2]int{"RETR check": {-1, -1}, "QUIT check": {1, 0}, "drop check": {0, 0}}},
		{name: "RETR repeats a piece of the body", setup: func(m *maildrop) { m.bodyRepeat = true }, left: 10,
			rows: map[string][2]int{"RETR check": {-1, -1}, "QUIT check": {1, 0}, "drop check": {0, 0}}},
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
		{name: "lost after an -ERR", setup: func(m *maildrop) { m.errThenCut = true }, wantErr: "EOF", left: 10,
			rows: map[string][2]int{"RETR": {-1, 2}, "drop check": {1, 0}}},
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
	buf := &syncBuf{}
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(buf, nil)))
	defer slog.SetDefault(old)
	c := stats.New()
	if err := d.Held(ctx, 0, c); err != nil {
		t.Fatalf("Held: %v", err)
	}
	// RETR set read marks, so the session still logs its end.
	buf.mu.Lock()
	var ended []map[string]any
	for _, l := range strings.Split(strings.TrimSpace(buf.b.String()), "\n") {
		var e map[string]any
		if json.Unmarshal([]byte(l), &e) == nil && e["msg"] == "pop3: held session ended" {
			ended = append(ended, e)
		}
	}
	buf.mu.Unlock()
	if len(ended) != 1 || ended[0]["quit"] != false || ended[0]["retrieved"] == "" {
		t.Errorf("held session ended lines %v, want one with quit false and what it retrieved", ended)
	}
	if m.count("QUIT") != 0 {
		t.Errorf("QUIT issued %d times at the end of the run", m.count("QUIT"))
	}
	if n := c.Summary().Commands["drop check"].Count + c.Summary().Commands["QUIT check"].Count; n != 0 {
		t.Errorf("%d checks at the end of the run", n)
	}
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

// A lost session logs the command it was on, the error, the time, and the
// -ERR line it ended after when there was one.
func TestHeldSessionLogsTheLoss(t *testing.T) {
	for _, tc := range []struct {
		name    string
		setup   func(*maildrop)
		command string
		after   string
	}{
		{name: "after an -ERR", setup: func(m *maildrop) { m.errThenCut = true }, command: "RETR", after: "pop3: -ERR [SYS/TEMP] try later"},
		{name: "with no -ERR", setup: func(m *maildrop) { m.cutAt = 20 }, command: "", after: ""},
		{name: "an -ERR, then an OK, then lost", setup: func(m *maildrop) { m.retrRefused = true; m.cutAt = 20 }, command: "", after: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buf := &syncBuf{}
			old := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(buf, nil)))
			defer slog.SetDefault(old)
			m := newMaildrop(10)
			tc.setup(m)
			d, err := pop3drv.New(pop3drv.Config{
				Addr: m.serve(t), Users: []string{"u1@example.com"}, Password: "pw", Timeout: 2 * time.Second,
				MessagesPerSession: 4, Delete: true, Hold: time.Second, Pace: time.Millisecond,
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := d.Held(context.Background(), 0, stats.New()); err == nil {
				t.Fatal("Held: no error for a lost session")
			}
			buf.mu.Lock()
			defer buf.mu.Unlock()
			var lost []map[string]any
			for _, l := range strings.Split(strings.TrimSpace(buf.b.String()), "\n") {
				var e map[string]any
				if json.Unmarshal([]byte(l), &e) == nil && e["msg"] == "pop3: session lost, the client logs in again" {
					lost = append(lost, e)
				}
			}
			if len(lost) != 1 {
				t.Fatalf("%d session-lost lines, want 1:\n%s", len(lost), buf.b.String())
			}
			e := lost[0]
			if tc.command != "" && e["command"] != tc.command {
				t.Errorf("command = %v, want %s", e["command"], tc.command)
			}
			if e["command"] == "" || !strings.Contains(fmt.Sprint(e["err"]), "EOF") || e["at"] == nil || e["after"] != tc.after {
				t.Errorf("line %v: want a command, the EOF error, the time and after %q", e, tc.after)
			}
		})
	}
}

// The read marks of a run are exactly the messages the held session says it
// retrieved: no read of a message happens outside it.
func TestHeldSessionReadsOnlyWhatItLogs(t *testing.T) {
	buf := &syncBuf{}
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(buf, nil)))
	defer slog.SetDefault(old)
	m := newMaildrop(10)
	d, err := pop3drv.New(pop3drv.Config{
		Addr: m.serve(t), Users: []string{"u1@example.com"}, Password: "pw", Timeout: 2 * time.Second,
		MessagesPerSession: 4, Hold: 120 * time.Millisecond, Pace: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Held(context.Background(), 0, stats.New()); err != nil {
		t.Fatalf("Held: %v", err)
	}
	buf.mu.Lock()
	var retrieved []string
	for _, l := range strings.Split(strings.TrimSpace(buf.b.String()), "\n") {
		var e map[string]any
		if json.Unmarshal([]byte(l), &e) == nil && e["msg"] == "pop3: held session ended" {
			retrieved = append(retrieved, strings.Split(fmt.Sprint(e["retrieved"]), ",")...)
		}
	}
	buf.mu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()
	want := map[string]bool{}
	for _, u := range retrieved {
		want[u] = true
	}
	if len(want) != 4 || len(m.seen) != len(want) {
		t.Fatalf("read %v, the session logged %v; want the same 4", m.seen, retrieved)
	}
	for u := range m.seen {
		if !want[u] {
			t.Errorf("%s read, not in the session's log %v", u, retrieved)
		}
	}
}
