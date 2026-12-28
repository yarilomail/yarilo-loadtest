package imapdrv_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/yarilomail/yarilo-loadtest/internal/imapdrv"
	"github.com/yarilomail/yarilo-loadtest/internal/stats"
)

func TestIdleRows(t *testing.T) {
	cases := []struct {
		name       string
		events     []string
		close      bool
		wantLogins func(int) bool
		// row is the row that must carry errors, and wantErr its first error;
		// an empty row means no row has an error.
		row, wantErr string
		// ended says the run logs an ended stream, in the IDLE command.
		ended bool
	}{
		{name: "refreshed and kept", wantLogins: func(n int) bool { return n == 1 }},
		{name: "expunge explains a smaller count",
			events:     []string{"* 3 EXISTS", "* 1 EXPUNGE", "* 2 EXISTS"},
			wantLogins: func(n int) bool { return n == 1 }},
		{name: "a smaller count with no expunge",
			events: []string{"* 3 EXISTS", "* 2 EXISTS"}, wantLogins: func(n int) bool { return n == 1 },
			row: "IDLE count", wantErr: "EXISTS fell below"},
		{name: "server closes the session",
			close: true, wantLogins: func(n int) bool { return n >= 2 },
			row: "IDLE stream", wantErr: "the server ended the session", ended: true},
		{name: "server says BYE",
			events: []string{"* BYE shutting down"}, close: true, wantLogins: func(n int) bool { return n >= 2 },
			row: "IDLE stream", wantErr: "BYE shutting down", ended: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lines := logLines(t)
			srv := newFake()
			srv.idleEvents, srv.idleClose = tc.events, tc.close
			addr := srv.serve(t)
			d := testDriver(t, addr, imapdrv.Config{Users: []string{"u1@example.com"}, MailboxesPerUser: 1})
			c := stats.New()
			ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
			defer cancel()
			if err := d.RunIdle(ctx, imapdrv.IdleConfig{Clients: 1, Refresh: 50 * time.Millisecond, Reopen: 10 * time.Millisecond}, c); err != nil {
				t.Fatalf("run: %v", err)
			}
			s := c.Summary()
			if n := len(srv.snapshot(func(f *fakeIMAP) []string { return f.logins })); !tc.wantLogins(n) {
				t.Errorf("logins = %d", n)
			}
			if s.Commands["IDLE done"].Count < 2 {
				t.Errorf("IDLE done rows = %d, want the session refreshed", s.Commands["IDLE done"].Count)
			}
			for name, st := range s.Commands {
				if name == tc.row {
					if st.Errors == 0 || !strings.Contains(st.FirstError, tc.wantErr) {
						t.Errorf("%s: errors %d, first %q, want %q", name, st.Errors, st.FirstError, tc.wantErr)
					}
					continue
				}
				if st.Errors != 0 {
					t.Errorf("%s: %d errors, first %q", name, st.Errors, st.FirstError)
				}
			}
			if tc.row != "" && s.Commands[tc.row].Count == 0 {
				t.Errorf("no %s row", tc.row)
			}
			ended := lines("imap idle: stream ended")
			if !tc.ended {
				if len(ended) != 0 {
					t.Errorf("a kept stream logged an end: %v", ended)
				}
				return
			}
			if len(ended) == 0 {
				t.Fatal("no line for the ended stream")
			}
			l := ended[0]
			if l["client"] != 0.0 || l["user"] != "u1@example.com" || l["command"] != "IDLE" ||
				!strings.Contains(fmt.Sprint(l["err"]), tc.wantErr) || l["at"] == nil {
				t.Errorf("ended line = %v, want client 0, user, command IDLE, err %q and a time", l, tc.wantErr)
			}
		})
	}
}

func TestIdleConfigRefused(t *testing.T) {
	d := testDriver(t, "127.0.0.1:1", imapdrv.Config{Users: []string{"u1@example.com"}})
	for _, cfg := range []imapdrv.IdleConfig{
		{Clients: -1, Refresh: time.Second, Reopen: time.Second},
		{Clients: 1, Refresh: 0, Reopen: time.Second},
		{Clients: 1, Refresh: time.Second, Reopen: 0},
	} {
		if err := d.RunIdle(context.Background(), cfg, stats.New()); err == nil {
			t.Errorf("%+v accepted", cfg)
		}
	}
}
