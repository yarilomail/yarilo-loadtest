package sievedrv_test

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"fmt"
	"io"
	"math/big"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/yarilomail/yarilo-loadtest/internal/sievedrv"
	"github.com/yarilomail/yarilo-loadtest/internal/stats"
)

const testPassword = "s3cret-stand-pw"

// fakeSieve is one user's ManageSieve server. It records the verbs it was
// asked and cancels the run after stopAfter of them.
type fakeSieve struct {
	mu        sync.Mutex
	verbs     []string
	seen      map[string]int
	scripts   map[string]string
	active    string
	stopAfter int
	cancel    context.CancelFunc
	tlsConf   *tls.Config

	corruptGet  bool // GETSCRIPT answers other content than was stored
	omitList    bool // LISTSCRIPTS leaves the scripts out
	keepDeleted bool // DELETESCRIPT answers OK and keeps the script
	// refuseDelete answers DELETESCRIPT of this name NO and keeps it.
	refuseDelete string
	// putsAllowed refuses every PUTSCRIPT after this many with NO (QUOTA).
	putsAllowed int
	// tryLater answers the tryLaterNth command of this verb with NO
	// (TRYLATER); tryLaterRuns says whether the command ran first.
	tryLater     string
	tryLaterNth  int
	tryLaterRuns bool
	// endAt ends the session at this command: "bye", "close" or "silent".
	endAt  int
	endHow string
}

func newFake(stopAfter int, cancel context.CancelFunc) *fakeSieve {
	return &fakeSieve{scripts: map[string]string{}, seen: map[string]int{}, stopAfter: stopAfter, cancel: cancel}
}

func (f *fakeSieve) issued() map[string]int {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string]int{}
	for _, v := range f.verbs {
		out[v]++
	}
	return out
}

func (f *fakeSieve) serve(t *testing.T) string {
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
			go f.handle(conn)
		}
	}()
	return ln.Addr().String()
}

func (f *fakeSieve) capabilities(conn net.Conn, tlsOn bool) {
	fmt.Fprint(conn, "\"IMPLEMENTATION\" \"fake\"\r\n\"SASL\" \"PLAIN\"\r\n")
	if f.tlsConf != nil && !tlsOn {
		fmt.Fprint(conn, "\"STARTTLS\"\r\n")
	}
	fmt.Fprint(conn, "OK\r\n")
}

// args are the quoted arguments of a command line.
func args(rest string) []string {
	var out []string
	for _, f := range strings.Fields(rest) {
		if q, err := strconv.Unquote(f); err == nil {
			out = append(out, q)
		}
	}
	return append(out, "", "")
}

func (f *fakeSieve) handle(conn net.Conn) {
	defer func() { conn.Close() }() //nolint:errcheck
	f.capabilities(conn, false)
	br := bufio.NewReader(conn)
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return
		}
		line = strings.TrimRight(line, "\r\n")
		var literal string
		if open := strings.LastIndexByte(line, '{'); open >= 0 && strings.HasSuffix(line, "+}") {
			n, _ := strconv.Atoi(line[open+1 : len(line)-2])
			p := make([]byte, n+2)
			if _, err := io.ReadFull(br, p); err != nil {
				return
			}
			literal = string(p[:n])
			line = strings.TrimSpace(line[:open])
		}
		verb, rest, _ := strings.Cut(line, " ")
		verb = strings.ToUpper(verb)
		a := args(rest)

		f.mu.Lock()
		f.verbs = append(f.verbs, verb)
		f.seen[verb]++
		nth := f.seen[verb]
		stop := f.stopAfter > 0 && len(f.verbs) >= f.stopAfter
		end := f.endAt > 0 && len(f.verbs) == f.endAt
		trying := f.tryLater == verb && f.tryLaterNth == nth
		run := !trying || f.tryLaterRuns
		reply := "OK"
		switch {
		case end && f.endHow == "bye":
			reply = "BYE \"server going down\""
		case end:
			reply = ""
		case verb == "STARTTLS":
		case verb == "AUTHENTICATE":
			raw, _ := base64.StdEncoding.DecodeString(a[1])
			if parts := strings.Split(string(raw), "\x00"); len(parts) != 3 || parts[2] != testPassword {
				reply = "NO \"authentication failed\""
			}
		case verb == "PUTSCRIPT" && f.putsAllowed > 0 && nth > f.putsAllowed:
			reply = "NO (QUOTA) \"over quota\""
		case verb == "PUTSCRIPT":
			if run {
				f.scripts[a[0]] = literal
			}
		case verb == "GETSCRIPT":
			body, ok := f.scripts[a[0]]
			if !ok {
				reply = "NO (NONEXISTENT) \"no such script\""
				break
			}
			if f.corruptGet {
				body = strings.Replace(body, "version", "versi0n", 1)
			}
			reply = fmt.Sprintf("{%d}\r\n%s\r\nOK", len(body), body)
		case verb == "LISTSCRIPTS":
			var b strings.Builder
			for n := range f.scripts {
				if f.omitList {
					continue
				}
				if n == f.active {
					fmt.Fprintf(&b, "%q ACTIVE\r\n", n)
				} else {
					fmt.Fprintf(&b, "%q\r\n", n)
				}
			}
			reply = b.String() + "OK"
		case verb == "SETACTIVE":
			if _, ok := f.scripts[a[0]]; !ok {
				reply = "NO (NONEXISTENT) \"no such script\""
			} else if run {
				f.active = a[0]
			}
		case verb == "DELETESCRIPT":
			switch _, ok := f.scripts[a[0]]; {
			case !ok:
				reply = "NO (NONEXISTENT) \"no such script\""
			case a[0] == f.active:
				reply = "NO (ACTIVE) \"script is active\""
			case a[0] == f.refuseDelete:
				reply = "NO \"Server error deleting script.\""
			case run && !f.keepDeleted:
				delete(f.scripts, a[0])
			}
		case verb == "RENAMESCRIPT":
			_, from := f.scripts[a[0]]
			_, to := f.scripts[a[1]]
			switch {
			case !from:
				reply = "NO (NONEXISTENT) \"no such script\""
			case to:
				reply = "NO (ALREADYEXISTS) \"exists\""
			case run:
				f.scripts[a[1]] = f.scripts[a[0]]
				delete(f.scripts, a[0])
				if f.active == a[0] {
					f.active = a[1]
				}
			}
		case verb == "CHECKSCRIPT", verb == "HAVESPACE", verb == "NOOP":
		default:
			reply = "NO \"unknown\""
		}
		if trying && reply == "OK" {
			reply = "NO (TRYLATER) \"try again later\""
		}
		how := f.endHow
		f.mu.Unlock()

		if end && how == "close" {
			return
		}
		if end && how == "silent" {
			io.Copy(io.Discard, br) //nolint:errcheck
			return
		}
		fmt.Fprint(conn, reply+"\r\n")
		if verb == "STARTTLS" {
			tc := tls.Server(conn, f.tlsConf)
			if tc.HandshakeContext(context.Background()) != nil {
				return
			}
			conn, br = tc, bufio.NewReader(tc)
			f.capabilities(conn, true)
		}
		if end {
			return
		}
		if stop && f.cancel != nil {
			f.cancel()
		}
	}
}

func selfSigned(t *testing.T) *tls.Config {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "127.0.0.1"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}, MinVersion: tls.VersionTLS12}
}

// row is one summary row a case expects: how many observations and errors.
// A negative count means "at least one".
type row struct {
	name          string
	count, errors int
}

// One persistent session against one fake: a NO and a wrong answer leave the
// session going, a BYE, the end of the stream and a timeout end it, and a
// TRYLATER is settled by asking the server.
func TestRunClient(t *testing.T) {
	for _, tc := range []struct {
		name     string
		profile  string
		password string
		scripts  int
		starttls bool
		setup    func(*fakeSieve)
		want     []string // verbs the server must see
		absent   []string // verbs it must not see
		rows     []row
		// logins is how many sessions the client opened; 1 = it went on.
		logins  int
		wantErr string
	}{
		{name: "default mix", logins: 1,
			want: []string{"AUTHENTICATE", "PUTSCRIPT", "GETSCRIPT", "LISTSCRIPTS", "SETACTIVE", "DELETESCRIPT", "RENAMESCRIPT", "CHECKSCRIPT", "HAVESPACE", "NOOP"},
			rows: []row{{"GETSCRIPT check", -1, 0}, {"LISTSCRIPTS check", -1, 0}, {"DELETESCRIPT", -1, 0}, {"RENAMESCRIPT", -1, 0}, {"SETACTIVE", -1, 0}}},
		{name: "reads store their script first", profile: "get=100", logins: 1,
			want: []string{"PUTSCRIPT", "GETSCRIPT"}, absent: []string{"NOOP", "DELETESCRIPT"}},
		{name: "over STARTTLS", starttls: true, logins: 1, want: []string{"STARTTLS", "AUTHENTICATE", "GETSCRIPT"}},

		{name: "a new session takes the scripts an earlier one left", profile: "put=1,rename=1,list=1,get=1", logins: 1,
			setup: func(f *fakeSieve) { f.scripts["loadtest-0-1-r"] = "left by an earlier session" },
			rows:  []row{{"RENAMESCRIPT", -1, 0}, {"LISTSCRIPTS check", -1, 0}, {"GETSCRIPT check", -1, 0}}},
		// The pairs of docs-internal#666 were left by the run before it, on a
		// server that answered commands with other commands' replies.
		{name: "a slot whose two names an earlier run left keeps one", profile: "put=1,rename=1,list=1,get=1", logins: 1,
			setup: func(f *fakeSieve) {
				f.scripts["loadtest-0-1"], f.scripts["loadtest-0-1-r"] = "left by an earlier run", "left by an earlier run"
			},
			rows: []row{{"DELETESCRIPT pair", 1, 0}, {"RENAMESCRIPT", -1, 0}, {"LISTSCRIPTS check", -1, 0}, {"GETSCRIPT check", -1, 0}}},
		// Deleting the active name would be refused NO (ACTIVE): an error in the pair row.
		{name: "a slot whose two names an earlier run left keeps the active one", profile: "put=1,rename=1,list=1,get=1", logins: 1,
			setup: func(f *fakeSieve) {
				f.scripts["loadtest-0-0"], f.scripts["loadtest-0-0-r"] = "left by an earlier run", "left by an earlier run"
				f.active = "loadtest-0-0-r"
			},
			rows: []row{{"DELETESCRIPT pair", 1, 0}, {"RENAMESCRIPT", -1, 0}, {"LISTSCRIPTS check", -1, 0}, {"GETSCRIPT check", -1, 0}}},
		{name: "a slot whose pair cannot be undone goes on", profile: "put=1,list=1,get=1", logins: 1,
			setup: func(f *fakeSieve) {
				f.scripts["loadtest-0-1"], f.scripts["loadtest-0-1-r"] = "left by an earlier run", "left by an earlier run"
				f.refuseDelete = "loadtest-0-1-r"
			},
			rows: []row{{"DELETESCRIPT pair", 1, 1}, {"LISTSCRIPTS check", -1, 0}}},
		{name: "a slot with one name deletes nothing", profile: "put=1,rename=1,list=1,get=1", logins: 1,
			setup: func(f *fakeSieve) { f.scripts["loadtest-0-1-r"] = "left by an earlier session" },
			rows:  []row{{"DELETESCRIPT pair", 0, 0}, {"RENAMESCRIPT", -1, 0}}},
		{name: "NO: a refused PUTSCRIPT keeps what the client stored", profile: "put=1,get=1", scripts: 1, logins: 1,
			setup: func(f *fakeSieve) { f.putsAllowed = 1 },
			rows:  []row{{"PUTSCRIPT", -1, -1}, {"GETSCRIPT check", -1, 0}}},
		{name: "NO: a refused login ends the session", password: "wrong-" + testPassword, wantErr: "login u1@example.com: managesieve: AUTHENTICATE: refused: NO"},

		{name: "lost: BYE", logins: 1, setup: func(f *fakeSieve) { f.endAt, f.endHow = 12, "bye" },
			wantErr: `session lost: BYE "server going down"`},
		{name: "lost: end of stream", logins: 1, setup: func(f *fakeSieve) { f.endAt, f.endHow = 12, "close" },
			wantErr: "session lost: read: EOF"},
		{name: "lost: timeout", logins: 1, setup: func(f *fakeSieve) { f.endAt, f.endHow = 12, "silent" },
			wantErr: "i/o timeout"},

		{name: "wrong: GETSCRIPT answers other content", profile: "put=1,get=1", logins: 1,
			setup: func(f *fakeSieve) { f.corruptGet = true }, rows: []row{{"GETSCRIPT check", -1, -1}, {"GETSCRIPT", -1, 0}}},
		{name: "wrong: LISTSCRIPTS leaves a stored script out", profile: "put=1,list=1", logins: 1,
			setup: func(f *fakeSieve) { f.omitList = true }, rows: []row{{"LISTSCRIPTS check", -1, -1}, {"LISTSCRIPTS", -1, 0}}},
		{name: "wrong: LISTSCRIPTS lists a deleted script", profile: "put=1,delete=1,list=1", logins: 1,
			setup: func(f *fakeSieve) { f.keepDeleted = true }, rows: []row{{"LISTSCRIPTS check", -1, -1}}},

		{name: "TRYLATER: DELETESCRIPT that ran", profile: "put=1,delete=1,list=1,get=1", logins: 1,
			setup: func(f *fakeSieve) { f.tryLater, f.tryLaterNth, f.tryLaterRuns = "DELETESCRIPT", 1, true },
			rows:  []row{{"TRYLATER done", 1, 0}, {"TRYLATER not done", 0, 0}, {"LISTSCRIPTS check", -1, 0}, {"GETSCRIPT check", -1, 0}}},
		{name: "TRYLATER: DELETESCRIPT that did not run", profile: "put=1,delete=1,list=1,get=1", logins: 1,
			setup: func(f *fakeSieve) { f.tryLater, f.tryLaterNth = "DELETESCRIPT", 1 },
			rows:  []row{{"TRYLATER not done", 1, 0}, {"TRYLATER done", 0, 0}, {"LISTSCRIPTS check", -1, 0}, {"GETSCRIPT check", -1, 0}}},
		{name: "TRYLATER: RENAMESCRIPT that ran", profile: "put=1,rename=1,list=1,get=1", logins: 1,
			setup: func(f *fakeSieve) { f.tryLater, f.tryLaterNth, f.tryLaterRuns = "RENAMESCRIPT", 1, true },
			rows:  []row{{"TRYLATER done", 1, 0}, {"LISTSCRIPTS check", -1, 0}, {"GETSCRIPT check", -1, 0}}},
		{name: "TRYLATER: RENAMESCRIPT that did not run", profile: "put=1,rename=1,list=1,get=1", logins: 1,
			setup: func(f *fakeSieve) { f.tryLater, f.tryLaterNth = "RENAMESCRIPT", 1 },
			rows:  []row{{"TRYLATER not done", 1, 0}, {"LISTSCRIPTS check", -1, 0}, {"GETSCRIPT check", -1, 0}}},
		{name: "TRYLATER: PUTSCRIPT of a new script that ran", profile: "put=1,list=1,get=1", scripts: 1, logins: 1,
			setup: func(f *fakeSieve) { f.tryLater, f.tryLaterNth, f.tryLaterRuns = "PUTSCRIPT", 1, true },
			rows:  []row{{"TRYLATER done", 1, 0}, {"LISTSCRIPTS check", -1, 0}, {"GETSCRIPT check", -1, 0}}},
		{name: "TRYLATER: PUTSCRIPT of a new script that did not run", profile: "put=1,list=1,get=1", scripts: 1, logins: 1,
			setup: func(f *fakeSieve) { f.tryLater, f.tryLaterNth = "PUTSCRIPT", 1 },
			rows:  []row{{"TRYLATER not done", 1, 0}, {"LISTSCRIPTS check", -1, 0}, {"GETSCRIPT check", -1, 0}}},
		{name: "TRYLATER: PUTSCRIPT over a script that ran", profile: "put=1,list=1,get=1", scripts: 1, logins: 1,
			setup: func(f *fakeSieve) { f.tryLater, f.tryLaterNth, f.tryLaterRuns = "PUTSCRIPT", 2, true },
			rows:  []row{{"TRYLATER done", 1, 0}, {"LISTSCRIPTS check", -1, 0}, {"GETSCRIPT check", -1, 0}}},
		{name: "TRYLATER: PUTSCRIPT over a script that did not run", profile: "put=1,list=1,get=1", scripts: 1, logins: 1,
			setup: func(f *fakeSieve) { f.tryLater, f.tryLaterNth = "PUTSCRIPT", 2 },
			rows:  []row{{"TRYLATER not done", 1, 0}, {"LISTSCRIPTS check", -1, 0}, {"GETSCRIPT check", -1, 0}}},
		{name: "TRYLATER: SETACTIVE that ran", profile: "put=1,activate=1", logins: 1,
			setup: func(f *fakeSieve) { f.tryLater, f.tryLaterNth, f.tryLaterRuns = "SETACTIVE", 1, true },
			rows:  []row{{"TRYLATER done", 1, 0}}},
		{name: "TRYLATER: SETACTIVE that did not run", profile: "put=1,activate=1", logins: 1,
			setup: func(f *fakeSieve) { f.tryLater, f.tryLaterNth = "SETACTIVE", 1 },
			rows:  []row{{"TRYLATER not done", 1, 0}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			srv := newFake(150, cancel)
			if tc.starttls {
				srv.tlsConf = selfSigned(t)
			}
			if tc.setup != nil {
				tc.setup(srv)
			}
			profile, err := sievedrv.ParseProfile(tc.profile)
			if err != nil {
				t.Fatal(err)
			}
			password, scripts := tc.password, tc.scripts
			if password == "" {
				password = testPassword
			}
			if scripts == 0 {
				scripts = 2
			}
			d, err := sievedrv.New(sievedrv.Config{
				Addr: srv.serve(t), Users: []string{"u1@example.com"}, Password: password,
				StartTLS: tc.starttls, Insecure: true, Timeout: 500 * time.Millisecond,
				Scripts: scripts, ScriptSize: 300, Profile: profile,
			})
			if err != nil {
				t.Fatal(err)
			}
			c := stats.New()
			c.BindRun(ctx)
			err = d.RunClient(ctx, 0, c)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want it to name %q", err, tc.wantErr)
				}
				if strings.Contains(err.Error(), testPassword) ||
					strings.Contains(err.Error(), base64.StdEncoding.EncodeToString([]byte("\x00u1@example.com\x00"+password))) {
					t.Errorf("err = %q carries the credentials", err)
				}
			} else if err != nil {
				t.Fatalf("RunClient: %v", err)
			}
			got := srv.issued()
			if tc.logins > 0 && got["AUTHENTICATE"] != tc.logins {
				t.Errorf("AUTHENTICATE issued %d times, want %d", got["AUTHENTICATE"], tc.logins)
			}
			for _, v := range tc.want {
				if got[v] == 0 {
					t.Errorf("%s never issued; issued %v", v, got)
				}
			}
			for _, v := range tc.absent {
				if got[v] != 0 {
					t.Errorf("%s issued %d times; the profile leaves it out", v, got[v])
				}
			}
			sum := c.Summary().Commands
			for _, r := range tc.rows {
				st := sum[r.name]
				if (r.count < 0 && st.Count == 0) || (r.count >= 0 && st.Count != r.count) ||
					(r.errors < 0 && st.Errors == 0) || (r.errors >= 0 && st.Errors != r.errors) {
					t.Errorf("row %q = %d observed, %d errors (%s); want %d, %d (-1 = at least one)",
						r.name, st.Count, st.Errors, st.FirstError, r.count, r.errors)
				}
			}
		})
	}
}

func TestParseProfile(t *testing.T) {
	for _, tc := range []struct {
		spec    string
		want    sievedrv.Profile
		wantErr string
	}{
		{spec: "", want: sievedrv.DefaultProfile()},
		{spec: "put=5, GET=7,havespace=1,delete=2,rename=3", want: sievedrv.Profile{Put: 5, Get: 7, HaveSpace: 1, Delete: 2, Rename: 3}},
		{spec: "put=0,get=0", wantErr: "every weight is zero"},
		{spec: "fetch=3", wantErr: "unknown command"},
		{spec: "put", wantErr: "not name=weight"},
		{spec: "put=-1", wantErr: "no usable weight"},
	} {
		t.Run(tc.spec, func(t *testing.T) {
			got, err := sievedrv.ParseProfile(tc.spec)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("got %+v, %v; want %+v", got, err, tc.want)
			}
		})
	}
}

func TestNewRefuses(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cfg     sievedrv.Config
		wantErr string
	}{
		{"no users", sievedrv.Config{Scripts: 1}, "no users"},
		{"no scripts", sievedrv.Config{Users: []string{"u"}}, "-scripts"},
		{"negative size", sievedrv.Config{Users: []string{"u"}, Scripts: 1, ScriptSize: -1}, "-script-size"},
		{"delete with one script", sievedrv.Config{Users: []string{"u"}, Scripts: 1}, "delete needs -scripts 2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := sievedrv.New(tc.cfg); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want %q", err, tc.wantErr)
			}
		})
	}
}
