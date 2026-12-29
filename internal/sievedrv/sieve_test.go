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

// fakeSieve answers the driver and records what it was asked. It cancels the
// run after stopAfter commands, so a test ends on the server's count.
type fakeSieve struct {
	mu        sync.Mutex
	verbs     []string
	scripts   map[string]string
	stopAfter int
	cancel    context.CancelFunc
	// corruptGet answers GETSCRIPT with other content than was stored.
	corruptGet bool
	// omitList leaves the scripts out of LISTSCRIPTS.
	omitList bool
	// refusePut answers NO to PUTSCRIPT.
	refusePut bool
	tlsConf   *tls.Config
}

func newFake(stopAfter int, cancel context.CancelFunc) *fakeSieve {
	return &fakeSieve{scripts: map[string]string{}, stopAfter: stopAfter, cancel: cancel}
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
		arg, _, _ := strings.Cut(strings.TrimSpace(rest), " ")
		name, _ := strconv.Unquote(arg)

		f.mu.Lock()
		f.verbs = append(f.verbs, verb)
		done := f.stopAfter > 0 && len(f.verbs) >= f.stopAfter
		corrupt, omit, refuse := f.corruptGet, f.omitList, f.refusePut
		f.mu.Unlock()

		switch verb {
		case "STARTTLS":
			fmt.Fprint(conn, "OK\r\n")
			tc := tls.Server(conn, f.tlsConf)
			if tc.HandshakeContext(context.Background()) != nil {
				return
			}
			conn, br = tc, bufio.NewReader(tc)
			f.capabilities(conn, true)
		case "AUTHENTICATE":
			fields := strings.Fields(rest)
			raw, _ := base64.StdEncoding.DecodeString(strings.Trim(fields[len(fields)-1], `"`))
			if parts := strings.Split(string(raw), "\x00"); len(parts) != 3 || parts[2] != testPassword {
				fmt.Fprint(conn, "NO \"authentication failed\"\r\n")
				continue
			}
			fmt.Fprint(conn, "OK\r\n")
		case "PUTSCRIPT":
			if refuse {
				fmt.Fprint(conn, "NO (QUOTA) \"over quota\"\r\n")
				continue
			}
			f.mu.Lock()
			f.scripts[name] = literal
			f.mu.Unlock()
			fmt.Fprint(conn, "OK\r\n")
		case "GETSCRIPT":
			f.mu.Lock()
			body := f.scripts[name]
			f.mu.Unlock()
			if corrupt {
				body = strings.Replace(body, "version", "versi0n", 1)
			}
			fmt.Fprintf(conn, "{%d}\r\n%s\r\nOK\r\n", len(body), body)
		case "LISTSCRIPTS":
			f.mu.Lock()
			for n := range f.scripts {
				if !omit {
					fmt.Fprintf(conn, "%q\r\n", n)
				}
			}
			f.mu.Unlock()
			fmt.Fprint(conn, "OK\r\n")
		case "SETACTIVE", "CHECKSCRIPT", "HAVESPACE", "NOOP":
			fmt.Fprint(conn, "OK\r\n")
		default:
			fmt.Fprint(conn, "NO \"unknown\"\r\n")
		}
		if done && f.cancel != nil {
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

// One persistent session issues the profile's commands and checks what the
// server answers against what it stored; a wrong answer ends the session.
func TestRunClient(t *testing.T) {
	for _, tc := range []struct {
		name     string
		profile  string
		password string
		starttls bool
		setup    func(*fakeSieve)
		// want are the verbs the server must see; absent must not appear.
		want    []string
		absent  []string
		wantErr string
	}{
		{name: "default mix", password: testPassword,
			want: []string{"AUTHENTICATE", "PUTSCRIPT", "GETSCRIPT", "LISTSCRIPTS", "SETACTIVE", "CHECKSCRIPT", "HAVESPACE", "NOOP"}},
		{name: "reads store their script first", profile: "get=100", password: testPassword,
			want: []string{"PUTSCRIPT", "GETSCRIPT"}, absent: []string{"LISTSCRIPTS", "NOOP"}},
		{name: "over STARTTLS", password: testPassword, starttls: true,
			setup: func(f *fakeSieve) {}, want: []string{"STARTTLS", "AUTHENTICATE", "GETSCRIPT"}},
		{name: "GETSCRIPT answers other content", profile: "put=1,get=1", password: testPassword,
			setup: func(f *fakeSieve) { f.corruptGet = true }, wantErr: "GETSCRIPT loadtest-0-"},
		{name: "LISTSCRIPTS leaves a stored script out", profile: "put=1,list=1", password: testPassword,
			setup: func(f *fakeSieve) { f.omitList = true }, wantErr: "LISTSCRIPTS does not list"},
		{name: "PUTSCRIPT refused", profile: "put=1", password: testPassword,
			setup: func(f *fakeSieve) { f.refusePut = true }, wantErr: "PUTSCRIPT: refused"},
		{name: "login refused", password: "wrong-" + testPassword, wantErr: "login u1@example.com"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			srv := newFake(130, cancel)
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
			d, err := sievedrv.New(sievedrv.Config{
				Addr: srv.serve(t), Users: []string{"u1@example.com"}, Password: tc.password,
				StartTLS: tc.starttls, Insecure: true, Timeout: 5 * time.Second,
				Scripts: 2, ScriptSize: 300, Profile: profile,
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
					strings.Contains(err.Error(), base64.StdEncoding.EncodeToString([]byte("\x00u1@example.com\x00"+tc.password))) {
					t.Errorf("err = %q carries the credentials", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("RunClient: %v", err)
			}
			got := srv.issued()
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
		{spec: "put=5, GET=7,havespace=1", want: sievedrv.Profile{Put: 5, Get: 7, HaveSpace: 1}},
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
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := sievedrv.New(tc.cfg); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want %q", err, tc.wantErr)
			}
		})
	}
}
