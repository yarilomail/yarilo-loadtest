package main

import (
	"bufio"
	"context"
	"io"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestMain runs main itself when a test starts this binary again with
// LOADTEST_AS_MAIN set, so a test can run the tool as a job does.
func TestMain(m *testing.M) {
	if os.Getenv("LOADTEST_AS_MAIN") == "1" {
		for i, a := range os.Args {
			if a == "--" {
				os.Args = append([]string{os.Args[0]}, os.Args[i+1:]...)
				break
			}
		}
		main()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func TestThePasswordComesFromOneSource(t *testing.T) {
	env := map[string]string{"LT_PW": "from-env", "LT_EMPTY": ""}
	lookup := func(k string) (string, bool) { v, ok := env[k]; return v, ok }
	tests := []struct {
		name, flagValue, envName, want, wantErr string
	}{
		{name: "flag only", flagValue: "from-flag", want: "from-flag"},
		{name: "variable only", envName: "LT_PW", want: "from-env"},
		{name: "both", flagValue: "from-flag", envName: "LT_PW", wantErr: "both set"},
		{name: "variable not set", envName: "LT_NONE", wantErr: "LT_NONE is not set"},
		{name: "variable empty", envName: "LT_EMPTY", wantErr: "LT_EMPTY is empty"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := resolvePassword(tt.flagValue, tt.envName, lookup)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("err = %v, want one naming %q", err, tt.wantErr)
				}
				if strings.Contains(err.Error(), "from-") {
					t.Errorf("the error prints a password: %v", err)
				}
				return
			}
			if err != nil || got != tt.want {
				t.Fatalf("got %q, %v; want %q", got, err, tt.want)
			}
		})
	}
}

// A job gives the password by -password-env: it reaches LOGIN, and it is
// neither in the process's arguments nor in its output (#65).
func TestAPasswordFromTheEnvironmentReachesLoginAndNothingElse(t *testing.T) {
	const pw = "env-only-pw-7731"
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ln, err := new(net.ListenConfig).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	logins := make(chan string, 4)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go fakeIMAP(c, logins)
		}
	}()

	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^$", "--",
		"-protocol=imap", "-addr="+ln.Addr().String(), "-users=u1@d.test", "-password-env=LT_PW",
		"-mailboxes=INBOX", "-create-mailboxes=false", "-concurrency=1", "-duration=1s",
		"-ramp-up=0", "-interval=0", "-profile=noop=1")
	cmd.Env = append(os.Environ(), "LOADTEST_AS_MAIN=1", "LT_PW="+pw)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("run failed: %v\n%s", err, out)
	}
	select {
	case l := <-logins:
		if !strings.Contains(l, pw) {
			t.Errorf("LOGIN %q does not carry the password from the variable", l)
		}
	default:
		t.Fatal("the server saw no LOGIN")
	}
	if strings.Contains(strings.Join(cmd.Args, " "), pw) {
		t.Error("the password is on the command line")
	}
	if strings.Contains(string(out), pw) {
		t.Error("the output prints the password")
	}
}

// fakeIMAP answers every command OK, and hands each LOGIN line to logins.
func fakeIMAP(c net.Conn, logins chan<- string) {
	defer c.Close()
	br := bufio.NewReader(c)
	exists := 0
	c.Write([]byte("* OK ready\r\n")) //nolint:errcheck
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return
		}
		tag, rest, _ := strings.Cut(strings.TrimRight(line, "\r\n"), " ")
		verb, _, _ := strings.Cut(rest, " ")
		switch strings.ToUpper(verb) {
		case "LOGIN":
			select {
			case logins <- rest:
			default:
			}
		case "APPEND":
			if !appendLiteral(c, br, rest) {
				return
			}
			exists++
			c.Write([]byte("* " + strconv.Itoa(exists) + " EXISTS\r\n")) //nolint:errcheck
		case "SELECT":
			c.Write([]byte("* " + strconv.Itoa(exists) + " EXISTS\r\n")) //nolint:errcheck
		case "LOGOUT":
			c.Write([]byte("* BYE\r\n" + tag + " OK bye\r\n")) //nolint:errcheck
			return
		}
		c.Write([]byte(tag + " OK done\r\n")) //nolint:errcheck
	}
}

// appendLiteral takes the literal an APPEND line announces as {n} or {n+}.
func appendLiteral(c net.Conn, br *bufio.Reader, rest string) bool {
	open := strings.LastIndex(rest, "{")
	spec := strings.TrimSuffix(strings.TrimSuffix(rest[open+1:], "}"), "+")
	n, err := strconv.Atoi(spec)
	if open < 0 || err != nil {
		return false
	}
	if !strings.HasSuffix(rest, "+}") {
		c.Write([]byte("+ go ahead\r\n")) //nolint:errcheck
	}
	if _, err := io.CopyN(io.Discard, br, int64(n)); err != nil {
		return false
	}
	_, err = br.ReadString('\n')
	return err == nil
}
