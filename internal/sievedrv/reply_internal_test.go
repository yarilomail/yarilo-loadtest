package sievedrv

import (
	"bufio"
	"errors"
	"strings"
	"testing"
)

// A literal is read by its count, so a script line that starts with OK or NO
// does not end the reply.
func TestReplyReadsALiteralByItsCount(t *testing.T) {
	for _, tc := range []struct {
		name    string
		wire    string
		want    []string
		wantErr string
		is      error
		code    string
	}{
		{name: "script line starts with OK", wire: "{11}\r\nOK\r\nNO\r\nx\r\n\r\nOK\r\n", want: []string{"OK\r\nNO\r\nx\r\n", ""}},
		{name: "synchronising literal", wire: "{3+}\r\nabc\r\nOK\r\n", want: []string{"abc", ""}},
		{name: "list lines", wire: "\"a\" ACTIVE\r\n\"b\"\r\nOK\r\n", want: []string{"\"a\" ACTIVE", "\"b\""}},
		{name: "NO is a refusal", wire: "NO \"x\"\r\n", wantErr: "refused: NO", is: errNo},
		{name: "NO (TRYLATER) carries its code", wire: "NO (TRYLATER) \"later\"\r\n", wantErr: "refused: NO (TRYLATER)", is: errNo, code: "TRYLATER"},
		{name: "a code with a subcode", wire: "NO (QUOTA/MAXSCRIPTS) \"full\"\r\n", wantErr: "refused", is: errNo, code: "QUOTA"},
		{name: "BYE loses the session", wire: "BYE \"gone\"\r\n", wantErr: "session lost: BYE \"gone\"", is: errLost},
		{name: "end of stream loses the session", wire: "\"a\"\r\n", wantErr: "session lost: read: EOF", is: errLost},
		{name: "cut inside a literal", wire: "{10}\r\nabc", wantErr: "read literal", is: errLost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &client{br: bufio.NewReader(strings.NewReader(tc.wire))}
			got, err := c.reply()
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) || !errors.Is(err, tc.is) {
					t.Fatalf("err = %v, want %q of kind %v", err, tc.wantErr, tc.is)
				}
				var r *refusal
				if errors.As(err, &r) != (tc.is == errNo) || (r != nil && r.code != tc.code) {
					t.Fatalf("refusal %+v, want code %q", r, tc.code)
				}
				return
			}
			if err != nil || strings.Join(got, "|") != strings.Join(tc.want, "|") {
				t.Fatalf("got %q, %v; want %q", got, err, tc.want)
			}
		})
	}
}

// An error names the command, never the credentials or a script body.
func TestShownHidesSecretsAndScripts(t *testing.T) {
	for _, tc := range []struct{ cmd, want string }{
		{`AUTHENTICATE "PLAIN" "AHVzZXIAcHc="`, "AUTHENTICATE"},
		{"PUTSCRIPT \"s\" {4+}\r\nkeep", "PUTSCRIPT"},
		{`GETSCRIPT "s"`, `GETSCRIPT "s"`},
	} {
		if got := shown(tc.cmd); got != tc.want {
			t.Errorf("shown(%q) = %q, want %q", tc.cmd, got, tc.want)
		}
	}
}
