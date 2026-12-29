package sievedrv

import (
	"bufio"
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
	}{
		{name: "script line starts with OK", wire: "{11}\r\nOK\r\nNO\r\nx\r\n\r\nOK\r\n", want: []string{"OK\r\nNO\r\nx\r\n", ""}},
		{name: "synchronising literal", wire: "{3+}\r\nabc\r\nOK\r\n", want: []string{"abc", ""}},
		{name: "list lines", wire: "\"a\" ACTIVE\r\n\"b\"\r\nOK\r\n", want: []string{"\"a\" ACTIVE", "\"b\""}},
		{name: "NO ends it with an error", wire: "NO \"x\"\r\n", wantErr: "refused: NO"},
		{name: "BYE ends it with an error", wire: "BYE \"gone\"\r\n", wantErr: "refused: BYE"},
		{name: "cut inside a literal", wire: "{10}\r\nabc", wantErr: "read literal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &client{br: bufio.NewReader(strings.NewReader(tc.wire))}
			got, err := c.reply()
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want %q", err, tc.wantErr)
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
