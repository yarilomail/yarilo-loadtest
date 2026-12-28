package imapdrv

import (
	"fmt"
	"strings"
	"testing"
)

// The count-check line says how many EXPUNGE lines were taken off the floor
// and what the low reply carried, so a run tells the tool from the server (#66).
func TestTheCountCheckNamesTheExpungesAndTheReply(t *testing.T) {
	fetchWindow := make([]string, 0, 41)
	for i := 1; i <= 40; i++ {
		fetchWindow = append(fetchWindow, fmt.Sprintf("%d FETCH (FLAGS (\\Seen))", i))
	}
	fetchWindow = append(fetchWindow, "50 EXISTS")

	tests := []struct {
		name    string
		replies [][]string
		want    []string
		notWant []string
	}{
		{
			name:    "expunges before the low count are counted",
			replies: [][]string{{"194 EXISTS"}, {"3 EXPUNGE", "2 EXPUNGE", "1 EXPUNGE", "107 EXISTS"}},
			want: []string{"reports 107 messages", "to the 191 it last saw", "after 3 EXPUNGE since the last count",
				"the reply carried: 3 EXPUNGE, 2 EXPUNGE, 1 EXPUNGE, 107 EXISTS"},
		},
		{
			name:    "a stated count starts the expunge count again",
			replies: [][]string{{"10 EXISTS"}, {"2 EXPUNGE", "1 EXPUNGE", "8 EXISTS"}, {"5 EXISTS"}},
			want:    []string{"to the 8 it last saw, after 0 EXPUNGE", "the reply carried: 5 EXISTS"},
		},
		{
			name:    "message data stays out of the line",
			replies: [][]string{{"10 EXISTS"}, {`4 FETCH (FLAGS (\Seen) BODY[] {12}`, "SEARCH 2 4 7", "OK [UIDNEXT 9] Predicted next UID", "3 EXISTS"}},
			want:    []string{"the reply carried: 4 FETCH, SEARCH, OK, 3 EXISTS"},
			notWant: []string{"Seen", "BODY", "SEARCH 2", "UIDNEXT"},
		},
		{
			name:    "a long reply is cut",
			replies: [][]string{{"60 EXISTS"}, fetchWindow},
			want:    []string{"32 FETCH, and 9 more"},
			notWant: []string{"33 FETCH", "50 EXISTS"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := view{mailbox: "INBOX"}
			for _, r := range tt.replies {
				v.applyUntagged(r)
			}
			if v.mismatch == nil {
				t.Fatal("a count under the floor was not reported")
			}
			got := v.mismatch.Error()
			for _, w := range tt.want {
				if !strings.Contains(got, w) {
					t.Errorf("line %q lacks %q", got, w)
				}
			}
			for _, w := range tt.notWant {
				if strings.Contains(got, w) {
					t.Errorf("line %q carries %q", got, w)
				}
			}
		})
	}
}

// Expunges another client caused, each announced, keep the count on the floor.
func TestAnnouncedExpungesKeepTheCountOnTheFloor(t *testing.T) {
	v := view{mailbox: "INBOX"}
	v.applyUntagged([]string{"200 EXISTS"})
	expunges := make([]string, 0, 94)
	for i := 0; i < 93; i++ {
		expunges = append(expunges, "1 EXPUNGE")
	}
	v.applyUntagged(append(expunges, "107 EXISTS"))
	if v.mismatch != nil {
		t.Fatalf("announced expunges were reported as a loss: %v", v.mismatch)
	}
}
