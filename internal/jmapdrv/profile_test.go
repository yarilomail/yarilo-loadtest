package jmapdrv_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/yarilomail/yarilo-loadtest/internal/jmapdrv"
	"github.com/yarilomail/yarilo-loadtest/internal/stats"
)

// mailFake is a JMAP account with state: folders, messages that carry a flag
// and a folder, a state string that moves with every change, and an upload
// endpoint. It answers the methods the operations send, resolving the
// back-references they use, and records every call.
type mailFake struct {
	mu       sync.Mutex
	load     bool // whether the Load folder exists
	emails   map[string]*fakeEmail
	order    []string // oldest first
	next     int
	state    int
	calls    []fakeCall
	uploads  int
	minCount int // the fewest messages the account held after the first call
	refuse   string
	polls    int
}

type fakeEmail struct {
	seen    bool
	mailbox string
}

type fakeCall struct {
	name string
	args map[string]any
}

const (
	fakeInbox = "mb-inbox"
	fakeLoad  = "mb-load"
)

func newMailFake(n int) *mailFake {
	f := &mailFake{emails: map[string]*fakeEmail{}, minCount: -1}
	for i := 0; i < n; i++ {
		f.add()
	}
	return f
}

func (f *mailFake) add() string {
	f.next++
	id := fmt.Sprintf("e%d", f.next)
	f.emails[id] = &fakeEmail{mailbox: fakeInbox}
	f.order = append(f.order, id)
	f.state++
	return id
}

func (f *mailFake) remove(id string) {
	delete(f.emails, id)
	for i, o := range f.order {
		if o == id {
			f.order = append(f.order[:i], f.order[i+1:]...)
			break
		}
	}
	f.state++
}

func (f *mailFake) start(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return srv.URL
}

func (f *mailFake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/.well-known/jmap":
		fmt.Fprint(w, `{"apiUrl":"/api/","uploadUrl":"/upload/{accountId}/",
			"accounts":{"acct-1":{"name":"u1"}},
			"primaryAccounts":{"urn:ietf:params:jmap:mail":"acct-1"},"username":"u1"}`)
	case r.Method == http.MethodPost && r.URL.Path == "/upload/acct-1/":
		_, _ = io.ReadAll(r.Body)
		f.mu.Lock()
		f.uploads++
		f.mu.Unlock()
		// 201, as RFC 8620 §6.1 has an upload answer.
		w.WriteHeader(http.StatusCreated)
		fmt.Fprint(w, `{"accountId":"acct-1","blobId":"blob-1","type":"message/rfc822","size":10}`)
	case r.Method == http.MethodPost && r.URL.Path == "/api/":
		var env struct {
			MethodCalls [][]json.RawMessage `json:"methodCalls"`
		}
		if err := json.NewDecoder(r.Body).Decode(&env); err != nil {
			http.Error(w, "bad envelope", http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		results := map[string]map[string]any{}
		var out []string
		for _, call := range env.MethodCalls {
			var name, id string
			var args map[string]any
			json.Unmarshal(call[0], &name) //nolint:errcheck
			json.Unmarshal(call[1], &args) //nolint:errcheck
			json.Unmarshal(call[2], &id)   //nolint:errcheck
			f.calls = append(f.calls, fakeCall{name, args})
			res := f.answer(name, args, results)
			results[id] = res
			b, _ := json.Marshal([]any{name, res, id})
			out = append(out, string(b))
		}
		if f.minCount < 0 || len(f.emails) < f.minCount {
			f.minCount = len(f.emails)
		}
		fmt.Fprintf(w, `{"methodResponses":[%s]}`, strings.Join(out, ","))
	default:
		http.NotFound(w, r)
	}
}

// ids resolves a call's ids, given directly or by a back-reference.
func ids(args map[string]any, results map[string]map[string]any) []string {
	ref, ok := args["#ids"].(map[string]any)
	if !ok {
		return nil
	}
	of, _ := ref["resultOf"].(string)
	path, _ := ref["path"].(string)
	got, _ := results[of][strings.TrimPrefix(path, "/")].([]string)
	return got
}

func (f *mailFake) answer(name string, args map[string]any, results map[string]map[string]any) map[string]any {
	st := fmt.Sprintf("s%d", f.state)
	switch name {
	case "Mailbox/get":
		list := []map[string]any{{"id": fakeInbox, "name": "INBOX", "role": "inbox", "parentId": nil}}
		if f.load {
			list = append(list, map[string]any{"id": fakeLoad, "name": "Load", "role": nil, "parentId": nil})
		}
		return map[string]any{"list": list, "state": "m"}
	case "Mailbox/set":
		f.load = true
		return map[string]any{"created": map[string]any{"l0": map[string]any{"id": fakeLoad}}}
	case "Email/query":
		var newest []string
		for i := len(f.order) - 1; i >= 0 && len(newest) < int(as[float64](args["limit"])); i-- {
			newest = append(newest, f.order[i])
		}
		return map[string]any{"ids": newest, "total": len(f.emails), "queryState": st}
	case "Email/get":
		var list []map[string]any
		for _, id := range ids(args, results) {
			e, ok := f.emails[id]
			if !ok {
				continue
			}
			kw := map[string]bool{}
			if e.seen {
				kw["$seen"] = true
			}
			list = append(list, map[string]any{"id": id, "keywords": kw, "mailboxIds": map[string]bool{e.mailbox: true}})
		}
		return map[string]any{"list": list, "state": st}
	case "Email/changes":
		f.polls++
		return map[string]any{"oldState": args["sinceState"], "newState": fmt.Sprintf("p%d", f.polls), "created": []string{}, "updated": []string{}, "destroyed": []string{}}
	case "Email/set":
		res := map[string]any{"oldState": st}
		if up, ok := args["update"].(map[string]any); ok {
			notUpdated := map[string]any{}
			for id, p := range up {
				e, ok := f.emails[id]
				switch {
				case f.refuse != "":
					notUpdated[id] = map[string]any{"type": f.refuse}
				case !ok:
					notUpdated[id] = map[string]any{"type": "notFound"}
				default:
					patch := as[map[string]any](p)
					if _, has := patch["keywords/$seen"]; has {
						e.seen = patch["keywords/$seen"] == true
					}
					if mb, has := patch["mailboxIds"].(map[string]any); has {
						for k := range mb {
							e.mailbox = k
						}
					}
					f.state++
				}
			}
			if len(notUpdated) > 0 {
				res["notUpdated"] = notUpdated
			}
		}
		if ds, ok := args["destroy"].([]any); ok {
			for _, v := range ds {
				f.remove(as[string](v))
			}
		}
		res["newState"] = fmt.Sprintf("s%d", f.state)
		return res
	case "Email/import":
		id := f.add()
		return map[string]any{"created": map[string]any{"i0": map[string]any{"id": id}}}
	}
	return map[string]any{}
}

func (f *mailFake) names() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, c := range f.calls {
		out = append(out, c.name)
	}
	return out
}

func (f *mailFake) callsOf(name string) []fakeCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []fakeCall
	for _, c := range f.calls {
		if c.name == name {
			out = append(out, c)
		}
	}
	return out
}

func profileDriver(t *testing.T, base, spec string, target int) *jmapdrv.Driver {
	t.Helper()
	p, err := jmapdrv.ParseProfile(spec)
	if err != nil {
		t.Fatalf("ParseProfile(%q): %v", spec, err)
	}
	return testDriver(t, base, jmapdrv.Config{Profile: p, TargetMessages: target, CreateMailboxes: true, Window: 5})
}

func iterate(t *testing.T, d *jmapdrv.Driver, c *jmapdrv.Client, col *stats.Collector, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if err := d.Iterate(context.Background(), c, col); err != nil {
			t.Fatalf("iteration %d: %v", i, err)
		}
	}
}

func TestAProfileIsReadByOperationName(t *testing.T) {
	p, err := jmapdrv.ParseProfile("read=40,changes=25,flag=15,move=10,import=5,destroy=5")
	if err != nil {
		t.Fatal(err)
	}
	want := jmapdrv.Profile{Read: 40, Changes: 25, Flag: 15, Move: 10, Import: 5, Destroy: 5}
	if p != want {
		t.Errorf("profile = %+v, want %+v", p, want)
	}
	if p, err := jmapdrv.ParseProfile(""); err != nil || p != jmapdrv.DefaultProfile() {
		t.Errorf("an empty profile is %+v, %v, want the read path alone", p, err)
	}
	for _, bad := range []string{"fetch=10", "read", "read=-1", "read=0,flag=0"} {
		if _, err := jmapdrv.ParseProfile(bad); err == nil {
			t.Errorf("ParseProfile(%q) accepted it", bad)
		}
	}
}

// Each operation sends the method it stands for, after the read every client
// starts with.
func TestEachOperationSendsItsMethod(t *testing.T) {
	for _, tc := range []struct {
		spec, method, key string
	}{
		{"flag=1", "Email/set", "update"},
		{"move=1", "Email/set", "update"},
		{"destroy=1", "Email/set", "destroy"},
		{"import=1", "Email/import", "emails"},
		{"changes=1", "Email/changes", "sinceState"},
	} {
		t.Run(tc.spec, func(t *testing.T) {
			f := newMailFake(10)
			d := profileDriver(t, f.start(t), tc.spec, 0)
			iterate(t, d, d.NewClient(), stats.New(), 3)
			calls := f.callsOf(tc.method)
			if len(calls) != 2 {
				t.Fatalf("%s sent %d %s calls in the two iterations after the read, want 2 (calls: %v)", tc.spec, len(calls), tc.method, f.names())
			}
			if _, ok := calls[0].args[tc.key]; !ok {
				t.Errorf("%s sent %s without %q: %v", tc.spec, tc.method, tc.key, calls[0].args)
			}
		})
	}
}

// A flag toggles $seen, and a move goes to the other of INBOX and Load.
func TestFlagAndMoveChangeWhatTheyName(t *testing.T) {
	f := newMailFake(1)
	d := profileDriver(t, f.start(t), "flag=1", 0)
	c := d.NewClient()
	iterate(t, d, c, stats.New(), 3)
	ups := f.callsOf("Email/set")
	first := as[map[string]any](as[map[string]any](ups[0].args["update"])["e1"])
	second := as[map[string]any](as[map[string]any](ups[1].args["update"])["e1"])
	if first["keywords/$seen"] != true || second["keywords/$seen"] != nil {
		t.Errorf("two flags sent %v then %v, want true then null", first, second)
	}

	f = newMailFake(1)
	d = profileDriver(t, f.start(t), "move=1", 0)
	iterate(t, d, d.NewClient(), stats.New(), 3)
	ups = f.callsOf("Email/set")
	to := func(i int) string {
		for k := range as[map[string]any](as[map[string]any](as[map[string]any](ups[i].args["update"])["e1"])["mailboxIds"]) {
			return k
		}
		return ""
	}
	if to(0) != fakeLoad || to(1) != fakeInbox {
		t.Errorf("two moves went to %s then %s, want %s then %s", to(0), to(1), fakeLoad, fakeInbox)
	}
	if len(f.callsOf("Mailbox/set")) != 1 {
		t.Errorf("the Load folder was created %d times, want once", len(f.callsOf("Mailbox/set")))
	}
}

// A poll asks from the state the server last gave, never from one the client
// made up.
func TestChangesPollFromTheStateTheServerGave(t *testing.T) {
	f := newMailFake(3)
	d := profileDriver(t, f.start(t), "changes=1", 0)
	iterate(t, d, d.NewClient(), stats.New(), 3)
	polls := f.callsOf("Email/changes")
	if polls[0].args["sinceState"] != "s3" {
		t.Errorf("the first poll asked since %v, want s3 from the read", polls[0].args["sinceState"])
	}
	if polls[1].args["sinceState"] != "p1" {
		t.Errorf("the second poll asked since %v, want the newState the first answered", polls[1].args["sinceState"])
	}
}

// destroy does not take the account below the target: past it the steady
// state imports instead.
func TestDestroyKeepsTheAccountNearItsTarget(t *testing.T) {
	const target = 5
	f := newMailFake(target + 3)
	d := profileDriver(t, f.start(t), "destroy=1", target)
	iterate(t, d, d.NewClient(), stats.New(), 40)
	if f.minCount < target-1 {
		t.Errorf("the account held %d messages at its lowest, want at least %d", f.minCount, target-1)
	}
	if len(f.callsOf("Email/import")) == 0 {
		t.Error("a run that only destroys never imported back to the target")
	}
	if f.uploads != len(f.callsOf("Email/import")) {
		t.Errorf("%d uploads for %d imports, want one each", f.uploads, len(f.callsOf("Email/import")))
	}
}

// Every operation has its own row in the summary.
func TestEveryOperationHasItsOwnSummaryRow(t *testing.T) {
	f := newMailFake(10)
	d := profileDriver(t, f.start(t), "read=40,changes=25,flag=15,move=10,import=5,destroy=5", 10)
	col := stats.New()
	iterate(t, d, d.NewClient(), col, 200)
	var rows []string
	for name := range col.Summary().Commands {
		rows = append(rows, name)
	}
	sort.Strings(rows)
	for _, want := range []string{"Email/query+get", "Email/changes+get", "Email/set keywords",
		"Email/set mailboxIds", "upload+Email/import", "Email/set destroy"} {
		if !contains(rows, want) {
			t.Errorf("no summary row %q; rows: %v", want, rows)
		}
	}
}

// A message another client destroyed is not the server's failure; any other
// refusal is.
func TestARefusedUpdateIsAnErrorAndAGoneMessageIsNot(t *testing.T) {
	f := newMailFake(1)
	d := profileDriver(t, f.start(t), "flag=1", 0)
	c := d.NewClient()
	iterate(t, d, c, stats.New(), 1)
	f.mu.Lock()
	f.remove("e1")
	f.add()
	f.mu.Unlock()
	if err := d.Iterate(context.Background(), c, stats.New()); err != nil {
		t.Errorf("a flag on a message another client destroyed failed: %v", err)
	}

	f = newMailFake(1)
	f.refuse = "forbidden"
	d = profileDriver(t, f.start(t), "flag=1", 0)
	c = d.NewClient()
	iterate(t, d, c, stats.New(), 1)
	if err := d.Iterate(context.Background(), c, stats.New()); err == nil {
		t.Error("a flag the server refused as forbidden counted as done")
	}
}

func contains(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}

// as is a checked type assertion: the zero value when v is not a T.
func as[T any](v any) T {
	t, _ := v.(T)
	return t
}
