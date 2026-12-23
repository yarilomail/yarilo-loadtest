// Package jmapdrv is the JMAP driver: session discovery once per client, then
// the request chain a mail client actually issues — Mailbox/get, Email/query,
// Email/get — over a kept-alive HTTP connection.
//
// JMAP has no session state on the wire: credentials ride on every request, so
// there is nothing to hold open the way IMAP holds a selected mailbox. What
// there is to hold is the TCP connection and the session resource, and a
// generator that re-fetches /.well-known/jmap per operation measures discovery
// instead of mail.
package jmapdrv

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/yarilomail/yarilo-loadtest/internal/corpus"
	"github.com/yarilomail/yarilo-loadtest/internal/stats"
)

const (
	capCore = "urn:ietf:params:jmap:core"
	capMail = "urn:ietf:params:jmap:mail"
	// sessionPath is the well-known endpoint of RFC 8620 §2.2. Everything else
	// a client talks to is read out of what it returns, never assembled by the
	// client — a driver that hard-codes the API path is testing its own guess.
	sessionPath = "/.well-known/jmap"
)

// Config describes a JMAP run.
type Config struct {
	// BaseURL is the origin the session resource is fetched from, e.g.
	// "https://mail.example.com".
	BaseURL  string
	Users    []string
	Password string
	Insecure bool
	Timeout  time.Duration

	// Window bounds Email/query and the Email/get that follows it. Bounded for
	// the reason every other driver here bounds its fetch: an unbounded query
	// costs more as the mailbox grows, so the same operation is cheap early in
	// a run and expensive late, and no two measurements compare.
	Window int

	// FetchBodies asks Email/get for bodyValues rather than metadata alone.
	// It is the difference between reading a mailbox listing and reading mail,
	// and on the server it is the difference between an index lookup and going
	// to the message store.
	FetchBodies bool

	// Threads adds a Thread/get for the threads the query returned, which is
	// what a client rendering a conversation view does.
	Threads bool

	// Profile weights the operations; the zero value is DefaultProfile.
	Profile Profile

	// TargetMessages is the message count each account is kept near when the
	// profile writes: below it a client imports, above twice it destroys.
	// Without it a run that imports grows the mailbox for its whole length,
	// and every later read costs more than the same read did earlier.
	TargetMessages int

	// CreateMailboxes lets a client create the Load folder a move needs when
	// the account has none. Off, a profile that moves needs it made already.
	CreateMailboxes bool

	// Corpus is what an import generates; Source overrides it with replayed
	// mail.
	Corpus corpus.Spec
	Source corpus.Source
}

// loadFolder is the folder a move takes a message to and from INBOX.
const loadFolder = "Load"

// Driver runs JMAP request chains.
type Driver struct {
	cfg Config
	// seq advances once per iteration rather than once per client, so which
	// accounts a run touches is a property of the run.
	seq atomic.Uint64
	// ops numbers the operations of the run, so the profile picks the same
	// sequence whichever client asks.
	ops     atomic.Uint64
	weights []weighted
	gen     corpus.Source
}

func New(cfg Config) (*Driver, error) {
	if len(cfg.Users) == 0 {
		return nil, fmt.Errorf("jmap: no users configured")
	}
	if cfg.BaseURL == "" {
		return nil, fmt.Errorf("jmap: no base URL configured")
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 30 * time.Second
	}
	if cfg.Window <= 0 {
		return nil, fmt.Errorf("jmap: -window must be positive; an unbounded query grows with the mailbox")
	}
	if cfg.TargetMessages < 0 {
		return nil, fmt.Errorf("jmap: -msgs must not be negative")
	}
	if cfg.Profile == (Profile{}) {
		cfg.Profile = DefaultProfile()
	}
	cfg.BaseURL = strings.TrimSuffix(cfg.BaseURL, "/")
	src := cfg.Source
	if src == nil {
		src = corpus.New(cfg.Corpus)
	}
	return &Driver{cfg: cfg, weights: cfg.Profile.weights(), gen: src}, nil
}

// session is what a client learns once and then reuses.
type session struct {
	APIURL      string             `json:"apiUrl"`
	DownloadURL string             `json:"downloadUrl"`
	UploadURL   string             `json:"uploadUrl"`
	Accounts    map[string]account `json:"accounts"`
	Primary     map[string]string  `json:"primaryAccounts"`
	Username    string             `json:"username"`
	// EventSourceURL and Capabilities are what a push client opens (RFC 8620
	// §7.3, RFC 8887 §4).
	EventSourceURL string                     `json:"eventSourceUrl"`
	Capabilities   map[string]json.RawMessage `json:"capabilities"`
}

type account struct {
	Name string `json:"name"`
}

// accountID resolves the account to work in: the primary mail account, which is
// what the session says rather than what the client would like it to be.
func (s *session) accountID() (string, error) {
	if id := s.Primary[capMail]; id != "" {
		return id, nil
	}
	for id := range s.Accounts {
		return id, nil
	}
	return "", fmt.Errorf("jmap: session names no account for %s", capMail)
}

// Client is one JMAP client: an HTTP connection pool, credentials, and the
// session it discovered.
type Client struct {
	http    *http.Client
	base    string
	user    string
	pass    string
	sess    *session
	account string

	// What the client knows of the account, from its own reads: the folders
	// it moves between, the newest messages, the state it polls from, and
	// the count it keeps near the target.
	inbox, load string
	window      []message
	read        bool
	state       string
	total       int
	// lastEventID and pushState are where a push client resumes from.
	lastEventID, pushState string
	// imported is what this client imported since its last read: the read
	// reports the count, and the steady state must not import past the target
	// in between.
	imported int
}

// message is one entry of the client's window.
type message struct {
	id      string
	seen    bool
	inInbox bool
}

// Iterate runs one operation for one account, discovering the session on the
// first call and reusing it afterwards. The first operation of a client is a
// read: every other one works from what a read returned.
func (d *Driver) Iterate(ctx context.Context, c *Client, col *stats.Collector) error {
	if c.sess == nil {
		if err := c.discover(ctx, col); err != nil {
			return err
		}
		if d.cfg.Profile.writes() {
			if err := d.setupMailboxes(ctx, c, col); err != nil {
				return err
			}
		}
	}
	if !c.read {
		return d.readOp(ctx, c, col)
	}
	// The steady state comes before the profile, as in the IMAP driver: a run
	// that imports would otherwise grow the mailbox for its whole length.
	if d.cfg.Profile.writes() && d.cfg.TargetMessages > 0 {
		held := c.total + c.imported
		if held < d.cfg.TargetMessages {
			return d.importOp(ctx, c, col)
		}
		if held > d.cfg.TargetMessages*2 && len(c.window) > 0 {
			return d.destroyOp(ctx, c, col)
		}
	}
	n := d.ops.Add(1) - 1
	o := pick(d.weights, n)
	for i := 0; !c.legal(o) && i < len(d.weights); i++ {
		o = pick(d.weights, n+uint64(i)+1)
	}
	if !c.legal(o) {
		o = opRead
	}
	switch o {
	case opChanges:
		return d.changesOp(ctx, c, col)
	case opFlag:
		return d.flagOp(ctx, c, col, n)
	case opMove:
		return d.moveOp(ctx, c, col, n)
	case opImport:
		return d.importOp(ctx, c, col)
	case opDestroy:
		return d.destroyOp(ctx, c, col)
	default:
		return d.readOp(ctx, c, col)
	}
}

// legal reports whether the client knows enough to run o: a write needs a
// message of the window, a move the Load folder, a poll a state to poll from.
func (c *Client) legal(o op) bool {
	switch o {
	case opFlag, opDestroy:
		return len(c.window) > 0
	case opMove:
		return len(c.window) > 0 && c.inbox != "" && c.load != ""
	case opChanges:
		return c.state != ""
	case opImport:
		return c.inbox != ""
	}
	return true
}

// setupMailboxes finds INBOX and the Load folder, and creates the folder when
// the account has none and the run may create it. Several clients may share an
// account, so a folder another client created first is looked up again.
func (d *Driver) setupMailboxes(ctx context.Context, c *Client, col *stats.Collector) error {
	if err := c.findMailboxes(ctx, col); err != nil {
		return err
	}
	if c.load != "" || !d.cfg.CreateMailboxes {
		return nil
	}
	body, err := c.call(ctx, col, "Mailbox/set create", []any{
		[]any{"Mailbox/set", map[string]any{
			"accountId": c.account,
			"create":    map[string]any{"l0": map[string]any{"name": loadFolder}},
		}, "s0"},
	})
	if err != nil {
		return err
	}
	var set struct {
		Created map[string]struct {
			ID string `json:"id"`
		} `json:"created"`
	}
	if err := methodArgs(body, "s0", &set); err != nil {
		return err
	}
	if id := set.Created["l0"].ID; id != "" {
		c.load = id
		return nil
	}
	return c.findMailboxes(ctx, col)
}

// findMailboxes reads the account's folders for INBOX and the Load folder.
func (c *Client) findMailboxes(ctx context.Context, col *stats.Collector) error {
	body, err := c.call(ctx, col, "Mailbox/get setup", []any{
		[]any{"Mailbox/get", map[string]any{
			"accountId":  c.account,
			"ids":        nil,
			"properties": []string{"id", "name", "role", "parentId"},
		}, "m0"},
	})
	if err != nil {
		return err
	}
	var got struct {
		List []struct {
			ID       string  `json:"id"`
			Name     string  `json:"name"`
			Role     string  `json:"role"`
			ParentID *string `json:"parentId"`
		} `json:"list"`
	}
	if err := methodArgs(body, "m0", &got); err != nil {
		return err
	}
	for _, m := range got.List {
		switch {
		case m.Role == "inbox":
			c.inbox = m.ID
		case m.Name == loadFolder && m.ParentID == nil:
			c.load = m.ID
		}
	}
	if c.inbox == "" {
		return fmt.Errorf("jmap: the account has no mailbox with role inbox")
	}
	return nil
}

// readOp lists the mailboxes, then queries and fetches the newest messages in
// one request.
func (d *Driver) readOp(ctx context.Context, c *Client, col *stats.Collector) error {
	if _, err := c.call(ctx, col, "Mailbox/get", []any{
		[]any{"Mailbox/get", map[string]any{
			"accountId": c.account,
			"ids":       nil,
		}, "m0"},
	}); err != nil {
		return err
	}

	// Query and fetch as one request, joined by a back-reference (RFC 8620
	// §3.7): "#ids" tells the server to feed the query's result into the get
	// without the client seeing it. That round trip is the one JMAP is designed
	// to save, so a driver that issues them separately measures a client nobody
	// writes.
	props := []string{"id", "subject", "from", "receivedAt", "threadId"}
	writes := d.cfg.Profile.writes()
	if writes {
		// What the writes work from: the flag a toggle flips and the folder a
		// move leaves.
		props = append(props, "keywords", "mailboxIds")
	}
	get := map[string]any{
		"accountId": c.account,
		"#ids": map[string]any{
			"resultOf": "q0",
			"name":     "Email/query",
			"path":     "/ids",
		},
		"properties": props,
	}
	if d.cfg.FetchBodies {
		get["fetchTextBodyValues"] = true
		get["properties"] = append(props, "bodyValues", "textBody")
	}
	query := map[string]any{
		"accountId": c.account,
		"sort":      []any{map[string]any{"property": "receivedAt", "isAscending": false}},
		"limit":     d.cfg.Window,
	}
	if writes && d.cfg.TargetMessages > 0 {
		query["calculateTotal"] = true
	}
	calls := []any{
		[]any{"Email/query", query, "q0"},
		[]any{"Email/get", get, "g0"},
	}
	if d.cfg.Threads {
		calls = append(calls, []any{"Thread/get", map[string]any{
			"accountId": c.account,
			"#ids": map[string]any{
				"resultOf": "g0",
				"name":     "Email/get",
				"path":     "/list/*/threadId",
			},
		}, "t0"})
	}

	name := "Email/query+get"
	if d.cfg.Threads {
		name = "Email/query+get+Thread/get"
	}
	body, err := c.call(ctx, col, name, calls)
	if err != nil {
		return err
	}
	var q struct {
		Total int `json:"total"`
	}
	if err := methodArgs(body, "q0", &q); err != nil {
		return err
	}
	var g emailList
	if err := methodArgs(body, "g0", &g); err != nil {
		return err
	}
	if !c.read {
		// Once per client: what the account holds is what the steady state
		// works from, and a run whose imports outnumber everything else is
		// explained by this line or by nothing.
		slog.Info("jmap: first read", "user", c.user, "total", q.Total, "window", len(g.List), "state", g.State)
	}
	c.read = true
	c.total, c.imported = q.Total, 0
	c.state = g.State
	c.window = c.window[:0]
	for _, e := range g.List {
		c.window = append(c.window, message{id: e.ID, seen: e.Keywords["$seen"], inInbox: e.MailboxIDs[c.inbox]})
	}
	return nil
}

// emailList is the part of an Email/get answer the driver keeps.
type emailList struct {
	State string `json:"state"`
	List  []struct {
		ID         string          `json:"id"`
		Keywords   map[string]bool `json:"keywords"`
		MailboxIDs map[string]bool `json:"mailboxIds"`
	} `json:"list"`
}

// changesOp polls for what changed since the client's state and fetches it, as
// a client that keeps a mailbox open does.
func (d *Driver) changesOp(ctx context.Context, c *Client, col *stats.Collector) error {
	ref := func(path string) map[string]any {
		return map[string]any{"resultOf": "c0", "name": "Email/changes", "path": path}
	}
	props := []string{"id", "subject", "from", "receivedAt", "threadId", "keywords", "mailboxIds"}
	body, err := c.call(ctx, col, "Email/changes+get", []any{
		[]any{"Email/changes", map[string]any{
			"accountId":  c.account,
			"sinceState": c.state,
			"maxChanges": d.cfg.Window,
		}, "c0"},
		[]any{"Email/get", map[string]any{"accountId": c.account, "#ids": ref("/created"), "properties": props}, "g0"},
		[]any{"Email/get", map[string]any{"accountId": c.account, "#ids": ref("/updated"), "properties": props}, "g1"},
	})
	if err != nil {
		// A state the server can no longer answer from is read afresh, as a
		// client does after cannotCalculateChanges.
		c.state = ""
		return err
	}
	var ch struct {
		NewState string `json:"newState"`
	}
	if err := methodArgs(body, "c0", &ch); err != nil {
		return err
	}
	c.state = ch.NewState
	return nil
}

// flagOp toggles $seen on one message of the window.
func (d *Driver) flagOp(ctx context.Context, c *Client, col *stats.Collector, n uint64) error {
	i := int(n % uint64(len(c.window)))
	m := c.window[i]
	var seen any = true
	if m.seen {
		seen = nil
	}
	gone, err := c.update(ctx, col, "Email/set keywords", m.id, map[string]any{"keywords/$seen": seen})
	if err != nil {
		return err
	}
	if gone {
		c.drop(i)
		return nil
	}
	c.window[i].seen = !m.seen
	return nil
}

// moveOp moves one message of the window to the other of INBOX and Load.
func (d *Driver) moveOp(ctx context.Context, c *Client, col *stats.Collector, n uint64) error {
	i := int(n % uint64(len(c.window)))
	m := c.window[i]
	to := c.load
	if !m.inInbox {
		to = c.inbox
	}
	gone, err := c.update(ctx, col, "Email/set mailboxIds", m.id, map[string]any{"mailboxIds": map[string]bool{to: true}})
	if err != nil {
		return err
	}
	if gone {
		c.drop(i)
		return nil
	}
	c.window[i].inInbox = to == c.inbox
	return nil
}

// update sends one Email/set update. A message another client of the account
// destroyed meanwhile is not the server's failure: gone says so, and the
// message leaves the window. Any other refusal is an error.
func (c *Client) update(ctx context.Context, col *stats.Collector, name, id string, patch map[string]any) (gone bool, err error) {
	body, err := c.call(ctx, col, name, []any{
		[]any{"Email/set", map[string]any{
			"accountId": c.account,
			"update":    map[string]any{id: patch},
		}, "u0"},
	})
	if err != nil {
		return false, err
	}
	var set struct {
		NotUpdated map[string]setError `json:"notUpdated"`
	}
	if err := methodArgs(body, "u0", &set); err != nil {
		return false, err
	}
	if e, ok := set.NotUpdated[id]; ok {
		if e.Type == "notFound" {
			return true, nil
		}
		return false, fmt.Errorf("jmap: %s %s refused: %s %s", name, id, e.Type, e.Description)
	}
	return false, nil
}

// setError is a SetError of RFC 8620 §5.3.
type setError struct {
	Type        string `json:"type"`
	Description string `json:"description"`
}

// destroyOp removes the oldest message of the window.
func (d *Driver) destroyOp(ctx context.Context, c *Client, col *stats.Collector) error {
	i := len(c.window) - 1
	id := c.window[i].id
	body, err := c.call(ctx, col, "Email/set destroy", []any{
		[]any{"Email/set", map[string]any{
			"accountId": c.account,
			"destroy":   []string{id},
		}, "d0"},
	})
	if err != nil {
		return err
	}
	var set struct {
		NotDestroyed map[string]setError `json:"notDestroyed"`
	}
	if err := methodArgs(body, "d0", &set); err != nil {
		return err
	}
	if e, ok := set.NotDestroyed[id]; ok && e.Type != "notFound" {
		return fmt.Errorf("jmap: Email/set destroy %s refused: %s %s", id, e.Type, e.Description)
	}
	c.drop(i)
	if c.total > 0 {
		c.total--
	}
	return nil
}

// importOp uploads a generated message and imports it into INBOX: one
// operation, timed as one, since a client that adds a message pays for both.
func (d *Driver) importOp(ctx context.Context, c *Client, col *stats.Collector) error {
	const name = "upload+Email/import"
	t0 := time.Now()
	err := c.importMessage(ctx, d.gen.Generate("loadtest@yarilo.invalid", c.user))
	col.Observe(name, time.Since(t0), err)
	if err == nil {
		c.imported++
	}
	return err
}

func (c *Client) importMessage(ctx context.Context, raw []byte) error {
	if c.sess.UploadURL == "" {
		return fmt.Errorf("jmap: session carries no uploadUrl")
	}
	up := strings.ReplaceAll(c.sess.UploadURL, "{accountId}", c.account)
	if !strings.HasPrefix(up, "http") {
		up = c.base + up
	}
	body, err := c.doTyped(ctx, http.MethodPost, up, raw, "message/rfc822")
	if err != nil {
		return err
	}
	var blob struct {
		BlobID string `json:"blobId"`
	}
	if err := json.Unmarshal(body, &blob); err != nil || blob.BlobID == "" {
		return fmt.Errorf("jmap: upload answered no blobId: %s", snippet(body))
	}
	body, err = c.post(ctx, []any{
		[]any{"Email/import", map[string]any{
			"accountId": c.account,
			"emails": map[string]any{"i0": map[string]any{
				"blobId":     blob.BlobID,
				"mailboxIds": map[string]bool{c.inbox: true},
				"keywords":   map[string]bool{},
			}},
		}, "i0"},
	})
	if err != nil {
		return err
	}
	var imp struct {
		Created    map[string]json.RawMessage `json:"created"`
		NotCreated map[string]setError        `json:"notCreated"`
	}
	if err := methodArgs(body, "i0", &imp); err != nil {
		return err
	}
	if e, ok := imp.NotCreated["i0"]; ok {
		return fmt.Errorf("jmap: Email/import refused: %s %s", e.Type, e.Description)
	}
	if _, ok := imp.Created["i0"]; !ok {
		return fmt.Errorf("jmap: Email/import created nothing: %s", snippet(body))
	}
	return nil
}

// drop removes message i from the window.
func (c *Client) drop(i int) {
	c.window = append(c.window[:i], c.window[i+1:]...)
}

// NewClient builds a client for the next account in the set.
func (d *Driver) NewClient() *Client {
	user := d.cfg.Users[int(d.seq.Add(1)-1)%len(d.cfg.Users)]
	return &Client{
		http: &http.Client{
			Timeout: d.cfg.Timeout,
			Transport: &http.Transport{
				// Keep-alive is the whole of what a JMAP client holds open, so
				// a pool of one per client is the shape being measured. Without
				// it every request pays a handshake and the run measures TLS.
				MaxIdleConnsPerHost: 1,
				TLSClientConfig: &tls.Config{
					InsecureSkipVerify: d.cfg.Insecure, //nolint:gosec // opt-in, for sandbox certs
					MinVersion:         tls.VersionTLS12,
				},
			},
		},
		base: d.cfg.BaseURL,
		user: user,
		pass: d.cfg.Password,
	}
}

// discover fetches the session resource and resolves the account.
func (c *Client) discover(ctx context.Context, col *stats.Collector) error {
	t0 := time.Now()
	body, err := c.do(ctx, http.MethodGet, c.base+sessionPath, nil)
	col.Observe("session", time.Since(t0), err)
	if err != nil {
		return err
	}
	var s session
	if err := json.Unmarshal(body, &s); err != nil {
		return fmt.Errorf("jmap: session is not JSON: %w", err)
	}
	if s.APIURL == "" {
		return fmt.Errorf("jmap: session carries no apiUrl")
	}
	id, err := s.accountID()
	if err != nil {
		return err
	}
	c.sess, c.account = &s, id
	return nil
}

// call issues one JMAP request envelope and times it under name.
func (c *Client) call(ctx context.Context, col *stats.Collector, name string, calls []any) ([]byte, error) {
	env := map[string]any{
		"using":       []string{capCore, capMail},
		"methodCalls": calls,
	}
	payload, err := json.Marshal(env)
	if err != nil {
		return nil, fmt.Errorf("jmap: encode %s: %w", name, err)
	}
	t0 := time.Now()
	body, err := c.send(ctx, payload)
	col.Observe(name, time.Since(t0), err)
	return body, err
}

// post is call without the timing, for a request that is part of a larger
// operation timed by its caller.
func (c *Client) post(ctx context.Context, calls []any) ([]byte, error) {
	payload, err := json.Marshal(map[string]any{
		"using":       []string{capCore, capMail},
		"methodCalls": calls,
	})
	if err != nil {
		return nil, fmt.Errorf("jmap: encode: %w", err)
	}
	return c.send(ctx, payload)
}

func (c *Client) send(ctx context.Context, payload []byte) ([]byte, error) {
	body, err := c.do(ctx, http.MethodPost, c.apiURL(), payload)
	if err == nil {
		err = checkMethodErrors(body)
	}
	return body, err
}

func (c *Client) apiURL() string {
	if strings.HasPrefix(c.sess.APIURL, "http") {
		return c.sess.APIURL
	}
	return c.base + c.sess.APIURL
}

// do performs one HTTP request with Basic credentials and reads the whole body.
//
// The body is read to completion even when it is discarded: a client that
// abandons it cannot reuse the connection, so the next request would pay a new
// handshake and the run would measure a keep-alive that never happened.
func (c *Client) do(ctx context.Context, method, url string, payload []byte) ([]byte, error) {
	return c.doTyped(ctx, method, url, payload, "application/json")
}

func (c *Client) doTyped(ctx context.Context, method, url string, payload []byte, contentType string) ([]byte, error) {
	var rdr io.Reader
	if payload != nil {
		rdr = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, rdr)
	if err != nil {
		return nil, fmt.Errorf("jmap: build %s %s: %w", method, url, err)
	}
	req.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte(c.user+":"+c.pass)))
	req.Header.Set("Accept", "application/json")
	if payload != nil {
		req.Header.Set("Content-Type", contentType)
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("jmap: %s %s: %w", method, url, err)
	}
	defer resp.Body.Close() //nolint:errcheck
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("jmap: read %s %s: %w", method, url, err)
	}
	// 2xx, not 200 alone: an upload answers 201 Created (RFC 8620 §6.1).
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return body, fmt.Errorf("jmap: %s %s: %s: %s", method, url, resp.Status, snippet(body))
	}
	return body, nil
}

// methodResponse is one entry of the responses array.
type envelopeResponse struct {
	MethodResponses []json.RawMessage `json:"methodResponses"`
}

// checkMethodErrors turns a per-method "error" response into a failure.
//
// JMAP answers 200 for a request whose methods all failed (RFC 8620 §3.6.2), so
// a driver that stops at the status code reports a server that refused every
// call as a healthy one — the exact shape of "the tool says it is fine".
func checkMethodErrors(body []byte) error {
	var env envelopeResponse
	if err := json.Unmarshal(body, &env); err != nil {
		return fmt.Errorf("jmap: response is not a JMAP envelope: %w", err)
	}
	if len(env.MethodResponses) == 0 {
		return fmt.Errorf("jmap: response carries no methodResponses")
	}
	for _, raw := range env.MethodResponses {
		var triple []json.RawMessage
		if err := json.Unmarshal(raw, &triple); err != nil || len(triple) < 2 {
			return fmt.Errorf("jmap: malformed method response %s", snippet(raw))
		}
		var name string
		if err := json.Unmarshal(triple[0], &name); err != nil {
			return fmt.Errorf("jmap: method response has no name: %s", snippet(raw))
		}
		if name == "error" {
			return fmt.Errorf("jmap: method failed: %s", snippet(triple[1]))
		}
	}
	return nil
}

// methodArgs decodes the arguments of the response to call id into v.
func methodArgs(body []byte, id string, v any) error {
	var env envelopeResponse
	if err := json.Unmarshal(body, &env); err != nil {
		return fmt.Errorf("jmap: response is not a JMAP envelope: %w", err)
	}
	for _, raw := range env.MethodResponses {
		var triple []json.RawMessage
		if err := json.Unmarshal(raw, &triple); err != nil || len(triple) < 3 {
			continue
		}
		var got string
		if json.Unmarshal(triple[2], &got) == nil && got == id {
			if err := json.Unmarshal(triple[1], v); err != nil {
				return fmt.Errorf("jmap: response to %s: %w", id, err)
			}
			return nil
		}
	}
	return fmt.Errorf("jmap: no response to call %s: %s", id, snippet(body))
}

// snippet trims a body for an error message: enough to identify the failure,
// not enough to bury it.
func snippet(b []byte) string {
	const max = 200
	s := strings.TrimSpace(string(b))
	if len(s) > max {
		return s[:max] + "…"
	}
	return s
}
