package jmapdrv

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/yarilomail/yarilo-loadtest/internal/stats"
)

const capWebSocket = "urn:ietf:params:jmap:websocket"

// Push kinds, the names their rows carry in the summary.
const (
	PushEventSource = "eventsource"
	PushWebSocket   = "websocket"
)

// PushConfig is the push profile: clients that each hold one push connection
// for the whole run, next to the request mix.
type PushConfig struct {
	EventSource int
	WebSocket   int
	// Ping is the pace the client asks events at: the EventSource ping, and a
	// Core/echo on a WebSocket. A gap between two events over twice it is a
	// stall the server's side did not report.
	Ping time.Duration
	// Silence is how long a stream may have gone without an event when the
	// run ends before it counts as an error, on its own row: a stream that
	// stopped getting events and stays open to the deadline leaves no gap.
	Silence time.Duration
}

var (
	errStreamDropped = errors.New("jmap push: the server ended the stream")
	errLongGap       = errors.New("jmap push: no event for over two pings")
	errSilentAtEnd   = errors.New("jmap push: no event for over -push-silence when the run ended")
)

// RunPush holds the push connections until ctx ends. Each kind has its rows:
//
//	push <kind> open    opening the connection, with its errors
//	push <kind> stream  a connection's life; an error when the server ended it
//	push <kind> gap     time between two events; an error over two pings
//	push <kind> tail    at the end, time since the stream's last event; an
//	                    error over -push-silence
//
// A dropped connection is opened again at once, an EventSource with the last
// event id and a WebSocket with the last pushState, as a client does.
func (d *Driver) RunPush(ctx context.Context, cfg PushConfig, col *stats.Collector) error {
	if cfg.EventSource < 0 || cfg.WebSocket < 0 {
		return fmt.Errorf("jmap push: client counts must not be negative")
	}
	if cfg.EventSource+cfg.WebSocket > 0 && cfg.Ping <= 0 {
		return fmt.Errorf("jmap push: -push-ping must be positive")
	}
	if cfg.EventSource+cfg.WebSocket > 0 && cfg.Silence <= cfg.Ping {
		return fmt.Errorf("jmap push: -push-silence %v must be above -push-ping %v, or a live stream between two events counts as silent", cfg.Silence, cfg.Ping)
	}
	var wg sync.WaitGroup
	for range cfg.EventSource {
		c := d.NewClient()
		wg.Go(func() { holdPush(ctx, c, col, PushEventSource, cfg, c.eventSource) })
	}
	for range cfg.WebSocket {
		c := d.NewClient()
		wg.Go(func() { holdPush(ctx, c, col, PushWebSocket, cfg, c.webSocket) })
	}
	wg.Wait()
	return nil
}

// pushConn holds one connection open and reports through ev; it returns when
// the connection ends, nil when ctx ended it.
type pushConn func(ctx context.Context, ping time.Duration, opened func(error), ev func()) error

func holdPush(ctx context.Context, c *Client, col *stats.Collector, kind string, cfg PushConfig, conn pushConn) {
	ping := cfg.Ping
	for ctx.Err() == nil {
		if c.sess == nil {
			if err := c.discover(ctx, col); err != nil {
				if !sleepCtx(ctx, ping) {
					return
				}
				continue
			}
		}
		t0 := time.Now()
		var last time.Time
		opened := func(err error) {
			col.Observe("push "+kind+" open", time.Since(t0), err)
			last = time.Now()
		}
		ev := func() {
			gap := time.Since(last)
			var err error
			if gap > 2*ping {
				err = errLongGap
			}
			col.Observe("push "+kind+" gap", gap, err)
			last = time.Now()
		}
		start := time.Now()
		err := conn(ctx, ping, opened, ev)
		if ctx.Err() != nil {
			if !last.IsZero() {
				silence := time.Since(last)
				var serr error
				if silence > cfg.Silence {
					serr = errSilentAtEnd
				}
				col.Observe("push "+kind+" tail", silence, serr)
			}
			return
		}
		if !last.IsZero() {
			col.Observe("push "+kind+" stream", time.Since(start), errors.Join(errStreamDropped, err))
		} else if !sleepCtx(ctx, ping) {
			return
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (c *Client) basicAuth() string {
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(c.user+":"+c.pass))
}

func (c *Client) absolute(u string) string {
	if strings.HasPrefix(u, "http") || strings.HasPrefix(u, "ws") {
		return u
	}
	return c.base + u
}

// eventSource holds the session's event stream for every type (RFC 8620 §7.3).
func (c *Client) eventSource(ctx context.Context, ping time.Duration, opened func(error), ev func()) error {
	if c.sess.EventSourceURL == "" {
		err := fmt.Errorf("jmap push: session carries no eventSourceUrl")
		opened(err)
		return err
	}
	u := strings.NewReplacer("{types}", "*", "{closeafter}", "no",
		"{ping}", strconv.Itoa(int(ping/time.Second))).Replace(c.absolute(c.sess.EventSourceURL))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		opened(err)
		return err
	}
	req.Header.Set("Authorization", c.basicAuth())
	req.Header.Set("Accept", "text/event-stream")
	if c.lastEventID != "" {
		req.Header.Set("Last-Event-ID", c.lastEventID)
	}
	// The stream outlives the per-request timeout by design.
	resp, err := (&http.Client{Transport: c.http.Transport}).Do(req)
	if err != nil {
		opened(err)
		return err
	}
	defer resp.Body.Close() //nolint:errcheck
	if resp.StatusCode != http.StatusOK {
		err := fmt.Errorf("jmap push: %s: %s", u, resp.Status)
		opened(err)
		return err
	}
	opened(nil)
	sc := bufio.NewScanner(resp.Body)
	data := false
	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == "":
			if data {
				ev()
			}
			data = false
		case strings.HasPrefix(line, "id:"):
			c.lastEventID = strings.TrimSpace(strings.TrimPrefix(line, "id:"))
		case strings.HasPrefix(line, "data:"), strings.HasPrefix(line, "event:"):
			data = true
		}
	}
	return sc.Err()
}

// webSocket holds a JMAP WebSocket with push on (RFC 8887), and sends a
// Core/echo every ping so a silent socket shows as a gap.
func (c *Client) webSocket(ctx context.Context, ping time.Duration, opened func(error), ev func()) error {
	var capa struct {
		URL string `json:"url"`
	}
	if raw := c.sess.Capabilities[capWebSocket]; raw != nil {
		_ = json.Unmarshal(raw, &capa)
	}
	if capa.URL == "" {
		err := fmt.Errorf("jmap push: session offers no WebSocket")
		opened(err)
		return err
	}
	ws, _, err := websocket.Dial(ctx, c.absolute(capa.URL), &websocket.DialOptions{
		HTTPClient:   &http.Client{Transport: c.http.Transport},
		HTTPHeader:   http.Header{"Authorization": {c.basicAuth()}},
		Subprotocols: []string{"jmap"},
	})
	if err != nil {
		opened(err)
		return err
	}
	defer ws.CloseNow() //nolint:errcheck
	ws.SetReadLimit(-1)
	enable := map[string]any{"@type": "WebSocketPushEnable", "dataTypes": nil}
	if c.pushState != "" {
		enable["pushState"] = c.pushState
	}
	if err := writeJSON(ctx, ws, enable); err != nil {
		opened(err)
		return err
	}
	opened(nil)
	echo := make(chan error, 1)
	go func() {
		t := time.NewTicker(ping)
		defer t.Stop()
		for n := 0; ; n++ {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
			req := map[string]any{"@type": "Request", "id": "echo" + strconv.Itoa(n),
				"using": []string{capCore}, "methodCalls": []any{[]any{"Core/echo", map[string]any{}, "e"}}}
			if err := writeJSON(ctx, ws, req); err != nil {
				echo <- err
				return
			}
		}
	}()
	for {
		_, b, err := ws.Read(ctx)
		if err != nil {
			select {
			case werr := <-echo:
				return errors.Join(err, werr)
			default:
				return err
			}
		}
		var m struct {
			Type      string `json:"@type"`
			PushState string `json:"pushState"`
		}
		if json.Unmarshal(b, &m) == nil && m.Type == "StateChange" && m.PushState != "" {
			c.pushState = m.PushState
		}
		ev()
	}
}

func writeJSON(ctx context.Context, ws *websocket.Conn, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return ws.Write(ctx, websocket.MessageText, b)
}
