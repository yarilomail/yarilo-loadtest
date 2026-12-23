package jmapdrv_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/yarilomail/yarilo-loadtest/internal/jmapdrv"
	"github.com/yarilomail/yarilo-loadtest/internal/stats"
)

// pushServer serves a session with both push endpoints. The first connection
// of each kind sends two events and ends; later ones send one and wait.
type pushServer struct {
	mu           sync.Mutex
	esOpens      int
	lastEventIDs []string
	wsOpens      int
	pushStates   []string
	echoes       int
}

func (p *pushServer) start(t *testing.T) string {
	t.Helper()
	mux := http.NewServeMux()
	var base string
	mux.HandleFunc("/.well-known/jmap", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"apiUrl": "/api", "eventSourceUrl": "/es?types={types}&closeafter={closeafter}&ping={ping}",
			"accounts":        map[string]any{"A1": map[string]any{"name": "u1"}},
			"primaryAccounts": map[string]string{"urn:ietf:params:jmap:mail": "A1"},
			"capabilities":    map[string]any{"urn:ietf:params:jmap:websocket": map[string]any{"url": "/ws"}},
		})
	})
	mux.HandleFunc("/es", func(w http.ResponseWriter, r *http.Request) {
		p.mu.Lock()
		p.esOpens++
		n := p.esOpens
		p.lastEventIDs = append(p.lastEventIDs, r.Header.Get("Last-Event-ID"))
		p.mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		if n == 1 {
			_, _ = fmt.Fprint(w, "event: state\nid: 1\ndata: {}\n\nevent: state\nid: 2\ndata: {}\n\n")
			flush(w)
			return
		}
		_, _ = fmt.Fprint(w, "event: state\nid: 3\ndata: {}\n\n")
		flush(w)
		<-r.Context().Done()
	})
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"jmap"}})
		if err != nil {
			return
		}
		defer c.CloseNow() //nolint:errcheck
		_, b, err := c.Read(r.Context())
		if err != nil {
			return
		}
		var enable struct {
			Type      string `json:"@type"`
			PushState string `json:"pushState"`
		}
		_ = json.Unmarshal(b, &enable)
		p.mu.Lock()
		p.wsOpens++
		n := p.wsOpens
		p.pushStates = append(p.pushStates, enable.PushState)
		p.mu.Unlock()
		_ = c.Write(r.Context(), websocket.MessageText, []byte(`{"@type":"StateChange","changed":{},"pushState":"p`+fmt.Sprint(n)+`"}`))
		if n == 1 {
			c.Close(websocket.StatusCode(1012), "restart") //nolint:errcheck
			return
		}
		for {
			_, b, err := c.Read(r.Context())
			if err != nil {
				return
			}
			var m struct {
				ID string `json:"id"`
			}
			_ = json.Unmarshal(b, &m)
			p.mu.Lock()
			p.echoes++
			p.mu.Unlock()
			_ = c.Write(r.Context(), websocket.MessageText, []byte(`{"@type":"Response","requestId":"`+m.ID+`","methodResponses":[]}`))
		}
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	base = srv.URL
	return base
}

func runPush(t *testing.T, base string, cfg jmapdrv.PushConfig, d time.Duration) stats.Summary {
	t.Helper()
	drv := testDriver(t, base, jmapdrv.Config{})
	col := stats.New()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	if err := drv.RunPush(ctx, cfg, col); err != nil {
		t.Fatal(err)
	}
	return col.Summary()
}

// A stream the server ends is counted as dropped and opened again at once,
// from the last event id it saw.
func TestEventSourceReopensFromTheLastEventID(t *testing.T) {
	p := &pushServer{}
	sum := runPush(t, p.start(t), jmapdrv.PushConfig{EventSource: 1, Ping: time.Second}, 1500*time.Millisecond)
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.esOpens < 2 || p.lastEventIDs[0] != "" || p.lastEventIDs[1] != "2" {
		t.Fatalf("opens %d with Last-Event-ID %q, want a reopen from 2", p.esOpens, p.lastEventIDs)
	}
	if s := sum.Commands["push eventsource stream"]; s.Count != 1 || s.Errors != 1 {
		t.Errorf("stream row %+v, want one dropped stream", s)
	}
	if s := sum.Commands["push eventsource open"]; s.Count < 2 || s.Errors != 0 {
		t.Errorf("open row %+v, want two clean opens", s)
	}
	if s := sum.Commands["push eventsource gap"]; s.Count < 3 {
		t.Errorf("gap row %+v, want a row per event", s)
	}
}

// A WebSocket the server closes is opened again with WebSocketPushEnable
// carrying the last pushState, and the client echoes at the ping.
func TestWebSocketReopensFromTheLastPushState(t *testing.T) {
	p := &pushServer{}
	sum := runPush(t, p.start(t), jmapdrv.PushConfig{WebSocket: 1, Ping: 200 * time.Millisecond}, 1500*time.Millisecond)
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.wsOpens < 2 || p.pushStates[0] != "" || p.pushStates[1] != "p1" {
		t.Fatalf("opens %d with pushState %q, want a reopen from p1", p.wsOpens, p.pushStates)
	}
	if p.echoes == 0 {
		t.Error("no Core/echo reached the server")
	}
	if s := sum.Commands["push websocket stream"]; s.Count != 1 || s.Errors != 1 {
		t.Errorf("stream row %+v, want one dropped socket", s)
	}
}

// An open stream that stays silent past two pings shows as a gap error, the
// sign of a stall the server did not report.
func TestASilentStreamCountsALongGap(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/jmap", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, `{"apiUrl":"/api","eventSourceUrl":"/es","accounts":{"A1":{}},"primaryAccounts":{"urn:ietf:params:jmap:mail":"A1"}}`)
	})
	mux.HandleFunc("/es", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flush(w)
		select {
		case <-time.After(2500 * time.Millisecond):
		case <-r.Context().Done():
			return
		}
		_, _ = fmt.Fprint(w, "data: {}\n\n")
		flush(w)
		<-r.Context().Done()
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	sum := runPush(t, srv.URL, jmapdrv.PushConfig{EventSource: 1, Ping: time.Second}, 3*time.Second)
	if s := sum.Commands["push eventsource gap"]; s.Count != 1 || s.Errors != 1 {
		t.Errorf("gap row %+v, want one gap over two pings", s)
	}
}

func TestPushNeedsAPositivePing(t *testing.T) {
	drv := testDriver(t, "http://127.0.0.1:1", jmapdrv.Config{})
	if err := drv.RunPush(context.Background(), jmapdrv.PushConfig{EventSource: 1}, stats.New()); err == nil {
		t.Error("a push profile without a ping ran")
	}
	if err := drv.RunPush(context.Background(), jmapdrv.PushConfig{WebSocket: -1, Ping: time.Second}, stats.New()); err == nil {
		t.Error("a negative client count ran")
	}
}

func flush(w http.ResponseWriter) {
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
}
