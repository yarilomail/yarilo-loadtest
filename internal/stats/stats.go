// Package stats collects per-command latencies and renders them two ways: a
// table for a human watching a run, and JSON for a job that has to decide
// whether the run passed.
package stats

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"
)

// Collector accumulates samples per command name.
type Collector struct {
	mu   sync.Mutex
	cmds map[string]*command
	// start is when the run began, so throughput is derived rather than
	// guessed from the duration that was requested.
	start time.Time
	// run is the context bounding the run. Once it is done, an in-flight
	// operation failing means the tool cut it off, not that the server refused
	// it — a clean run must report zero errors however many clients were in
	// flight when the clock ran out.
	run context.Context
	// late counts late starts per row and per LateBucket of the run, by the
	// planned start.
	late map[string][]int
}

// LateBucket is the width of one count in Summary.Late.
const LateBucket = 10 * time.Second

type command struct {
	// cancelled counts operations cut off when the run ended. They are not
	// failures: the tool stopped, not the server.
	cancelled int
	// firstErr is the first failure this command saw, kept verbatim.
	//
	// One example, not all of them: a load run's failures are almost always one
	// cause repeated, and the count beside it says whether that assumption
	// holds. Keeping every error would grow with the failure rate, which is
	// exactly when memory is least worth spending.
	firstErr string

	// samples holds every latency. A load run is bounded by duration or
	// iterations, so this stays proportional to the work actually done —
	// exact percentiles are worth more here than a fixed-bucket histogram
	// whose buckets would have to be guessed before the first run.
	samples []time.Duration
	errors  int
}

func New() *Collector {
	return &Collector{cmds: make(map[string]*command), start: time.Now(), late: make(map[string][]int)}
}

// Late records a start that came late against a fixed schedule: the row gets
// the delay, the summary counts it in the bucket of its planned time, and a log
// line gives both, so a run can be read on the clock of another one.
func (c *Collector) Late(row string, planned time.Time, delay time.Duration) {
	c.Observe(row, delay, nil)
	c.mu.Lock()
	i := max(int(planned.Sub(c.start)/LateBucket), 0)
	b := c.late[row]
	for len(b) <= i {
		b = append(b, 0)
	}
	b[i]++
	c.late[row] = b
	c.mu.Unlock()
	slog.Info("loadtest: late start", "row", row,
		"planned", planned.UTC().Format(time.RFC3339Nano), "delay_ms", ms(delay))
}

// BindRun gives the collector the context that bounds the run, so a failure can
// be attributed to the run ending rather than to the server.
//
// The cut is made by the context and not by inspecting the error, because the
// same error means different things on either side of it: a deadline that
// expires while the run is live is the server being slow, and one that expires
// because the run ended is the tool closing the connection.
//
// Binding the context rather than being told "stopping" is what makes this
// race-free: a worker cancelled by this context necessarily sees it already
// done when it reports the failure, so there is no window in which the
// cancellation is counted as a fault.
func (c *Collector) BindRun(ctx context.Context) {
	c.mu.Lock()
	c.run = ctx
	c.mu.Unlock()
}

// cancelling reports whether the run has ended. Callers hold c.mu.
func (c *Collector) cancelling() bool {
	return c.run != nil && c.run.Err() != nil
}

// Observe records one command. err non-nil counts as a failure and its latency
// is still recorded: a slow failure is a different symptom from a fast one.
func (c *Collector) Observe(name string, d time.Duration, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	cmd, ok := c.cmds[name]
	if !ok {
		cmd = &command{}
		c.cmds[name] = cmd
	}
	cmd.samples = append(cmd.samples, d)
	switch {
	case err == nil:
	case c.cancelling():
		cmd.cancelled++
	default:
		cmd.errors++
		if cmd.firstErr == "" {
			cmd.firstErr = err.Error()
		}
	}
}

// Summary is the machine-readable form. A job gates on Errors.
type Summary struct {
	// StartedAt is when the run began; Late buckets count from it.
	StartedAt       time.Time          `json:"startedAt"`
	DurationSeconds float64            `json:"durationSeconds"`
	Commands        map[string]CmdStat `json:"commands"`
	Errors          int                `json:"errors"`
	// Cancelled counts operations the run cut off at its own deadline. A clean
	// run has some of these — roughly one per client — and zero errors.
	Cancelled int `json:"cancelled"`
	// LateBucketSeconds is the width of one count in Late.
	LateBucketSeconds int `json:"lateBucketSeconds"`
	// Late gives, for each row of late starts, the count per bucket of the
	// run by the planned start: element i covers StartedAt+i*width onwards.
	Late map[string][]int `json:"late,omitempty"`
}

// CmdStat is one command's outcome. Percentiles rather than a mean alone: a
// mean hides the tail, and the tail is what an operator notices.
type CmdStat struct {
	Count     int `json:"count"`
	Errors    int `json:"errors"`
	Cancelled int `json:"cancelled"`
	// FirstError is one verbatim failure, so a run explains itself instead of
	// requiring a second one to find out what went wrong.
	FirstError string  `json:"firstError,omitempty"`
	PerSecond  float64 `json:"perSecond"`
	MinMs      float64 `json:"minMs"`
	MedianMs   float64 `json:"medianMs"`
	P95Ms      float64 `json:"p95Ms"`
	P99Ms      float64 `json:"p99Ms"`
	MaxMs      float64 `json:"maxMs"`
}

func (c *Collector) Summary() Summary {
	c.mu.Lock()
	defer c.mu.Unlock()
	elapsed := time.Since(c.start).Seconds()
	if elapsed <= 0 {
		elapsed = 1
	}
	out := Summary{
		StartedAt:         c.start.UTC(),
		DurationSeconds:   elapsed,
		Commands:          make(map[string]CmdStat, len(c.cmds)),
		LateBucketSeconds: int(LateBucket / time.Second),
	}
	for row, b := range c.late {
		if out.Late == nil {
			out.Late = make(map[string][]int, len(c.late))
		}
		out.Late[row] = append([]int(nil), b...)
	}
	for name, cmd := range c.cmds {
		sorted := append([]time.Duration(nil), cmd.samples...)
		sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
		out.Commands[name] = CmdStat{
			Count:      len(sorted),
			Errors:     cmd.errors,
			Cancelled:  cmd.cancelled,
			FirstError: cmd.firstErr,
			PerSecond:  float64(len(sorted)) / elapsed,
			MinMs:      ms(percentile(sorted, 0)),
			MedianMs:   ms(percentile(sorted, 0.50)),
			P95Ms:      ms(percentile(sorted, 0.95)),
			P99Ms:      ms(percentile(sorted, 0.99)),
			MaxMs:      ms(percentile(sorted, 1)),
		}
		out.Errors += cmd.errors
		out.Cancelled += cmd.cancelled
	}
	return out
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(p * float64(len(sorted)-1))
	return sorted[idx]
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// WriteTable renders the human form, ordered by name so two runs can be
// diffed.
func (s Summary) WriteTable(w io.Writer) {
	names := make([]string, 0, len(s.Commands))
	for name := range s.Commands {
		names = append(names, name)
	}
	sort.Strings(names)

	fmt.Fprintf(w, "%-16s %8s %8s %9s %9s %9s %9s %9s %9s %9s\n",
		"command", "count", "errors", "cancel", "ops/s", "min ms", "med ms", "p95 ms", "p99 ms", "max ms")
	fmt.Fprintln(w, strings.Repeat("-", 110))
	for _, name := range names {
		c := s.Commands[name]
		fmt.Fprintf(w, "%-16s %8d %8d %9d %9.1f %9.2f %9.2f %9.2f %9.2f %9.2f\n",
			name, c.Count, c.Errors, c.Cancelled, c.PerSecond, c.MinMs, c.MedianMs, c.P95Ms, c.P99Ms, c.MaxMs)
		// The count says how much went wrong; this says what. Printed under the
		// row it belongs to, because a failure explained somewhere else in the
		// output is a failure the reader has to correlate.
		if c.FirstError != "" {
			fmt.Fprintf(w, "  first error: %s\n", c.FirstError)
		}
	}
	fmt.Fprintf(w, "\nran for %.1fs, %d errors, %d cancelled at the deadline\n",
		s.DurationSeconds, s.Errors, s.Cancelled)
}

func (s Summary) WriteJSON(w io.Writer) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(s)
}
