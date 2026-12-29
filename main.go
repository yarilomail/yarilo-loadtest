// yarilo-loadtest generates protocol load against a yarilo deployment and
// reports per-command latencies.
//
// It is a client, not part of the server: it ships as its own image so a run
// can be pointed at any deployment without the server carrying a load
// generator inside it.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/yarilomail/yarilo-loadtest/internal/corpus"
	"github.com/yarilomail/yarilo-loadtest/internal/driver"
	"github.com/yarilomail/yarilo-loadtest/internal/imapdrv"
	"github.com/yarilomail/yarilo-loadtest/internal/jmapdrv"
	"github.com/yarilomail/yarilo-loadtest/internal/lmtp"
	"github.com/yarilomail/yarilo-loadtest/internal/pop3drv"
	"github.com/yarilomail/yarilo-loadtest/internal/sievedrv"
	"github.com/yarilomail/yarilo-loadtest/internal/stats"

	"github.com/yarilomail/yarilo-loadtest/internal/stallwatch"
)

var (
	flagProtocol = flag.String("protocol", "", "protocol driver: lmtp | imap | pop3 | jmap | managesieve")
	flagAddr     = flag.String("addr", "", "host:port of the target listener")

	flagConcurrency = flag.Int("concurrency", 10, "concurrent clients")
	flagDuration    = flag.Duration("duration", 0, "run for this long (set this or -iterations)")
	flagIterations  = flag.Int("iterations", 0, "stop after this many operations (set this or -duration)")
	flagRampUp      = flag.Duration("ramp-up", 2*time.Second, "spread client starts over this window")
	flagStopOnError = flag.Bool("stop-on-error", false, "end the run at the first protocol error")
	flagMaxErrRow   = flag.Int("max-errors-in-row", 0, "stop a client after this many failed operations in a row, and exit non-zero; 0 never stops one")
	flagTimeout     = flag.Duration("timeout", 30*time.Second, "per-command timeout")

	flagRecipients = flag.String("recipients", "", "comma-separated LMTP recipients, or user<N>@domain:count to expand count addresses from N")
	flagSender     = flag.String("sender", "loadtest@yarilo.invalid", "envelope sender")
	flagRcptPerMsg = flag.Int("recipients-per-message", 1, "RCPT TO lines per delivery")

	flagMinSize    = flag.Int("min-size", 2048, "smallest generated message, bytes")
	flagMaxSize    = flag.Int("max-size", 8192, "largest generated message, bytes")
	flagAttachRate = flag.Float64("attachment-ratio", 0, "fraction of messages carrying a base64 attachment, 0..1")
	flagSeed       = flag.Int64("seed", 0, "corpus seed; the same seed generates the same mail")

	flagUsers      = flag.String("users", "", "comma-separated IMAP users, or user<N>@domain:count to expand count addresses from N")
	flagPassword   = flag.String("password", "", "password for every user; a job gives it by -password-env, so it stays off the command line")
	flagPassEnv    = flag.String("password-env", "", "name of the environment variable that holds the password for every user, instead of -password")
	flagTLS        = flag.Bool("tls", false, "connect with implicit TLS (IMAPS)")
	flagInsecure   = flag.Bool("insecure", false, "skip TLS certificate verification")
	flagMailboxes  = flag.String("mailboxes", "", "comma-separated mailbox names per user")
	flagMailboxesN = flag.Int("mailboxes-per-user", 0, "generate Load1..LoadN mailboxes per user instead of a list")
	flagCreate     = flag.Bool("create-mailboxes", true, "create the mailbox set before the run")
	flagMsgs       = flag.Int("msgs", 100, "message count each client keeps its mailbox near")
	flagProfileStr = flag.String("profile", "",
		"IMAP command, JMAP operation or ManageSieve command weights, e.g. 'append=30,fetch=30,store=15', 'read=40,changes=25,flag=15' or 'put=20,get=30'; empty uses the driver's default")

	flagIdle        = flag.Int("idle", 0, "IMAP: clients that each hold a session in IDLE for the run")
	flagIdleRefresh = flag.Duration("idle-refresh", time.Minute, "IMAP: how often an IDLE client ends its IDLE with DONE and starts another")
	flagIdleReopen  = flag.Duration("idle-reopen", time.Second, "IMAP: the pause before an IDLE client tries a failed open again")
	flagIdleDeliver = flag.String("idle-deliver-addr", "", "IMAP: LMTP address to deliver to the IDLE folder from, timing each delivery to its EXISTS (row IDLE seen); needs one user, -mailboxes=INBOX and -concurrency=0")
	flagIdleRate    = flag.Float64("idle-deliver-rate", 1, "IMAP: deliveries a second to the IDLE folder, with -idle-deliver-addr")
	flagRate        = flag.Float64("rate", 0, "LMTP: deliveries started a second across all clients; 0 starts the next as soon as a client is free")

	flagRetr = flag.Int("retr", 10, "messages one POP3 session retrieves; 0 surveys without retrieving")
	flagDele = flag.Bool("delete", false, "POP3: delete what was retrieved — consumes the corpus")
	flagUIDL = flag.Bool("uidl", false, "POP3: ask for the unique-id listing as a keep-mail-on-server client does")
	flagHold = flag.Duration("hold", 0, "POP3: hold each session this long and check its RETR bytes, numbering, STAT and the maildrop after it; 0 runs a session per iteration")
	flagPace = flag.Duration("pace", time.Second, "POP3: the pause between the commands of a held session")

	flagStartTLS   = flag.Bool("starttls", false, "ManageSieve: upgrade the connection with STARTTLS before the login")
	flagScripts    = flag.Int("scripts", 2, "ManageSieve: scripts each client keeps")
	flagScriptSize = flag.Int("script-size", 512, "ManageSieve: bytes each stored script is padded to")

	flagWindow      = flag.Int("window", 20, "JMAP: messages one Email/query returns")
	flagBodies      = flag.Bool("bodies", false, "JMAP: ask Email/get for body values, not metadata alone")
	flagThreads     = flag.Bool("threads", false, "JMAP: also Thread/get the threads the query returned")
	flagPushES      = flag.Int("push-eventsource", 0, "JMAP: clients that each hold an EventSource push stream for the run")
	flagPushWS      = flag.Int("push-websocket", 0, "JMAP: clients that each hold a WebSocket with push on for the run")
	flagPushPing    = flag.Duration("push-ping", 10*time.Second, "JMAP: the pace push clients ask events at; a gap over twice it counts as a stall")
	flagPushSilence = flag.Duration("push-silence", 20*time.Second, "JMAP: a push stream with no event for longer than this when the run ends counts as an error; must be above -push-ping")

	flagMbox     = flag.String("mbox", "", "replay messages from this mbox file instead of generating them")
	flagInterval = flag.Duration("interval", time.Second, "how often to print the live table; 0 disables it")

	flagJSON = flag.Bool("json", false, "emit the summary as JSON instead of a table")
)

func main() {
	// stall-watch is a mode rather than a protocol: it drives nothing and
	// measures nothing, it watches a run somebody else is driving. Taken
	// before flag.Parse so it does not have to satisfy the load flags -- it
	// needs none of them, and -addr least of all.
	if len(os.Args) > 1 && os.Args[1] == "stall-watch" {
		slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
			Level: levelFromEnv(),
		})))
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		if err := stallwatch.Run(ctx); err != nil {
			fail("stall-watch: %v", err)
		}
		return
	}

	flag.Parse()
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: levelFromEnv(),
	})))

	if *flagAddr == "" {
		fail("-addr is required")
	}
	pw, perr := resolvePassword(*flagPassword, *flagPassEnv, os.LookupEnv)
	if perr != nil {
		fail("%v", perr)
	}
	password = pw

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	src, serr := messageSource()
	if serr != nil {
		fail("%v", serr)
	}

	c := stats.New()
	// The live table goes to stderr so -json on stdout stays machine-readable:
	// a run watched by a human and a run parsed by a job are the same run.
	done := make(chan struct{})
	if *flagInterval > 0 && !*flagJSON {
		go stats.NewLive(c, os.Stderr, *flagInterval).Run(done)
	}

	var err error
	switch strings.ToLower(*flagProtocol) {
	case "lmtp":
		err = runLMTP(ctx, c, src)
	case "imap":
		err = runIMAP(ctx, c, src)
	case "pop3":
		err = runPOP3(ctx, c)
	case "jmap":
		err = runJMAP(ctx, c, src)
	case "managesieve":
		err = runManageSieve(ctx, c)
	case "":
		fail("-protocol is required (lmtp | imap | pop3 | jmap | managesieve)")
	default:
		fail("unknown protocol %q", *flagProtocol)
	}

	close(done)
	summary := c.Summary()
	if *flagJSON {
		if werr := summary.WriteJSON(os.Stdout); werr != nil {
			fail("writing summary: %v", werr)
		}
	} else {
		summary.WriteTable(os.Stdout)
	}

	// A run that produced protocol errors exits non-zero so a Job can gate on
	// it without parsing the output.
	if err != nil || summary.Errors > 0 {
		if err != nil {
			slog.Error("loadtest: run failed", "err", err)
		}
		os.Exit(1)
	}
}

func runLMTP(ctx context.Context, c *stats.Collector, src corpus.Source) error {
	rcpts, rerr := expandRecipients("-recipients", *flagRecipients)
	if rerr != nil {
		fail("%v", rerr)
	}
	if len(rcpts) == 0 {
		fail("-recipients is required for the lmtp driver")
	}
	d := lmtp.New(lmtp.Config{
		Addr:                 *flagAddr,
		Recipients:           rcpts,
		RecipientsPerMessage: *flagRcptPerMsg,
		Sender:               *flagSender,
		Timeout:              *flagTimeout,
		Source:               src,
		Corpus: corpus.Spec{
			MinSize:         *flagMinSize,
			MaxSize:         *flagMaxSize,
			AttachmentRatio: *flagAttachRate,
			Seed:            *flagSeed,
		},
	})
	slog.Info("loadtest: starting", "protocol", "lmtp", "addr", *flagAddr,
		"recipients", len(rcpts), "concurrency", *flagConcurrency,
		"min_size", *flagMinSize, "max_size", *flagMaxSize, "attachment_ratio", *flagAttachRate)

	return driver.Run(ctx, driver.Options{
		Addr:            *flagAddr,
		Concurrency:     *flagConcurrency,
		Duration:        *flagDuration,
		Iterations:      *flagIterations,
		RampUp:          *flagRampUp,
		StopOnError:     *flagStopOnError,
		MaxErrorsInARow: *flagMaxErrRow,
		Rate:            *flagRate,
	}, c, func(ctx context.Context, id int, c *stats.Collector) error {
		return d.Deliver(ctx, id, c)
	})
}

// runPOP3 drives full POP3 sessions: connect, authenticate, survey, retrieve,
// quit. A session per iteration rather than the persistent connections the IMAP
// driver holds — a POP3 server locks the maildrop for the length of a session,
// so a generator that stayed connected would measure its own lock contention.
func runPOP3(ctx context.Context, c *stats.Collector) error {
	users, uerr := expandRecipients("-users", *flagUsers)
	if uerr != nil {
		fail("%v", uerr)
	}
	if len(users) == 0 {
		fail("-users is required for the pop3 driver")
	}
	d, err := pop3drv.New(pop3drv.Config{
		Addr:               *flagAddr,
		Users:              users,
		Password:           password,
		TLS:                *flagTLS,
		Insecure:           *flagInsecure,
		Timeout:            *flagTimeout,
		MessagesPerSession: *flagRetr,
		Delete:             *flagDele,
		UIDL:               *flagUIDL,
		Hold:               *flagHold,
		Pace:               *flagPace,
	})
	if err != nil {
		fail("%v", err)
	}
	slog.Info("loadtest: starting", "protocol", "pop3", "addr", *flagAddr,
		"users", len(users), "concurrency", *flagConcurrency,
		"retr_per_session", *flagRetr, "delete", *flagDele, "hold", flagHold.String(), "pace", flagPace.String())
	if *flagDele {
		slog.Warn("loadtest: -delete is on — this run consumes the mailboxes it reads")
	}
	worker := d.Session
	if *flagHold > 0 {
		// One user per client: two held sessions of one user wait on its lock.
		if *flagConcurrency > len(users) {
			fail("-hold needs no more clients than users: -concurrency %d, %d users", *flagConcurrency, len(users))
		}
		worker = d.Held
	}

	return driver.Run(ctx, driver.Options{
		Addr:            *flagAddr,
		Concurrency:     *flagConcurrency,
		Duration:        *flagDuration,
		Iterations:      *flagIterations,
		RampUp:          *flagRampUp,
		StopOnError:     *flagStopOnError,
		MaxErrorsInARow: *flagMaxErrRow,
	}, c, worker)
}

// runManageSieve holds persistent ManageSieve sessions that edit each client's
// own scripts and check what the server gives back.
func runManageSieve(ctx context.Context, c *stats.Collector) error {
	users, uerr := expandRecipients("-users", *flagUsers)
	if uerr != nil {
		fail("%v", uerr)
	}
	if len(users) == 0 {
		fail("-users is required for the managesieve driver")
	}
	profile, perr := sievedrv.ParseProfile(*flagProfileStr)
	if perr != nil {
		fail("%v", perr)
	}
	d, err := sievedrv.New(sievedrv.Config{
		Addr:       *flagAddr,
		Users:      users,
		Password:   password,
		StartTLS:   *flagStartTLS,
		Insecure:   *flagInsecure,
		Timeout:    *flagTimeout,
		Scripts:    *flagScripts,
		ScriptSize: *flagScriptSize,
		Profile:    profile,
	})
	if err != nil {
		fail("%v", err)
	}
	slog.Info("loadtest: starting", "protocol", "managesieve", "addr", *flagAddr,
		"users", len(users), "clients", *flagConcurrency, "starttls", *flagStartTLS,
		"scripts", *flagScripts, "script_size", *flagScriptSize)

	return driver.Run(ctx, driver.Options{
		Addr:            *flagAddr,
		Concurrency:     *flagConcurrency,
		Duration:        *flagDuration,
		Iterations:      *flagIterations,
		RampUp:          *flagRampUp,
		StopOnError:     *flagStopOnError,
		MaxErrorsInARow: *flagMaxErrRow,
	}, c, d.RunClient)
}

// runJMAP drives the request chain a mail client issues: session discovery
// once, then Mailbox/get and a single request carrying Email/query and
// Email/get joined by a back-reference.
//
// -addr is a base URL here rather than host:port, because JMAP is HTTP and the
// API endpoint is read out of the session resource rather than assembled.
func runJMAP(ctx context.Context, c *stats.Collector, src corpus.Source) error {
	users, uerr := expandRecipients("-users", *flagUsers)
	if uerr != nil {
		fail("%v", uerr)
	}
	if len(users) == 0 {
		fail("-users is required for the jmap driver")
	}
	base := *flagAddr
	if !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
		scheme := "http://"
		if *flagTLS {
			scheme = "https://"
		}
		base = scheme + base
	}
	profile, perr := jmapdrv.ParseProfile(*flagProfileStr)
	if perr != nil {
		fail("%v", perr)
	}
	d, err := jmapdrv.New(jmapdrv.Config{
		BaseURL:         base,
		Users:           users,
		Password:        password,
		Insecure:        *flagInsecure,
		Timeout:         *flagTimeout,
		Window:          *flagWindow,
		FetchBodies:     *flagBodies,
		Threads:         *flagThreads,
		Profile:         profile,
		TargetMessages:  *flagMsgs,
		CreateMailboxes: *flagCreate,
		Source:          src,
		Corpus: corpus.Spec{
			MinSize:         *flagMinSize,
			MaxSize:         *flagMaxSize,
			AttachmentRatio: *flagAttachRate,
			Seed:            *flagSeed,
		},
	})
	if err != nil {
		fail("%v", err)
	}
	slog.Info("loadtest: starting", "protocol", "jmap", "base_url", base,
		"users", len(users), "concurrency", *flagConcurrency,
		"window", *flagWindow, "bodies", *flagBodies, "threads", *flagThreads,
		"profile", *flagProfileStr, "msgs", *flagMsgs,
		"push_eventsource", *flagPushES, "push_websocket", *flagPushWS)

	// One client per worker, built once: the session it discovers and the
	// connection it keeps are what a JMAP client holds, and rebuilding either
	// per iteration would measure discovery and TLS instead of mail.
	clients := make([]*jmapdrv.Client, *flagConcurrency)
	for i := range clients {
		clients[i] = d.NewClient()
	}
	// Push clients hold their connections while the request mix runs, and stop
	// when it does.
	pushCtx, stopPush := context.WithCancel(ctx)
	pushDone := make(chan error, 1)
	go func() {
		pushDone <- d.RunPush(pushCtx, jmapdrv.PushConfig{
			EventSource: *flagPushES, WebSocket: *flagPushWS, Ping: *flagPushPing, Silence: *flagPushSilence,
		}, c)
	}()
	err = driver.Run(ctx, driver.Options{
		Addr:            base,
		Concurrency:     *flagConcurrency,
		Duration:        *flagDuration,
		Iterations:      *flagIterations,
		RampUp:          *flagRampUp,
		StopOnError:     *flagStopOnError,
		MaxErrorsInARow: *flagMaxErrRow,
	}, c, func(ctx context.Context, id int, c *stats.Collector) error {
		return d.Iterate(ctx, clients[id%len(clients)], c)
	})
	stopPush()
	return errors.Join(err, <-pushDone)
}

// messageSource picks the corpus: a replayed mbox when one is given, generated
// mail otherwise. Replay is for comparing against a reference run on the same
// corpus; generation is for choosing sizes deliberately.
func messageSource() (corpus.Source, error) {
	if *flagMbox == "" {
		return nil, nil
	}
	m, err := corpus.LoadMbox(*flagMbox)
	if err != nil {
		return nil, err
	}
	slog.Info("loadtest: corpus loaded", "mbox", *flagMbox, "messages", m.Len())
	return m, nil
}

func runIMAP(ctx context.Context, c *stats.Collector, src corpus.Source) error {
	users, uerr := expandRecipients("-users", *flagUsers)
	if uerr != nil {
		fail("%v", uerr)
	}
	if len(users) == 0 {
		fail("-users is required for the imap driver")
	}
	profile, perr := imapdrv.ParseProfile(*flagProfileStr)
	if perr != nil {
		fail("%v", perr)
	}
	d, err := imapdrv.New(imapdrv.Config{
		Addr:             *flagAddr,
		Users:            users,
		Password:         password,
		TLS:              *flagTLS,
		Insecure:         *flagInsecure,
		Timeout:          *flagTimeout,
		Mailboxes:        splitList(*flagMailboxes),
		MailboxesPerUser: *flagMailboxesN,
		CreateMailboxes:  *flagCreate,
		TargetMessages:   *flagMsgs,
		Profile:          profile,
		Corpus: corpus.Spec{
			MinSize:         *flagMinSize,
			MaxSize:         *flagMaxSize,
			AttachmentRatio: *flagAttachRate,
			Seed:            *flagSeed,
		},
	})
	if err != nil {
		fail("%v", err)
	}
	slog.Info("loadtest: starting", "protocol", "imap", "addr", *flagAddr,
		"users", len(users), "mailboxes_per_user", len(d.Mailboxes()),
		"clients", *flagConcurrency, "target_messages", *flagMsgs, "tls", *flagTLS,
		"idle", *flagIdle)

	// Mailbox creation happens before the clock starts: a run whose first
	// operations are CREATE measures setup, not steady state.
	if err := d.Prepare(ctx); err != nil {
		return err
	}
	// IDLE clients hold their sessions while the mix runs, and stop when it
	// does.
	idleCfg := imapdrv.IdleConfig{Clients: *flagIdle, Refresh: *flagIdleRefresh, Reopen: *flagIdleReopen}
	if *flagIdleDeliver != "" {
		if *flagConcurrency != 0 {
			fail("-idle-deliver-addr needs -concurrency=0: the deliveries must be the only change to the IDLE folder")
		}
		idleCfg.Deliver = &imapdrv.DeliverConfig{
			Rate: *flagIdleRate,
			LMTP: lmtp.New(lmtp.Config{
				Addr: *flagIdleDeliver, Recipients: users[:1], Sender: *flagSender, Timeout: *flagTimeout, Source: src,
				Corpus: corpus.Spec{MinSize: *flagMinSize, MaxSize: *flagMaxSize, AttachmentRatio: *flagAttachRate, Seed: *flagSeed},
			}),
		}
	}
	// With no command clients the run is the IDLE sessions alone, for the
	// run's duration.
	if *flagConcurrency == 0 {
		if *flagIdle == 0 || *flagDuration <= 0 {
			fail("-concurrency=0 needs -idle and -duration")
		}
		idleCtx, stop := context.WithTimeout(ctx, *flagDuration)
		defer stop()
		c.BindRun(idleCtx)
		return d.RunIdle(idleCtx, idleCfg, c)
	}
	idleCtx, stopIdle := context.WithCancel(ctx)
	idleDone := make(chan error, 1)
	go func() {
		idleDone <- d.RunIdle(idleCtx, idleCfg, c)
	}()
	err = driver.Run(ctx, driver.Options{
		Addr:            *flagAddr,
		Concurrency:     *flagConcurrency,
		Duration:        *flagDuration,
		Iterations:      *flagIterations,
		RampUp:          *flagRampUp,
		StopOnError:     *flagStopOnError,
		MaxErrorsInARow: *flagMaxErrRow,
	}, c, d.RunClient)
	stopIdle()
	return errors.Join(err, <-idleDone)
}

func splitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// expandRecipients accepts an explicit list or the "u@domain:N" shorthand that
// matches how the sandbox names its accounts (u1..uN@domain), so a 150-user
// run does not need a 150-entry command line.
func expandRecipients(flagName, spec string) ([]string, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return nil, nil
	}
	var out []string
	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		addr, count, ok := splitCount(part)
		if !ok {
			out = append(out, part)
			continue
		}
		local, domain, found := strings.Cut(addr, "@")
		if !found {
			out = append(out, part)
			continue
		}
		// The number the local part ends in is where the run starts, so
		// u51@d:100 is u51..u150 and not u511..u51100 (#34).
		prefix, first, err := splitTrailingNumber(local)
		if err != nil {
			return nil, fmt.Errorf("%s %q: %w", flagName, part, err)
		}
		for i := 0; i < count; i++ {
			out = append(out, fmt.Sprintf("%s%d@%s", prefix, first+i, domain))
		}
	}
	return out, nil
}

// splitTrailingNumber reads where the run starts: "u51" at 51, a part with no
// number at 1, and "u0" or "u051" -- two readings each -- is refused (#34).
func splitTrailingNumber(local string) (prefix string, first int, err error) {
	i := len(local)
	for i > 0 && local[i-1] >= '0' && local[i-1] <= '9' {
		i--
	}
	if i == len(local) {
		return local, 1, nil
	}
	digits := local[i:]
	n, cerr := strconv.Atoi(digits)
	if cerr != nil {
		return "", 0, fmt.Errorf("the number %q cannot be read", digits)
	}
	if n == 0 {
		return "", 0, errors.New("the run would start at zero; name the first address, as in u1@domain:N")
	}
	if len(digits) > 1 && digits[0] == '0' {
		return "", 0, fmt.Errorf("%q is zero-padded, and the run would not keep the padding; write it out or drop the zeros", digits)
	}
	return local[:i], n, nil
}

// splitCount parses "u@example.com:150" into ("u@example.com", 150).
func splitCount(s string) (addr string, count int, ok bool) {
	idx := strings.LastIndex(s, ":")
	if idx < 0 {
		return "", 0, false
	}
	n := 0
	for _, r := range s[idx+1:] {
		if r < '0' || r > '9' {
			return "", 0, false
		}
		n = n*10 + int(r-'0')
	}
	if n == 0 {
		return "", 0, false
	}
	return s[:idx], n, true
}

// password is the one every user logs in with, from -password or -password-env.
var password string

// resolvePassword takes the password from the flag or from the variable the
// other flag names; both at once is refused, so a run has one source (#65).
func resolvePassword(flagValue, envName string, lookup func(string) (string, bool)) (string, error) {
	if envName == "" {
		return flagValue, nil
	}
	if flagValue != "" {
		return "", fmt.Errorf("-password and -password-env are both set; give one")
	}
	v, ok := lookup(envName)
	if !ok {
		return "", fmt.Errorf("-password-env: %s is not set", envName)
	}
	if v == "" {
		return "", fmt.Errorf("-password-env: %s is empty", envName)
	}
	return v, nil
}

func levelFromEnv() slog.Level {
	if strings.EqualFold(os.Getenv("LOG_LEVEL"), "debug") {
		return slog.LevelDebug
	}
	return slog.LevelInfo
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "yarilo-loadtest: "+format+"\n", args...)
	os.Exit(2)
}
