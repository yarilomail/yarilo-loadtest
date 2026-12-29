# yarilo-loadtest

[![CI](https://github.com/yarilomail/yarilo-loadtest/actions/workflows/ci.yml/badge.svg)](https://github.com/yarilomail/yarilo-loadtest/actions/workflows/ci.yml) [![Trivy](https://github.com/yarilomail/yarilo-loadtest/actions/workflows/trivy.yml/badge.svg)](https://github.com/yarilomail/yarilo-loadtest/actions/workflows/trivy.yml) [![Go 1.26](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)](https://go.dev/) [![Platform](https://img.shields.io/badge/platform-linux%2Famd64-blue)](https://github.com/yarilomail/yarilo-loadtest) [![License: AGPL v3](https://img.shields.io/badge/license-AGPLv3-blue.svg)](LICENSE) ![Status: beta](https://img.shields.io/badge/status-beta-orange)

Load generator for [yarilo](https://github.com/yarilomail/yarilo): protocol
drivers with per-command latency statistics, and a watchdog that captures a
server the moment a run reports a stall.

It is a **client**, deliberately outside the server repository and image. A load
generator has no business shipping inside a mail server, and keeping it separate
means a run can be pointed at any deployment without the server carrying it.

## Why it exists

Measurements taken with a synthetic corpus answer synthetic questions. The
indexing work in yarilo needed to know where an index pass spends its time —
reading a message, or parsing it — and the first numbers came from mail
averaging 393 bytes. At that size parsing dominates fivefold; with real
attachments the ratio inverts. Two decisions were waiting on numbers that no
existing tool could produce: how many index workers to run, and whether to
overlap reads at all.

So the message corpus is configurable by size and attachment ratio, and seeded,
so a before/after comparison compares one thing.

## Status

Beta. Every driver below is implemented and this is the tool the server's
release gate is measured with — the badge said alpha long after that stopped
being true.

Beta rather than stable because the contracts are not all fixed yet. What a
caller may rely on today:

- **the exit status** — non-zero when any protocol error occurred, which is how
  a Job gates on a run;
- **`-json`** — the summary on stdout, machine-readable, with the live table
  kept on stderr so a run watched by a human and a run parsed by a job are the
  same run.

Flag names and the shape of the human-readable table may still change before
1.0. The generated corpus may change too: a Message-ID now carries the
recipient, so mail from one seed is not byte-identical to mail from the same
seed before 0.8.0.

| Driver | State |
|:---|:---|
| LMTP | implemented — delivery storm, configurable sizes and fan-out |
| IMAP | implemented — APPEND/FETCH/STORE/SEARCH over a configurable mailbox set |
| POP3 | implemented — full sessions, bounded retrieval, optional DELE; held sessions that check the numbering and the maildrop after QUIT |
| JMAP | implemented — session discovery, Mailbox/get, chained Email/query+get |
| ManageSieve | implemented — persistent sessions that store, read, list and activate scripts and check what the server returns |

## Usage

```sh
yarilo-loadtest -protocol lmtp \
  -addr yarilo-lmtp:24 \
  -recipients 'u@d00001.test:150' \
  -concurrency 20 \
  -duration 5m \
  -min-size 4096 -max-size 2097152 -attachment-ratio 0.3 \
  -seed 42
```

`-recipients` takes an explicit comma-separated list, or the `user@domain:N`
shorthand which expands to `user1@domain … userN@domain` — matching how the
sandbox names accounts, so a 150-user run does not need a 150-entry argument.

A recipient is chosen **per delivery**, round-robin over the set. `-concurrency`
controls how many deliveries are in flight and nothing about which mailboxes
they reach: a run with 150 recipients touches 150 mailboxes whether it uses 4
clients or 40.

With `-seed`, one seed produces one corpus byte for byte — including the `Date`
header, which is derived from the seed rather than the clock. Which client sends
which message is still decided by scheduling. A before/after comparison
therefore compares the same mail, not the same order.

A run is bounded by `-duration` or `-iterations`. Setting neither is refused:
an unbounded load run against a shared environment is somebody else's outage.

### IMAP

```sh
yarilo-loadtest -protocol imap \
  -addr yarilo-imap:143 \
  -users 'u@d00001.test:150' -password secret \
  -concurrency 500 -msgs 5000 -duration 90s \
  -mailboxes-per-user 10 \
  -profile 'append=30,fetch=30,fetch2=10,store=15,search=5,expunge=5,logout=2'
```

**Clients are persistent sessions.** A client logs in once and issues commands
over the same connection until the run ends or the profile chooses LOGOUT. That
is not tidiness: IMAP spends its resources per session — the index handle, the
cached mailbox view, hibernation — and a generator that reconnects per operation
measures the login path instead of any of them.

**`-msgs` is a steady state, not a total.** Each client keeps its mailbox near
that many messages, appending below it and, above twice it, marking the
oldest excess `\Deleted` and expunging it. Without it the
mailboxes grow all the way through a run, so the same operation costs more at
the end than at the start and no two measurements are comparable — with each
other or with a later run.

`-msgs 0` turns the steady state off, which is what a read-only run needs: a
`-profile search=100` run that has to append a hundred messages first is
measuring the path it was written to exclude.

**Commands respect protocol state.** FETCH before SELECT is never sent; a
generator that ignores state is guessing at a server rather than testing one.

**The client tracks what it believes the mailbox holds**, and compares it
against the server's `EXISTS` whenever the server reports one. A server that
acknowledges every APPEND and stores nothing answers `OK` to everything — only
the count gives it away. The comparison is a floor, since these mailboxes are
shared: more messages than expected is unremarkable, fewer cannot be explained
by another client. Each `EXPUNGE` line lowers the floor by one. When a count is
under the floor, the error gives the number of `EXPUNGE` lines since the last
stated count and the untagged lines of the reply that carried it, by number and
keyword only (`107 EXISTS`, `4 FETCH`), never message data.

**The mailbox set is configurable** — named (`-mailboxes=INBOX,Archive,Work`) or
generated (`-mailboxes-per-user=10` → `Load1 … Load10`), created before the
clock starts. A generator confined to INBOX cannot produce the condition worth
testing against a server that dispatches index work per user: several mailboxes
of one user wanting work at once.

**The profile weights commands** the same way the reference tool does, over the
same set: `list`, `status`, `select`, `fetch`, `fetch2`, `store`, `delete`,
`expunge`, `search`, `noop`, `append`, `logout`. `fetch` is metadata, `fetch2`
whole bodies. Weights are relative, so one can be changed without rebalancing
the rest, and selection is deterministic: two runs with one profile issue the
same proportions, so a comparison differs by the server rather than by chance.

**IDLE clients hold a session in IDLE for the run** (RFC 2177), next to the
command mix: `-idle N` clients each log in, select a mailbox of the set and
enter IDLE. They take users and mailboxes in turn, so the mix's appends and
expunges reach them as untagged responses. Every `-idle-refresh` (default 1m)
a client ends its IDLE with `DONE` and starts another: the tagged `OK` to
`DONE` shows the server still serves the session.

| Row | Measures | Error when |
|:--|:--|:--|
| `IDLE open` | connect, `LOGIN`, `SELECT` and `IDLE` up to its `+` | a refused or failed open |
| `IDLE stream` | the life of a session the server ended | every row: the server ended it (EOF or `* BYE`) |
| `IDLE done` | `DONE` up to the tagged `OK` | no tagged `OK` |
| `IDLE count` | each `EXISTS` in the session | the count fell with no `EXPUNGE` to explain it |

A session the server ended is opened again at once; a failed open is tried
again after `-idle-reopen` (default 1s). So the rows show what a backend restart
costs a client that only waits for mail.

**A lost session says why.** A mix client whose command failed drops its
session and logs in again; an IDLE stream the server ended is opened again.
Each logs one line with the client number, the user, the command it was in,
the error and the time:

```json
{"level":"INFO","msg":"imap: session dropped, the client logs in again","client":3,"user":"u26@d00001.test","command":"STORE","err":"imap: STORE 135:154 +FLAGS.SILENT (\\Seen): NO [UNAVAILABLE] Server restarted, command not completed","at":"2026-12-28T12:16:07.9Z"}
{"level":"INFO","msg":"imap idle: stream ended, the client opens it again","client":0,"user":"u26@d00001.test","command":"IDLE","err":"imap idle: the server ended the session: * BYE ...","at":"2026-12-28T12:16:07.9Z","life_ms":30112}
```

`command` for an IDLE stream is `IDLE` while the session waits and `DONE`
while it ends a refresh.

**Delivery to the IDLE folder** times how fast a new message reaches the
sessions that wait for it. With `-idle-deliver-addr` the run delivers over
LMTP to the INBOX the IDLE sessions watch, `-idle-deliver-rate` messages a
second (default 1), one at a time. The deliveries must be the only change to
the folder, because the message count tells a session which delivery an
`EXISTS` shows. A failed delivery has no `IDLE seen`: the run counts the
folder after it and goes on from that count, whether the failure made a
message or not. The run needs one user, `-mailboxes=INBOX` and
`-concurrency=0` (no command mix; the IDLE sessions alone run for
`-duration`).

| Row | Measures | Error when |
|:--|:--|:--|
| `DELIVER` | one delivery, whole | the delivery failed |
| `DELIVER late` | a delivery that started more than one interval after its slot | never; the count says the rate was not kept |
| `DELIVER count` | after a failed delivery, the STATUS that reads how many messages the folder holds; the next delivery's message is the one after it | the folder could not be counted: the deliveries stop, since no later `EXISTS` can be matched |
| `IDLE seen` | in each session, the time from the end of a delivery (the LMTP reply) to the `EXISTS` that shows its message; 0 when the `EXISTS` came first | never |

Run 20 IDLE sessions on one folder, with two deliveries a second for ten minutes:

```sh
yarilo-loadtest -protocol=imap -addr=imap-login:143 -users=u1@example.test \
  -password=secret -mailboxes=INBOX -concurrency=0 -idle=20 -duration=10m \
  -idle-deliver-addr=lmtp-login:24 -idle-deliver-rate=2
```

### Corpus

Two sources, for two different questions.

**Generated** (default) — sizes and attachment ratio are yours to choose, and a
seed makes the corpus reproducible byte for byte. Use it when the question is
"how does cost scale with message size", which is what the size flags exist for.

A generated `Message-ID` carries the recipient as well as the seed and the
sequence number. Without that, seeding two ranges of mailboxes with one seed
gave every message a twin elsewhere — same identifier, different `To` — and any
client that caches by `Message-ID` reported the envelope as having changed. One
seed and one recipient still render the same bytes; that is the promise a seed
actually makes.

**Replayed** — `-mbox=/path/to/test.mbox` delivers the messages in an mbox file,
cycling. Use it when the question is "is this server slower than that one":
comparing two runs means comparing the same work, and the same corpus is the
only way to be sure of that. Line endings are normalised to CRLF and the mbox
`>From ` escaping is undone, so a replayed message is the one that was stored.

**The corpus is checked at load, not at delivery.** SMTP carries at most 1000
octets per line including the CRLF (RFC 5321 §4.5.3.1.6), and a server given a
longer one rejects the **whole transaction** — so one unwrapped line makes every
delivery in the run fail, and the server says only "too long a line in input
stream": no message number, no line number, no length. The loader refuses such a
file and names all three. Real mail wraps; a corpus assembled by a script often
does not.

### POP3

```sh
yarilo-loadtest -protocol pop3 \
  -addr yarilo-pop3-login:110 \
  -users u1@d00001.test:150 -password 'secret' \
  -concurrency 16 -duration 3m -retr 10
```

**A session per iteration, not a persistent connection.** That is a protocol
difference rather than a shortcut: a POP3 server locks the maildrop for the
length of a session (RFC 1939 §3), so a client that stays connected keeps every
other client for that user locked out. A generator that held its sessions open
would measure its own lock contention and report it as the server's.

Each session is the whole sequence — connect, `USER`, `PASS`, `STAT`, `LIST`,
optionally `UIDL`, then `RETR` up to `-retr` messages, newest first, and `QUIT`.
Every command is timed on its own, because `RETR` and `QUIT` in one bucket give
a median that describes neither.

**`-retr` is bounded**, for the same reason the IMAP driver bounds its fetch
window: an unbounded `RETR` loop walks the whole maildrop, so its cost grows
with the mailbox and the same operation is cheap at the start of a run and
expensive at the end. `-retr 0` surveys without retrieving.

**`-delete` is off by default and consumes the corpus when on.** It issues
`DELE` for what it retrieved, so the maildrop is expunged at `QUIT` — which is
the point if you are measuring that path, and destroys the mailboxes every
other run measures against if you are not. The run logs a warning when it is
enabled.

**`-hold` makes each session a held one.** A backend restart takes seconds,
and a session per iteration lasts milliseconds, so a restart almost never
falls inside one. A held session lasts `-hold`, with `-pace` between its
commands:

```sh
yarilo-loadtest -protocol pop3 -addr yarilo-pop3-login:110 \
  -users u41@d00001.test:5 -password-env STAND_PASSWORD \
  -concurrency 5 -duration 3m -hold 90s -pace 1s -retr 10 -delete
```

It logs in, takes the `UIDL` listing, and works through the cycle `RETR`,
`UIDL`, `STAT`, `RETR`. The first `RETR` takes the newest message it has not
retrieved yet, up to `-retr` of them; the second reads the same message again,
and the two must match byte for byte. Only the held session reads, so the
read marks after a run are exactly the messages it logs. With `-delete` it
marks every second message with `DELE`, after its second read. The session checks what the server says
against the listing at its start:

| Row | An error means |
|:---|:---|
| `RETR check` | the second `RETR` of a message answered other bytes than the first |
| `UIDL check` | a number names another message than at the start, a message is missing, or a marked one is still listed |
| `STAT check` | the count is not the start's count minus the marked messages |
| `QUIT check` | after `QUIT`, a new session finds a marked message still there, or a kept one gone |
| `drop check` | after a lost session, a new session finds a message gone; with no `QUIT` nothing is removed |

A wrong answer and an `-ERR` count as errors and the session goes on; a
message whose `RETR check` fails is not marked. A lost session (end of
stream, timeout) logs `pop3: session lost, the client logs in again` with the
command it was on, the error, the time, and the `-ERR` line it ended after
when the last command had one. Then the client logs in again. Mail
that arrives during a session is not counted. When a check finds the maildrop
still locked by a lost session, it tries again every `-pace` until `-timeout`.

Each held session ends with the log line `pop3: held session ended`, with the
unique ids it retrieved and deleted and whether it ended with `QUIT`, so a run
can check the read marks afterwards. It is written on every way out of the
session, the end of the run included. A held session keeps its maildrop
locked, so `-hold` needs no more clients than users: client n uses user n.

### ManageSieve

```sh
yarilo-loadtest -protocol managesieve \
  -addr yarilo-managesieve-login:4190 -starttls -insecure \
  -users u1@d00001.test:150 -password-env STAND_PASSWORD \
  -concurrency 16 -duration 3m
```

**Persistent sessions**, as in the IMAP driver. A ManageSieve client stays
connected while its user edits filters, and a session that lives through a
backend restart is the thing this driver measures. A session that is lost drops,
and the client logs in again; each drop is logged with its time and the command
it hit, so a run across a restart can be read against the restart.

Each client keeps `-scripts` scripts of about `-script-size` bytes, named
`loadtest-<client>-<n>`, so two clients of one user never touch the same
script. `RENAMESCRIPT` moves a script between `loadtest-<client>-<n>` and
`loadtest-<client>-<n>-r`. `SETACTIVE` uses the first script and
`DELETESCRIPT` the others, so the client never deletes the active script;
`delete` needs `-scripts 2` or more. A new session lists the scripts first and
takes the ones an earlier session of the client left. A script that it finds
under both of its names keeps the active one, or the base name when neither is
active, and the client deletes the other; each such delete counts in the row
`DELETESCRIPT pair`. Without that, every `RENAMESCRIPT` of the script is
refused `NO (ALREADYEXISTS)`.

The client remembers what it stored and checks the server's answers:

- `GETSCRIPT` must return the exact content the client last put.
- `LISTSCRIPTS` must list every script the client holds, and none it deleted
  or renamed away.

A command that reads a script the client has not stored yet stores it first.

A command that does not end in `OK` has one of three outcomes:

| Outcome | What the client does | Where it shows |
|:---|:---|:---|
| `NO` | the command failed; the session goes on, and the client's record of its scripts does not change | an error in the command's row |
| `BYE`, end of the stream, timeout | the session is lost; the error carries the server's line when there is one, and the client logs in again | an error in the command's row, and a `session lost` log line |
| wrong answer to `GETSCRIPT` or `LISTSCRIPTS` | the session goes on | an error in the row `GETSCRIPT check` or `LISTSCRIPTS check` |

`NO (TRYLATER)` says the server cannot tell whether a write ran. The client
then asks:

- `DELETESCRIPT`, `RENAMESCRIPT`, `SETACTIVE` and `PUTSCRIPT` of a new script:
  `LISTSCRIPTS`.
- `PUTSCRIPT` over a script that exists: `GETSCRIPT`, because a listing cannot
  tell the old content from the new.

Each answer counts in the row `TRYLATER done` or `TRYLATER not done`, and the
client records the outcome and goes on. An answer that is neither counts as an
error in `TRYLATER check`.

The default mix is
`put=20,get=30,list=15,activate=10,delete=5,rename=5,check=5,havespace=5,noop=5`;
`-profile` takes the same names. `-starttls` upgrades the connection before
the login (RFC 5804 §2.2). The login is `AUTHENTICATE "PLAIN"`, and an error
never prints the credentials or a script body.

### JMAP

```sh
yarilo-loadtest -protocol jmap \
  -addr https://mail.example.com \
  -users u1@d00001.test:150 -password 'secret' \
  -concurrency 16 -duration 3m -window 20 -bodies
```

`-addr` is a base URL here, not `host:port`: JMAP is HTTP, and **the API
endpoint is read out of the session resource** rather than assembled. A driver
that hard-codes `/jmap/api/` is testing its own guess and would keep passing
against a server that moved it.

**The session is fetched once per client.** It is what a real client discovers
at startup and never repeats; re-fetching it per operation measures discovery.
The HTTP connection is kept alive for the same reason — it is the only thing a
JMAP client holds open, since credentials ride on every request instead.

**`Email/query` and `Email/get` travel as one request**, joined by a
back-reference (RFC 8620 §3.7): `#ids` tells the server to feed the query's
result into the get without the client seeing it. Saving that round trip is what
JMAP is for, so issuing them separately would measure a client nobody writes and
report the server as slower than it is.

**A method failure under HTTP 200 is an error.** JMAP answers 200 for a request
whose methods all failed, so a driver that stops at the status code reports a
server refusing everything as a healthy one.

`-window` bounds the query, `-bodies` asks for body values rather than metadata
alone — on the server, the difference between an index lookup and going to the
message store — and `-threads` adds a `Thread/get` for what the query returned.

**`-profile` weights the operations**, as it weights the IMAP commands. Without
it a run is the read path alone, as before the driver had a mix:

```sh
yarilo-loadtest -protocol jmap -addr https://mail.example.com \
  -users u1@d00001.test:10 -password 'secret' -concurrency 8 -duration 90s \
  -profile 'read=40,changes=25,flag=15,move=10,import=5,destroy=5' -msgs 100
```

| Operation | What it sends | Summary row |
|:---|:---|:---|
| `read` | `Mailbox/get`, then `Email/query` and `Email/get` in one request | `Mailbox/get`, `Email/query+get` |
| `changes` | `Email/changes` from the client's last state, and `Email/get` of what was created or updated | `Email/changes+get` |
| `flag` | `Email/set` toggling `$seen` on a message of the window | `Email/set keywords` |
| `move` | `Email/set mailboxIds` between INBOX and the `Load` folder | `Email/set mailboxIds` |
| `import` | an upload, then `Email/import` into INBOX | `upload+Email/import` |
| `destroy` | `Email/set destroy` of the oldest message of the window | `Email/set destroy` |

Every client reads first: the writes work from the window that read returned,
and a poll from the state it gave. A profile that writes keeps each account near
`-msgs`, as the IMAP driver does: below it a client imports, above twice it
destroys. It also needs a `Load` folder, created at the start when the account
has none and `-create-mailboxes` is on.

**A message another client destroyed is not an error.** Several clients share an
account, so an update or a destroy that finds its message gone (`notFound`)
drops it from the window. Any other refusal is an error.

**Push clients hold a push connection for the run**, next to the request mix:
`-push-eventsource N` clients each hold the session's EventSource stream (RFC
8620 §7.3) for every type, and `-push-websocket N` clients each hold a JMAP
WebSocket (RFC 8887) with push on. They take accounts in turn with the request
clients and stop when the mix does.

```sh
yarilo-loadtest -protocol jmap -addr https://mail.example.com \
  -users u1@d00001.test:10 -password 'secret' -concurrency 8 -duration 90s \
  -profile 'read=40,changes=25,flag=15,move=10,import=5,destroy=5' \
  -push-eventsource 4 -push-websocket 4 -push-ping 10s
```

`-push-ping` is the pace a push client asks events at. An EventSource asks the
server for a `ping` event at it; a WebSocket sends a `Core/echo` at it, since
RFC 8887 has no ping message. Either way a healthy connection has an event at
least once a ping.

| Summary row | What it counts | An error is |
|:---|:---|:---|
| `push <kind> open` | opening the connection | a refused or failed open |
| `push <kind> stream` | the life of a connection the server ended | every row: the server ended it |
| `push <kind> gap` | the time between two events on one connection | a gap over two pings |
| `push <kind> tail` | at the end of the run, the time since each open connection's last event | a silence over `-push-silence` |

A dropped connection is opened again at once, as a client does: an EventSource
with `Last-Event-ID` set to the last event id, a WebSocket with
`WebSocketPushEnable` carrying the last `pushState`. So the rows show what a
server restart costs push from both sides:
- a drop the client saw and repaired: a `stream` error and one more `open`;
- a break the server side repaired without a drop: a `gap` error alone;
- a connection that went silent and stayed open to the deadline: a `tail`
  error, since no next event closes its gap.

`-push-silence` (default 20s) must be above `-push-ping`, or a live connection
between two events would count as silent.

### stall-watch

Not a driver: it drives nothing and measures nothing. It watches a run somebody
else is driving and snapshots the servers the moment that run reports a stalled
command.

```sh
sed 's/TARGET_JOB/imaptest-mdbox/' hack/stall-watch.yaml | kubectl -n yarilo-sb apply -f -
```

The target goes in **before** the Job is created. A Job's `spec.template` is
immutable, so `kubectl set env job/stall-watch …` is refused — edit the
manifest, or pipe it through `sed` as above. To retarget a watch that is already
running, delete it and apply again.

It runs **inside the cluster**, reading the target run's log through the API
server with its own read-only service account. That is not tidiness either: a
watch running on an operator's machine ends when the link drops, and it drops
at the moment it matters. Captures go to a volume that outlives the pod.

Per trigger, for every backend: the goroutine dump at `debug=2`, which names the
parked stack; a metrics snapshot; the container's cgroup `cpu.stat` when the
node's cgroupfs is mounted; and one CPU profile. Captures are rate-limited so a
burst of stalls cannot bury the first one, and the run is never interrupted.

**By event rather than on a timer**, because the stall it was written for lasted
minutes and appeared twice in a day: three captures taken on a schedule all
landed on a healthy server, and a dump taken after a run says nothing at all —
the parked goroutine is gone by then.

The dump and the profile need `telemetry.pprof.enabled` on the backends. With it
off the metrics snapshot still arrives and those two files are simply missing,
which reads as a quiet server rather than as a switch nobody turned on.

The metrics snapshot earns its place: in the case this was built for, the
goroutine dumps came back empty and it was the metrics that named the mechanism.

| Variable | Default | Meaning |
|:---|:---|:---|
| `TARGET` | — | `job-name` of the run to watch; required |
| `NS` | `yarilo-sb` | namespace |
| `OUT` | `/caps` | where captures are written |
| `COOLDOWN` | `60` | seconds between captures |
| `PROFILE_SECS` | `30` | length of the CPU profile |
| `TELEMETRY_PORT` | `8080` | port `/metrics` and `/debug/pprof` are served on |
| `PATTERN` | `stalled (>3s\|for \d+ secs)` | log lines that trigger a capture |

### Live output

A line per interval on stderr while the run is going, with a column per command
and one for errors:

```
  time   APPEND    FETCH    STORE   SEARCH  errors
    1s       28      31       14        6       0
    2s       27      33       15        5       0
    3s        4       6        2        1      12
```

Each line reports **that interval**, not the run so far. A summary tells you a
run was bad; this tells you when it went bad, which is usually the question — a
rate that collapses at forty seconds and a rate that was never good average to
the same number.

It goes to stderr, so `-json` on stdout stays machine-readable. `-interval 0`
turns it off.

### Output

A table by default, `-json` for a job that has to decide whether the run passed:

```
command             count   errors    cancel     ops/s    min ms    med ms    p95 ms    p99 ms    max ms
--------------------------------------------------------------------------------------------------
BODY                 2410        0         8      40.2    102.11    155.42    294.10    411.88    902.30
DATA                 2410        0         0      40.2      0.09      0.11      0.32      0.71      2.40
RCPT                 2410        0         0      40.2      0.21      0.44      1.02      2.11      8.40
...

ran for 120.0s, 0 errors, 8 cancelled at the deadline
```

Under a failing row the run prints one verbatim failure:

```
BODY                 4323     4323         0      36.0      0.14      0.93 …
  first error: lmtp: got "554 5.0.0 transaction failed: smtp: too long a line in input stream", want 250
```

One example, not all of them: a run's failures are almost always one cause
repeated, and the count beside it says whether that holds. A count without an
example sends the reader to the server logs, which may have nothing to say —
a tool used to diagnose has to be diagnosable itself.

`errors` means the server did something wrong. `cancel` counts the operations
the run cut off when `-duration` expired — one per client that was mid-command
at the time, so a clean run has roughly `-concurrency` of them and **zero**
errors. Counting those as failures is what an earlier version did, and it made
every clean run report failures that scaled with the load; `-stop-on-error`
could not be used for the job it exists for, because the noise it fired on was
its own.

**A failing client calls again at once.** With every operation failing, a run
measures how fast the tool can fail and loads what it fails against: on the
stand a job whose API host did not resolve sent 291 925 requests in 45 s.
`-max-errors-in-row N` stops a client after N failed operations in a row, so a
run against a server refusing everything ends with at most N operations per
client, and exits non-zero. A success starts the count again. The default, 0,
never stops a client: the threshold is the job's to set.

`DATA` is the command and its `354` reply; `BODY` is the transfer and the
per-recipient replies that follow it. They are separate rows because they are
separate measurements — microseconds against hundreds of milliseconds — and one
row holding both is bimodal by construction, with a median that describes
neither and a failure that cannot be attributed to either.

Percentiles rather than a mean alone: a mean hides the tail, and the tail is
what an operator notices.

**Late starts are on the clock.** A start against a fixed schedule (`-rate`,
`-idle-deliver-rate`) that comes more than one interval after its slot logs a
line with the row, the planned start and the delay:

```json
{"level":"INFO","msg":"loadtest: late start","row":"RATE late","planned":"2026-12-28T12:16:09.1Z","delay_ms":1793.07}
```

The `-json` summary gives `startedAt`, `lateBucketSeconds` (10) and `late`:
for each row of late starts, the count per 10 s of the run by the planned
start, element *i* from `startedAt` + 10·*i* s. A run without late starts has
no `late`. So a report can put the late starts on the time axis of another
event, such as a pod delete.

**Exit status is the gate.** Non-zero when any protocol error occurred, so a
Kubernetes Job fails without anything parsing the output.

## Flags

| Flag | Default | Meaning |
|:---|:---|:---|
| `-protocol` | — | driver to run: `lmtp`, `imap`, `pop3`, `jmap`, `managesieve` |
| `-addr` | — | `host:port` of the target listener |
| `-concurrency` | 10 | concurrent clients |
| `-duration` | — | run for this long |
| `-iterations` | — | stop after this many operations |
| `-ramp-up` | 2s | spread client starts over this window |
| `-stop-on-error` | false | end at the first protocol error |
| `-max-errors-in-row` | 0 | stop a client after this many failed operations in a row, and exit non-zero; 0 never stops one |
| `-timeout` | 30s | per-command timeout; a command the end of the run cuts counts as cancelled, not as an error |
| `-recipients` | — | LMTP recipients, list or `user@domain:N` |
| `-sender` | `loadtest@yarilo.invalid` | envelope sender |
| `-recipients-per-message` | 1 | `RCPT TO` lines per delivery |
| `-min-size` / `-max-size` | 2048 / 8192 | message size bounds, bytes |
| `-attachment-ratio` | 0 | fraction carrying a base64 attachment |
| `-seed` | time-based | corpus seed; one seed generates one corpus |
| `-users` | — | IMAP users, list or `user@domain:N` |
| `-password` | — | password for every user, for a run by hand |
| `-password-env` | — | name of the environment variable that holds the password; a job uses this, so the password is not in the process arguments. Not with `-password` |
| `-tls` / `-insecure` | false | implicit TLS; skip certificate verification |
| `-idle` | 0 | IMAP: clients that each hold a session in IDLE |
| `-idle-refresh` | 1m | IMAP: how often an IDLE client ends its IDLE with `DONE` and starts another |
| `-idle-reopen` | 1s | IMAP: the pause before a failed IDLE open is tried again |
| `-idle-deliver-addr` | — | IMAP: LMTP address to deliver to the IDLE folder from (row `IDLE seen`) |
| `-idle-deliver-rate` | 1 | IMAP: deliveries a second to the IDLE folder |
| `-rate` | 0 | LMTP: deliveries started a second across all clients; 0 starts the next when a client is free (row `RATE late` when the clients cannot keep it) |
| `-window` | 20 | JMAP: messages one `Email/query` returns |
| `-bodies` | false | JMAP: fetch body values, not metadata alone |
| `-threads` | false | JMAP: also `Thread/get` the returned threads |
| `-push-eventsource` | 0 | JMAP: clients that each hold an EventSource push stream |
| `-push-websocket` | 0 | JMAP: clients that each hold a WebSocket with push on |
| `-push-ping` | 10s | JMAP: the pace push clients ask events at; a gap over twice it is an error |
| `-push-silence` | 20s | JMAP: a push connection with no event for longer than this when the run ends is an error; must be above `-push-ping` |
| `-retr` | 10 | POP3: messages one session retrieves; `0` surveys without retrieving |
| `-delete` | false | POP3: `DELE` what was retrieved — consumes the corpus |
| `-uidl` | false | POP3: ask for the unique-id listing |
| `-hold` | 0 | POP3: hold each session this long and check it (rows `RETR check`, `UIDL check`, `STAT check`, `QUIT check`, `drop check`); 0 runs a session per iteration |
| `-pace` | 1s | POP3: the pause between the commands of a held session |
| `-starttls` | false | ManageSieve: upgrade the connection with `STARTTLS` before the login |
| `-scripts` | 2 | ManageSieve: scripts each client keeps |
| `-script-size` | 512 | ManageSieve: bytes each stored script is padded to |
| `-msgs` | 100 | messages each client keeps its mailbox near; `0` disables the steady state for read-only runs |
| `-profile` | — | command weights, e.g. `append=30,fetch=20` (IMAP) or `put=20,get=30` (ManageSieve) |
| `-mailboxes` | — | explicit per-user mailbox names |
| `-mailboxes-per-user` | 0 | generate `Load1 … LoadN` instead of a list |
| `-create-mailboxes` | true | create the set before the run |
| `-mbox` | — | replay messages from an mbox file instead of generating them |
| `-interval` | 1s | live table interval; 0 disables |
| `-json` | false | machine-readable summary |

Ramp-up is not cosmetic: starting hundreds of connections in the same
millisecond measures the accept queue rather than the server.

## Tests

Every test here was written for a defect that had already happened, and five of
them have since turned out to check something adjacent to the property their
name promised. So:

**Mutate the thing the name promises, not the thing the code does.** A test
called `TestDeleteIsOffByDefault` must fail when the default is flipped — it is
not enough that it fails when the driver ignores its config. Those are different
claims, and the first is the one that keeps a load run from emptying a sandbox.

Concretely, before a test is finished: reintroduce the defect and watch it fail.
If it passes, the test is describing something else, however true that something
is. The ones that caught real damage this way are marked in their comments.

Flag defaults that are safety rather than preference — `-delete`, `-retr`,
`-duration`, `-concurrency` — are guarded in `main_test.go`, because a
driver-level test cannot see them.

## Releases

`VERSION` is the release trigger, the part `helm/Chart.yaml` `appVersion` plays
in the server repo. Bump it in the same PR as the change it ships, and merging
produces a git tag, a GitHub release with generated notes, and a semver image
tag. Leave it alone and main is built and pushed as `latest` plus the commit
sha, with no release.

Images are published to `ghcr.io/yarilomail/yarilo-loadtest`. Docker Hub is
deliberately not a target yet: nothing outside the cluster consumes this image,
and a second registry is a second thing to keep in sync for no reader.

## Licence

AGPL-3.0, matching the server.
