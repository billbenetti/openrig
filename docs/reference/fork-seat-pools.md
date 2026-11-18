# Seat pools

A seat pool keeps extra seats beside one model seat and adds or removes them as work comes and goes. It is a watchdog
job with the `fork-seat-pool` policy, so it is registered, changed and inspected with `rig watchdog`, and it survives
a daemon restart.

The policy was named `seat-pool` until the upstream's own seat pool ([Seat pools](seat-pools.md), #3495) took that id.
The daemon's migration `183_fork_seat_pool_policy_id` moves every job registered under the old id to `fork-seat-pool`,
in its `policy` column and in its spec's `policy`, and leaves the upstream's jobs alone: the ones the daemon registered
(`daemon@kernel`) and the ones whose spec carries a `pool` block in `context` (T-018881).

```bash
rig watchdog register --policy fork-seat-pool --target-session dev-impl@my-rig \
  --spec pool.yaml --interval-seconds 60 --registered-by <your session>
```

The target is the model seat. Each new seat is a member of the model's pod named `<member>-s<n>` (`dev.impl-s1`,
`dev.impl-s2`, ...), with the model's runtime, agent, profile, model, effort, permissions, environment and launch
wrapper, its own working directory, and a fresh session. `n` only grows: a removed seat's name is never given to a new
seat. The model seat itself is never added, stopped or removed; the pool only launches it when it stopped with work
waiting (see [Waiting rows](#waiting-rows-dispatch-and-wake)). A seat the pool added whose session is gone is reaped
instead (see [Reaping a seat](#reaping-a-seat)).

## The spec

```yaml
policy: fork-seat-pool
context:
  max: 4                    # required: the most extra seats
  min: 0                    # the fewest extra seats (default 0)
  cooldown_s: 60            # wait after an add or removal before the next one (default 60)
  idle_grace_s: 300         # how long a seat must sit idle before it is drained (default 300)
  dispatch_after_s: 60      # how long a row waits at its seat before the pool moves it or wakes the seat (default 60)
  dispatch_tag: role:impl   # move only the model's rows with this tag (default: every row to the model)
  drain: false              # true empties the pool (see below)
  drain_deadline_s: 900     # how long a drain waits for seats to become free before taking them out (default 900, at most 86400; 0: no deadline)
  no_seat_grace_s: 1800     # how long the stuck sweep leaves the pool's queue to it with no live seat (60..86400, default 1800)
  adopt: [dev.impl2]        # existing seats the pool counts and gives rows to, but never stops or removes
  cwd_template: /work/{rig}/{slot}   # required: absolute, with {slot}; {rig} is optional
  demand_cmd:  { argv: [/usr/local/bin/pool-demand], timeout_s: 30 }
  prepare_cmd: { argv: [/usr/local/bin/pool-prepare], timeout_s: 120 }
  release_cmd: { argv: [/usr/local/bin/pool-release], timeout_s: 60 }
  reap_cmd:    { argv: [/usr/local/bin/pool-reap], timeout_s: 60 }
  remove_cmd:  { argv: [/usr/local/bin/pool-remove], timeout_s: 60 }
  escalation_owner: lead@my-rig     # where the pool's escalations go (default: the model's escalation owner)
  context_limit_percent: 40         # a seat the pool added at this context usage or above takes no row (0..100, default 40; 0: off)
  release_refused_backoff_s: 300    # the first hold of a seat whose release_cmd refused it, doubled per refusal up to 1800 (1..1800, default 300)
  dispatch_to_parked:               # absent (the default): only a free seat receives a row; see "A seat parked on its own wait"
    max_wake_s: 3600                # the longest park timer that still counts (60..86400, default 3600)
    max_claim_age_s: 21600          # how long ago the seat may have taken the parked row (600..172800, default 21600)
    allow_background_work: true     # false: a seat with a background shell does not receive (default true)
    parked_max_load_per_cpu_percent: 0   # above this load per CPU (percent) a parked seat gets no row; 0: not checked (default 0)
    refuse_gates: [congelar, suite-flock]  # a parked row whose gate contains one of these is no wait for a 2nd row (default: none)
    busy_processes: [suite-flock]   # a seat with one of these programs running gets no row: no 2nd row parked, and no row free either (default: none)
    busy_orphan_max_age_s: 43200    # only with busy_processes: the oldest a process that left the pane's tree may be and still hold the seat (60..172800, default 43200)
    max_open_rows: 4                # a seat with up to this many open rows, ALL parked on its own waits, may receive (1..20, default 1)
    refused_cooldown_s: 1800        # a parked seat that gave a row straight back untaken gets no row as parked for this long, or until its open rows change; above 0, a row is also kept from a seat that gave it back (0..86400, default 1800; 0: off)
    give_back_tags: [contexto-do-slot]  # a row the seat took and then handed back to the model on a row with one of these tags is its refusal too (default [contexto-do-slot]; []: off)
  return_long_gates:                # absent (the default): off; see "A seat holding only a long wait"
    gates: [external:github-review] # required: the long waits, each external:<name> (1..32)
    min_blocked_s: 1800             # how long each row must have been blocked, unbroken, on these gates (0..604800, default 1800)
    to: dev-review@my-rig           # required: the fixed seat the rows go to (<session>@<rig>)
    max_rows: 4                     # the most open rows a seat may hold and still hand them all (1..32, default 4)
    ignore_busy_processes: [release-holder]  # absent (the default): every busy program keeps the rows; see below
```

Registration and `rig watchdog update --spec` refuse a spec with an unknown field, `max` below `min`, a relative
`cwd_template` or one without `{slot}`, a command that isn't an argv, an `escalation_owner` that isn't a seat
address (`<session>@<rig>`), or a `dispatch_to_parked` that isn't an object, has an unknown field or a value out of its
range (`dispatch_to_parked: {}` turns it on with every default; `refuse_gates` and `busy_processes` are lists of at most
32 strings of 1 to 128 characters with no whitespace, and a `busy_processes` entry has no `/`; `busy_orphan_max_age_s` is
refused without `busy_processes`), or a `return_long_gates` that isn't an object, has an unknown field, a gate that
isn't `external:<name>`, a `to` that isn't a seat address, a number out of its range or an `ignore_busy_processes` entry
that `dispatch_to_parked.busy_processes` does not list. Commands run without a shell, with the daemon's
environment plus:

| Variable | Set for | Value |
| --- | --- | --- |
| `OPENRIG_SEAT_POOL_JOB` | every command | the job id |
| `OPENRIG_SEAT_POOL_MODEL` | every command | the model's session name |
| `OPENRIG_SEAT_POOL_SLOT` | `prepare_cmd`, `release_cmd`, `reap_cmd`, `remove_cmd` | the seat's session name |
| `OPENRIG_SEAT_POOL_SLOT_CWD` | `prepare_cmd` | the seat's working directory |
| `OPENRIG_SEAT_POOL_RELEASE_REASON` | `release_cmd` | why it is asked: `idle` (a free seat drained, by `drain` or by `idle_grace_s`, or a seat past its context limit the pool replaces), `drain-deadline` (the forced pass at a drain's deadline) or `reap` (a seat whose session is gone) |
| `OPENRIG_SEAT_POOL_SLOTS` | `demand_cmd` | JSON list of `{session, phase, receives, held?}` for the pool's seats; `receives` is how the seat may take a waiting row now: `"free"`, `"parked"` (see [A seat parked on its own wait](#a-seat-parked-on-its-own-wait)) or `null`: a seat out of provider usage, a parked seat while the load is above `parked_max_load_per_cpu_percent` and a free or parked seat with a `busy_processes` program running say `null`, as the plan reads it; one more `null` is the demand command's alone: a parked seat that a waiting row was refused by (the plan still gives it other rows, never that one), so the refused row is demand ([A seat parked on its own wait](#a-seat-parked-on-its-own-wait)); `held` is `"busy"` only for a free seat (no open row, no held message) whose `busy_processes` read found a program under its pane, the seat the plan counts as occupied for it, `"context"` for a quiet seat (no open row, no held message, idle at its prompt) past `context_limit_percent` that the plan does not drain yet (inside `idle_grace_s`, or with a `busy_processes` program running; see [A seat past its context limit](#a-seat-past-its-context-limit)), also occupied in the plan (a seat held both ways says `"busy"`), and is absent for a full seat the plan drains, which is on its way out (`receives` `null`), and for every other seat (out of usage, a held message, to be reaped, a failed process read) |

A command that runs past `timeout_s` is killed and counts as failed. Each command has its own `timeout_s` (default 60),
so a slow `release_cmd` can be given longer than `demand_cmd`; `release_cmd` runs under the seat's lifecycle lease,
which holds deliveries to that seat back for as long as it runs.

A seat whose `release_cmd` refuses (a non-zero exit other than the unanswered 3 and 5 of the forced pass) stays, and the
plan leaves it out of the drain order for a while, so the next seat down goes instead of the same one again each tick:
`release_refused_backoff_s` (default 300 s), doubled by each refusal in a row of the same occupant, at most 1800 s, and
60 s for a seat past its context limit. Who goes changes, never how many: the held seat still counts as free for the
surplus, so its share is drained neither from a full seat nor by removing a starting one. A new row on the seat (one it
did not hold when it refused: the rows of a working seat the forced pass asked, or of a dead one the reap asked, keep the
hold), a row the pool moves to it, a `release_cmd` that agrees, another occupant (its relaunch, or a launch by hand) and
its retirement forget the hold, and a restart of the daemon forgets them all. The reap honours the hold its own refusal
set: inside it, the release command is not asked again and the seat goes straight to its relaunch. Each refusal is one
line in the daemon's log, `[seat-pool] release_refused job=<id> {...}`, with the slot, the reason it was asked, the exit
code, the first line of the command's stderr (control characters out, secrets redacted, at most 200 characters; with an
empty stderr, `command failed (no stderr)`, never the command's argv), the refusals in a row and `nextEligibleAt`.

## How many seats

The pool wants as many extra seats as its demand, clamped to `min`..`max`, and never fewer than the seats holding work
plus the seats still starting. Without `demand_cmd`, the demand is one seat per waiting row that no free seat takes
(see below), plus the seats holding work. With `demand_cmd`, it is the `desired` whole number the command prints as JSON
(`{"desired": 3}`). The command runs after each evaluation, and its answer is used for the next one. When it fails or
its last good answer is older than two evaluation intervals, the pool holds as it is: it finishes starting the seats
it has begun, and adds or drains nothing.

A seat holds work when it has a pending, in-progress or blocked row, a message the typing guard holds for it, or isn't
idle at a prompt. Only a seat the pool added, with no open row and no held message, that has been idle at a prompt, with
no pending input and no background shell, for `idle_grace_s` is drained, the newest first. An adopted seat counts and
takes rows like the pool's own, but the pool never stops or removes it: it was there before the pool and stays after.

`max` counts every seat on record: each adopted seat, running or stopped, and each seat the pool added, starting, live
or draining. The plan asks for no more seats than that leaves room for, and the executor checks the same count again
before each seat, so every seat an add asks for is made and none past `max`. A pool whose adopted seats already fill
`max` adds none; to let it grow, set `max` to the adopted seats plus the extra ones you want. A seat the same plan forgets (its
node is gone) or reaps leaves its room to the add of that plan, which runs after it. A pool that wants more seats than
`max` leaves room for, with nothing else to change, records `seat_pool_held` with `reason: max_reached` at each
evaluation, so a pool that doesn't grow says why. The executor reads usage before it reads the room and reserves a
launch, with nothing awaited between the room it reads and the seat it records, so an add that finds no room when it
runs (`seat_pool_held`, `reason: max_reached`) takes none of the tick's launches.

## Waiting rows: dispatch and wake

A pending row waits once it has been at its seat for `dispatch_after_s`, counted from its creation or its latest
reroute. Only pending rows are read: a claimed or blocked row is never moved, woken for or counted, and the pool reads
only rows addressed to the model, to its own seats and to the seats it removed, so a row to a person
(`human@kernel`) or to any other seat is never touched.

A waiting row addressed to the model, or to a seat the pool removed, goes to a free seat: one that is live, idle at
its prompt with nothing in the background, and holds no open row and no held message. The longest waiting row goes
first, one row per free seat. The move is `rig queue fallback` with `--expect-state pending`,
`--expect-destination <the row's seat>` and `--wake`, so a row claimed or moved since the plan stays where it is, and
the new seat is woken in the same transaction. A row no free seat takes counts as demand, so the pool adds a seat for
it. A row addressed to one of the pool's own seats stays with that seat.

When the model is itself a seat that works, a row to it may be about the work it already holds: a review coming back,
an answer to its question. Set `dispatch_tag` and tag the rows that are new work for the role when you create them
(`rig queue create --tags <tag>`): only a row to the model carrying that tag is moved or counted as demand, and any other
row to the model stays with it. A row to a seat the pool removed is moved whatever its tags, since nothing else will
take it.

A waiting row the pool doesn't move wakes the seat holding it (the model, or a seat of the pool), by why that seat
isn't taking it:

| The seat | The pool |
| --- | --- |
| has no live session | launches the model or an adopted seat, as `rig launch` does (with a backoff when it keeps failing, below); reaps a seat the pool added (see [Reaping a seat](#reaping-a-seat)) |
| is idle at its prompt | nothing: the queue's own wakes cover it (the nudge when the row was created or moved, the wake ladder and the stuck sweep) |
| needs input (a permission prompt or a question) | opens one row to the pool's escalation owner, tagged `seat-pool-needs-input:<seat>`; no other is opened about that seat while it is open, and a row that waits at the seat later is added to it as a note. With `dispatch_tag`, the model and an adopted seat are escalated only for waiting rows that carry the tag: their other rows are their own work |
| is out of provider usage | nothing: the row waits |
| is working | nothing: the row waits, and counts as demand if it is the model's |

### A seat past its context limit

A seat the pool added whose context usage is at `context_limit_percent` or above (default 40; 0 turns the rule off)
takes no row, free or parked. The usage is the `used_percentage` of the status-line sidecar its current occupant writes
(`$OPENRIG_HOME/state/context-usage/<session>.json`), read while its `sampled_at` is less than 10 minutes old, and for
as long as the seat stays quiet (no open row, no held message, idle at its prompt): a quiet seat runs no turn, so its
context does not move and nothing rewrites the sample. No sidecar, an unreadable one, one with no percentage, a stale
one of a seat that is not quiet, or one a previous occupant left under the same name (sampled before the live occupant
booted, with no generation of its own) holds nothing back, as before the field. An adopted seat is never held back by
its context: the pool never replaces it.

Such a seat counts as occupied while it is inside `idle_grace_s` or a `busy_processes` program runs in it (the pool adds
a seat for the row it can't take rather than leave the row at the model), and the demand command is told so
(`held: "context"`). Past that, its context only grows, so the pool replaces it: it counts as neither occupied nor free
and holds the target up no more, the demand command is not told it is held, and it is drained (its `release_cmd`
runs with reason `idle`), the newest first, after the free seats, for the surplus over the target and, for each waiting
row no seat takes and no starting seat will: without `demand_cmd`, beyond the room `max` leaves, and the pool adds a seat
for such a row as if the full seats weren't there; with it, every full seat goes while such a row waits, whatever the
room (a demand that does not count the full seat asks for no more seats than are there), and the demand command's
target alone decides the add, in the next plan. A full seat the demand command counts (its tarefa in the ledger) is held
by the `release_cmd`, and its drain is asked again a minute later while the row waits.
The executor reads the sidecar again just before the move: a seat that passed the limit since the plan keeps the row at
its seat and records `seat_pool_dispatch_skipped` with `code: free_context` (or `parked_context`), the reading and the
limit. Without the rule, a seat that stops taking new work past a context threshold of its own takes the row, gives it
straight back to the model, and the next plan hands it to the next full seat.

### A seat holding only a long wait

With `return_long_gates`, a seat the pool added whose open rows are all blocked on one of its `gates` hands them to the
fixed seat `to` and is free again. A row matches a gate when its `blocked_on` is that gate, or that gate followed by
`-`, `:` or `/` and more (`external:github-review-T-42`), never a longer name (`external:github-reviewer`). Without the
rule, a seat whose row waits hours on a person's review counts as occupied the whole time: on 17/11 six of a reviewer
pool's ten seats each held one row on `external:github-review`, and the pool dispatched nothing for half an hour.

The seat hands its rows on only when every one of these holds: the pool is not draining; the seat was added by the pool
(an adopted seat is a fixed seat already) and is live; it has no held message and has been idle at its prompt for at
least 2 minutes, with no background shell and no `busy_processes` program; it holds 1 to `max_rows` open rows, all
blocked (one pending or in progress means it is working); and each of them is on one of `gates`, has been blocked for
at least `min_blocked_s`, had no wake fire in the last 2 minutes, and can go as it is. The age counts only the
unbroken block on the listed gates: each blocked transition records the gate the row was on (`queue_transitions.blocked_on`),
and the count starts at the earliest of the row's latest run of blocked transitions on a listed gate. A re-park on a
listed gate, a note and a wake timer that fired keep the count; a row parked on `external:suite-flock-T-1` for two hours
and then on `external:github-review` counts from its move to `external:github-review`, so it waits `min_blocked_s` there
before it is handed on. A blocked transition written before the daemon recorded the gate counts only when it is the
row's newest (its gate is the row's current one); an older one ends the count, so the age can come out shorter than the
truth, never longer. The age keeps a row that is about to be resolved from moving. The 2 minutes are a margin over the lag of the observed
seat state: a seat a wake was just typed into may still read as idle. A row can't go as it is when it is woken by an
attached watchdog, a repeating wait or a blocker row, not a park timer of its own or nothing, or when a row of `to`
waits on it (the move would release that row as if its blocker were done); the plan never asks for such a seat, so it
keeps its turn as a parked receiver.

`ignore_busy_processes` names programs of `busy_processes` that do not keep the rows from going: a holder that only waits
for the seat's own release, which no row of the seat feeds. The busy read then names such a program only when nothing
else holds the seat (another `busy_processes` program under the pane or left from it, an unread shell, a failed read),
so a seat held by it alone hands its long-gate rows on, and one that also runs a suite keeps them. The program still keeps
the seat from a row, free or parked, and counts it as occupied, as before.

The plan asks for the move (`return_long_gate`) and gives that seat nothing else in the same plan, also as a parked seat;
it still counts as occupied there. The executor checks the seat again just before, with the same rule, and hands all its
rows on in one transaction, so a refusal of any row moves none: each row closes `handed-off`, with a note that names the
seat, the gate and since when, and its successor at `to` is parked at once on the same gate. A park timer the row had is
armed again with the same interval and message (a default message names the successor) and falls due when the row's
own would have: a wake due in one minute is due in one minute at `to`, and one already due is due now; like every park
timer, it fires once. A timer that already fired (delivered, or with its retry pending) has no due of its own, and its
successor's counts a full interval from the move. A row with no timer gets none. No wake is sent to `to`. The successor carries the row's tags but `dispatch_tag`,
so it is never moved back into the pool, and its `chainOfRecord` ends with the row, where the work done so far stays; a
row of another seat that waited on the row waits on the successor. Each row moved is recorded as
`seat_pool_long_gate_returned` (`slot`, `qitemId`, `newQitemId`, `to`, `gate`, `blockedOn`, `blockedSince`,
`wakeAfterSeconds`, `wakeDueAt`: when the successor's wake falls due, null with no wake). A seat that changed since the plan keeps its rows and records `seat_pool_long_gate_skipped`
(`code: seat_changed` or `rows_changed`); rows that changed in between stay too, with the code of the first:
`fallback_state_mismatch`, `fallback_destination_mismatch`, `qitem_not_found`, `blocked_on_mismatch`,
`open_rows_mismatch`, `wake_kind_unsupported` or `dependent_at_target`. A `to` the queue does not accept as a destination
(a wrong address, a seat gone from its rig) plans no move for any seat and is recorded once, as
`seat_pool_long_gate_failed` (`code: destination_refused`), until the queue takes it again. The next plan, with the
seat's rows gone, finds it free.

### A seat parked on its own wait

### The stuck sweep and the pool's queue

A row waiting for the model and carrying the pool's `dispatch_tag` is the pool's to move to a seat, not a stuck
obligation: while the pool is active, not draining, and has a live seat (or one being added) or had one within
`no_seat_grace_s`, the stuck sweep files no `unclaimed-obligation` finding for it. A pool that drains or is stopped, a
pool with no `dispatch_tag`, a row without the tag, and a pool without a seat for longer than `no_seat_grace_s` keep the
finding, so a queue nothing will move is still reported.

With `dispatch_to_parked` in the spec, a seat that parked its only open row on a short wait of its own (a suite or a
CI run it left in the background) may receive one row more, after the free seats. It receives when all of these hold:

- the pool added it (an adopted seat never does), it is live, its node exists, it is not being reaped and holds no
  held message;
- it is at its prompt with no needs-input: idle, or working only through a background shell
  (`allow_background_work: false` refuses that one); a seat out of usage or stopped does not receive;
- its only open row is blocked on an `external:` gate (a row blocked on another row, on a seat or on `gate:` is not
  its own wait);
- with `max_open_rows` above 1 (default 1: exactly one open row), it may hold up to that many open rows, as long as
  every one of them is blocked and passes, each on its own, the checks below for the parked row; a pending or
  in-progress row among them refuses;
- that row's current wake is a timer of at most `max_wake_s`, still armed and live (a park timer fires once: after it
  fired, the seat stops counting as parked until it parks again);
- the seat armed that wake itself (a note on the row by another seat doesn't change it, a wake armed by another seat
  does), after it took the row, by claim or by `--state in-progress`, at most `max_claim_age_s` ago;
- with `refuse_gates`, that row's gate contains none of its strings: a wait that is itself heavy local work (an eval
  being frozen, a suite queued for the host's lock) is not one the seat takes a 2nd row through, and a seat given one
  there hands it back;
- with `busy_processes`, no process of the seat runs one of those programs: a process under its pane (its descendants,
  read from the process table), or one whose inherited `TMUX_PANE` is the seat's pane (started in the background and
  reparented out of the pane's tree when its parent left; on Linux, only matching processes have their environment
  read). The program is the first word of the command after the usual wrappers (`bash`, `sh`, `env`, `nice`,
  `timeout`, `nohup`, `python3`, `node`…), options, `NAME=value` and numbers, compared by base name: `bash /x/suite-flock
  …` and `nice -n 10 /x/congelar-eval` match `suite-flock` and `congelar-eval`, `grep suite-flock …` does not, and an
  option's value given as a separate word (`timeout -s KILL 600 …`) is a miss. A wrapper name is refused as an entry.
  A process that left the pane's tree holds the seat only while it is younger than `busy_orphan_max_age_s` and did not
  start before the pane's current occupant (the runtime: when the pane runs a shell, its newest child that runs
  `claude`, `codex`, `pi` or `omp`, the native installer's versioned Claude, or Node running Claude's `cli.js`, or its
  newest child when none does; else the pane's own process; so the orphan of the occupant
  before a fresh launch holds nothing); one whose start can't be read holds it. A process under the pane holds it
  whatever its age. The default ceiling, 12 h, is the longest a suite waits for the host's lock.
  A process that left the pane's tree with no `TMUX_PANE` (a `systemd-run --user --unit=…` started outside tmux, or one
  that cleared its environment) belongs to no seat and holds nothing: run heavy work from the seat's pane, or under it,
  for the rule to see it.
  The table and the server's panes (one `tmux list-panes -a`) are read when the plan is made, again just before each
  row moves and before the demand command, for the seats that could take a row (free or parked). A table or pane list
  that cannot be read within 5 seconds, a seat whose pane cannot be told, an environment that could not be read
  (anything but a process gone, one with no `TMUX_PANE` or another user's; a failed stat of its owner other than "gone"
  counts as failed), or a seat the read left out, holds the seat back. The environments are read at most 2 at a time,
  half of libuv's default thread pool (4), which the daemon's other async file, DNS and zlib calls share, under one
  deadline for the whole read; a read past it can't be cancelled, so while 2 are still running (from this read, a
  concurrent one or an earlier one) a new one waits its turn until the deadline, and then the seats it could belong to
  are held. A read whose turn comes past its own deadline hands the turn on to the next one waiting. On Linux, a
  process whose command line could not be read is listed by its task name in brackets, as `ps` shows it (the kernel
  keeps its first 15 bytes), and matches `busy_processes` by that name when the name is the program's own (a binary, or
  a script whose shebang names the interpreter's absolute path). A script run through `#!/usr/bin/env` keeps the
  interpreter's name (`[bash]`): such a process under the seat's pane that matches nothing is a failed read, which holds
  the seat. Outside every pane's tree (reparented by `nohup` or `setsid`), a shell listed that way (`[bash]`, `[sh]`,
  `[dash]`, `[zsh]`) has its environment read too when it is younger than `busy_orphan_max_age_s` (or its start can't
  be read), after the matching processes, within the same 2 reads at a time and the same deadline, and its
  `TMUX_PANE` holds that seat the same way (a failed read, not an
  occupant, if it did not start before the pane's occupant). The limit: when that shell's environment can't be read
  either, it holds no seat, since nothing says it is any seat's work, and a suite left that way frees its seat. The
  panes are read with the adapter's printable
  field separator, so a daemon outside tmux with a non-UTF-8 locale, or tmux 3.3a/3.6, reads them too.

The same `busy_processes` rule holds back a free seat (no open row, idle at its prompt): a suite or an eval it left
running in a process its runtime does not track (reparented, `nohup`) would make it give the row back. Such a seat counts
as holding work, as a parked one does: it is not drained, and the row it can't take is demand. A free seat held back
only because its processes could not be read (a timeout, an unreadable environment, its pane not found) takes no row
and is not drained either, but it is not counted as holding work: it keeps its place in the pool's target (no seat
starting is removed for it) and, while rows wait undispatched, a pool without `demand_cmd` asks one seat more than it
would with every read working (the rows waiting plus the seats holding work), up to `max`. A failure of that seat alone
(its pane gone) is then served by the new seat. A read failing for every free seat no longer grows the pool by one seat
per failed read, but with R rows waiting and no seat holding work it still reaches R + 1 seats (or `max`) with nothing
dispatched; the extra seat drains at `idle_grace_s` once the reads work again.

A seat with two open rows never receives, so one row more is the ceiling. The free seats get rows first, in their usual
order, then the parked ones by id. A parked seat still counts as holding work: it is never drained, and the row it
receives lowers the pool's target without `demand_cmd` as any dispatch does. The parked row is not touched: it stays
blocked at the seat with its own timer. With `parked_max_load_per_cpu_percent` set, the plan reads the host's
1-minute load per CPU and, above the limit, leaves every parked seat out: the row is demand, as with no seat to take it
(an add when there is room), and `receives` says `null` for those seats. A free seat is never checked for load. Just
before the move the executor asks the rule again, with the provider usage and the load read then: a seat that is no
longer parked, or whose account ran out of usage, keeps nothing (`seat_pool_dispatch_skipped`, `code: parked_changed`;
a free seat that changed is left to the next plan with no entry, but one held back by a busy process read then says so:
`code: free_busy`, with `busyProcess`), one that gave a row it got as parked straight back since the plan keeps
nothing either (`code: parked_refused`), a row the seat gave back untaken is never moved to it (`code: refused_row`),
and a load that rose above the limit since the plan
gives the parked seat no row (`code: parked_load`), and so does a busy process read then (`code: parked_busy`, with
`busyProcess`: the program and its pid, or why the processes could not be read). The move's note and the row's resolution say
`<seat> was parked on <gate> (2nd row)`, and `seat_pool_dispatched` carries `mode` (`free` or `parked`) and, for a
parked seat, `parkedQitemId` (with 2 or more parks, also `parkedRows`, their count, and `parkedQitemIds`, every one).

A seat parked on its own waits may still give the row it got straight back to the model, without taking it (it is
busier than its parks say). The pool remembers that, with `refused_cooldown_s` above 0 (the default, 1800). A seat
refuses a row when, after the pool moved the row to it as parked, the row went back to the model (a handoff the seat made
to one of the model's addresses, or a reroute of the queue's fallback from the seat to the model that is not the pool's
own drain or reap) with no move to in-progress in between (a claim, or `--state in-progress`). The reroute records no
caller, so a reroute to the model of a row the seat held counts whoever made it (the seat, a lead, a coord, a routine); a
handoff or a reroute to anyone but the model is routing, not a refusal, and a seat that took the row and handed it on
later is no refusal either, save one case: a seat that took the row (a move to in-progress) and then handed it back to the
model on a row carrying one of `give_back_tags` (absent: `[contexto-do-slot]`; `[]` turns it off) refused it, as if it
had given it back untaken. A seat that claims every row before it parks it would otherwise never refuse one, and the pool
moved the row it gave back for its context straight back to it (s636, 28/11: given back at 06:33:30Z, moved to the
same seat again at 06:36:35Z; T-028041). The tag counts only on a handoff to the model: a tag inherited on a delivery or
a routing to anyone else is no refusal, and a reroute after the claim is none either. A free seat (no open row) that gives back a row the pool moved to it as free is remembered
the same way for that row (the seat itself keeps receiving other rows: see **The row** below).

- **The seat:** when the latest row moved to it as parked went back that way, the seat is out of the parked receivers
  until `refused_cooldown_s` has passed since it gave the row back, or until its open rows are no longer the parks it
  held when the row was moved (one closed, or a new one), whichever comes first.
- **The row:** that row, and any row that succeeds it by handoff however many hops back, is never moved to a seat that
  refused it at any move (a reroute keeps the row's id, so every move of the row counts, not only the latest) while that
  seat is parked: it goes to another seat that may receive, or waits. While the seat is free (no open row) it gets that
  row only when no other seat takes it, no seat is starting and the pool can add none (at `max`, or out of usage): with
  room, the plan holds the free seat that refused a waiting row as occupied (never drained as free, not counted as the
  row's receiver) and its target is at least one seat for each such row, whatever `demand_cmd` answers (the demand
  command can't tell the seat refused the row), so the pool adds the seat that takes it. The row never waits with no
  seat able to take it.
- **The demand command:** while a row a parked seat refused waits, that seat goes to the demand command as
  `receives: null`, as a seat that takes no row, so a refused row is never left waiting on a seat counted as a receiver.
  The cost is at most one seat more than needed for each parked seat that refused a waiting row, when it would still
  have taken another row.

The memory is read from the job's history (`seat_pool_dispatched`) and the queue's transitions, live or archived, so a
restart of the daemon keeps it; `refused_cooldown_s: 0` turns it off, and the pool moves rows as before the field. It
applies at once to the rows already waiting: a row a seat gave back before the deploy is kept from that seat as well.
A daemon that predates `refused_cooldown_s` refuses it as an unknown field: deploy the daemon before setting it (leaving
it out takes the default on a daemon that has it).

The key is read at each evaluation, so `rig watchdog update --spec` turns it on or off with no restart. A daemon that
predates the key refuses it as an unknown field and holds the pool (`seat_pool_spec_invalid`): take the key out of the
spec before going back to such a daemon.

The pool's escalation owner is the spec's `escalation_owner` when it is set, and the model's escalation owner
otherwise. An `escalation_owner` the queue doesn't accept as a destination is no owner at all: the escalation fails
(`seat_pool_escalation_failed`) rather than going to the model's escalation owner it replaced. Use it when the model's
escalation owner is a seat that must not be woken by the pool.

A relaunch that fails (or whose seat is stopped again when the next plan reads it, or whose launch throws) waits before the next try: 60 s,
doubled by each failure in a row, at most 30 minutes. While it waits, the relaunch takes none of the tick's launches,
so an add of the same plan (or of another pool) is not starved by a seat that never comes up; the wait is recorded once,
as `seat_pool_held` with `reason: relaunch_backoff`, the seat, the failures in a row and `retryAt`. A plan that no longer
asks to relaunch the seat forgets its count: the seat runs again or holds no waiting row, and also a plan held for a
passing reason (`usage_limit`, `drain`, a restore in progress, the model not found), which adds and launches nothing
either. The count lives in the daemon's
memory: a restart allows one more try before the backoff starts again. The launch a reap makes when the release command
refuses has no backoff: the reap goes on as soon as that launch fails.

While any seat of the pool is out of usage (its provider account reports the limit, as the wake ladder reads it), the
pool adds no seat and launches none, neither a stopped seat nor one it added and hasn't started, and records
`usage_limit`; a seat added but not launched waits until the limit lifts. A run reads usage again just before each add,
launch and relaunch, so a limit that appears after the plan, or while `prepare_cmd` runs, holds the seat too. It also
reads the seats out of usage at its first move or `demand_cmd`, and again after each of its lifecycle steps (an add,
launch, relaunch, escalation, drain, removal or reap: every step that waits on an effect, which can take
minutes), never reusing a read across one: a seat whose
account ran out since the plan, or while an earlier step of the run ran, takes no row (a free one is left to the next
plan with no entry) and `receives` says `null` for it, with or without `dispatch_to_parked`. Under
`drain`, nothing is moved or woken, even a move or a wake planned before `drain` was set.

## Adding and removing a seat

Adding a seat is three steps: the member is added without a session, `prepare_cmd` runs, and the seat gets its first
launch. If `prepare_cmd` or the launch fails, or the pool was set to `drain` while `prepare_cmd` ran, the seat is
removed without being launched.

Draining a seat takes it out of the pool's count and, holding the seat's lifecycle lease so no delivery, launch or stop
comes between the steps, checks that it still has no open row and no held message and is still idle since the moment
the plan read, runs `release_cmd`, checks again (the lease holds deliveries back, but a row can still be created while
the command runs), stops it with a [checked stop](checked-seat-stop.md) and removes its node with the same `expected`.
A seat woken between the plan and the stop, by a message, a nudge or a delivery that left no row behind, is not idle
since then, even once it is back at its prompt. If work arrived, the seat was woken, or `release_cmd` exits non-zero,
the seat goes back into the pool untouched. The removal never passes a fallback: a seat that still has
rows is not removed.

Once the node of a seat the pool added is gone, whether drained, reaped, removed before its launch or removed by
someone else, `remove_cmd` runs, so whatever `prepare_cmd` set up for the seat can be undone. The pool forgets the seat
only when it exits 0; until then the seat stays on record, counted against `max` but taking no row, and each plan runs
`remove_cmd` again (`seat_pool_remove_cmd_failed` records each refusal). An adopted seat never runs it.

Every add, launch, removal, row moved (`seat_pool_dispatched`, or `seat_pool_dispatch_skipped` when the row was claimed
or moved first), relaunch, escalation, refusal and failure is written to the job's history
(`rig watchdog status <jobId>`). An evaluation that plans changes records the plan (`seat_pool_planned`), and one that
holds because the model seat is gone, the rig is being restored, the demand answer is stale, a seat is out of usage
or `max` leaves no room records why (`seat_pool_held`). One with nothing to change records nothing.

## Host budget

All the pools of one daemon share one budget for starting seats, so pools evaluated at the same moment don't all read
the same load and memory and launch together. Each add (with its `prepare_cmd`), each first launch and each relaunch
reserves room before it starts and keeps it until it settles, even past the run's effect timeout. It also counts
against the watchdog tick in which its pool's plan was evaluated, however long the run applying that plan takes, and
settling does not give that back: load and free memory lag a seat that has just started, so launches one after another
are bounded as well as launches at once. With the default of 1, a pool starts at most one seat per evaluation, and
pools evaluated in the same tick share that one. The limits are the daemon's settings, not a pool's spec, and each
reservation reads them again, so `rig config set` takes effect on the next launch:

| Setting | Default | A launch starts only when |
| --- | --- | --- |
| `policies.seat_pool.max_launches_in_flight` | 1 | fewer launches than this are in flight, across every pool |
| `policies.seat_pool.max_launches_per_tick` | 1 | fewer launches than this were admitted for the plans of its watchdog tick, across every pool (0: none starts) |
| `policies.seat_pool.min_free_memory_mb` | 1024 | free memory, as `rig ps --resources` reports it, is at least this (0: no floor) |
| `policies.seat_pool.max_load_per_cpu_percent` | 100 | the 1-minute load, plus one for each launch in flight and one for this launch, divided by the CPU count, stays at or below this percentage |

A launch in flight does not show in free memory yet: with more than one launch in flight, raise the floor by what that
many new seats use. Where the platform has no load average (Windows), load is not checked. When there is no room,
nothing starts and the run records `seat_pool_held` with `reason: launch_budget`, which limit refused (`why`:
`launches_per_tick`, `launches_in_flight`, `low_memory` or `high_load`) and the figures; an add records it once and
adds nothing more in that run. A seat added but not launched stays as it is, and the next plan tries again. Draining,
reaping and moving rows take no room; the launch a reap makes when the release command refuses does.

## Reaping a seat

A seat the pool added whose session is gone (it exited, crashed or was stopped) is reaped: its rows go back to the
model and its node is removed, so the pool can add a fresh seat in its place. This goes on even while its account is
out of usage. Everything happens under the seat's lifecycle lease, after the pool reads the seat again; a seat that came
back since the plan is left alone. The reap runs in this order, and a failed step stops it there for the next plan to
pick up:

1. `release_cmd`, if set, as for a drained seat: the session is gone, but its work may not be saved. When it exits
   non-zero, nothing is reaped: the lease is let go and the seat is launched again, as `rig launch` does
   (`seat_pool_relaunched` with `why: release_refused`), so its session resumes where it can and finishes its work.
   Only when that launch fails is the seat reaped, from the next step, without asking `release_cmd` again.
2. `rig seat clean`, which checks in tmux that the session is really gone; a live session stops the reap before anything
   is moved.
3. `reap_cmd`, if set, so whatever tracks the seat's work (an executor lease, a task claim) can release it. A non-zero
   exit stops the reap.
4. Each in-progress row addressed to the seat is unclaimed, and every open row is moved with `rig queue fallback`,
   `--expect-destination <the seat>` and the row's state expected, to the model, with a wake when the row is pending.
   A blocked row keeps what wakes it: one with a `--wake-after` timer of its own stays blocked on the same gate, with a
   new timer of the same interval and message aimed at its new owner; one blocked on a live row, or on a person, stays
   blocked (that row's end, or the person's answer, wakes its owner); one with a repeating wait keeps it. A blocked row
   that nothing would wake (a gate that isn't a live row, with no timer, or a watchdog attached for the old seat) goes
   back to pending, with a note naming the blocker it had, and wakes its new owner. `seat_pool_reaped` notes `park:
   rearmed` or `park: unparked` on such a row. A drain's forced pass moves blocked rows the same way.
5. The node is removed with the `expected` read at the start of the reap, as a drain removes it, and `remove_cmd` runs
   as for a drained seat.

Each move gives the reason `reap:<seat>`. A row that a reap already moved once (the pool counts the row's reroutes with
that reason) goes to the pool's escalation owner (the spec's `escalation_owner`, or the model's) instead of the model,
so a row whose seats keep dying stops cycling through the pool. With no escalation owner it goes to the model, and
`seat_pool_escalation_failed` is recorded.

An adopted seat is never reaped: it existed before the pool, so its node and its conversation stay. While its session is
gone it is not counted among the pool's seats and takes no row, and it is launched again when a row waiting at it
needs it.

The history records `seat_pool_reaped` with the rows moved and where each went, and `seat_pool_reap_failed` with the
step that failed. Reaping goes on under `drain` and while a seat is out of usage; the launch after a refused release
waits out a usage limit like any other launch.

## Stopping a pool: drain

`drain: true` is the kill switch. Set it with `rig watchdog update <jobId> --spec <file>`: the pool adds nothing,
removes the seats that haven't started, and drains the rest of its own seats as each becomes free, so no work is
killed. It gives the adopted seats back at once (`seat_pool_unlinked`): their link ends, and their nodes, sessions and
rows stay as they are.

A seat that never becomes free (it holds a row it didn't take, a blocked row, or a claim it never finishes) would hold
the drain forever, so a drain has a deadline, `drain_deadline_s` after it began (default 900, 15 minutes: the window a
working seat has to finish on its own). The first evaluation that reads `drain: true` records
`seat_pool_drain_started` with its `deadlineAt`; setting `drain: false` before then records `seat_pool_drain_ended`,
and the seats go back to admission, and a later `drain: true` starts a new deadline. The deadline is read back from
the job's history, so a daemon restart doesn't reset it. `drain_deadline_s: 0` keeps the drain without a deadline.
The deadline is fixed when the drain starts: changing `drain_deadline_s` during a drain applies to the next one. To
start over, set `drain: false`, wait until `seat_pool_drain_ended` is recorded (or `rig watchdog show <jobId> --json`
shows `seatPool.drain.startedAt` as null), and only then set `drain: true` again: the end is recorded by the first
evaluation that reads `drain: false`, so a `true` set before that keeps the old deadline, or, once its pass ran, no
pass at all. Only a pool holding a seat it added starts the clock; a pool
already set to `drain: true` when the daemon is upgraded starts it at its first evaluation after the restart.
The deadline is at most 86400 (1 day), the shortest history retention the settings allow, so the history keeps the
drain's start until its deadline passes. A drain left open for longer than the retention window (14 days by default,
with 50 or more newer entries for the job) can lose its entries: it then starts a new deadline, the forced pass runs
again, and `rig watchdog stop` refuses until that pass is recorded.

Once the deadline passes, the pool takes out each seat it added that is still there, once, in the order a reap uses,
under the seat's lifecycle lease:

1. `release_cmd`, if set, with `OPENRIG_SEAT_POOL_RELEASE_REASON=drain-deadline`. In this pass the seat's open rows go
   to the model after its stop (step 3), so the release command doesn't need to refuse for them; it still refuses when
   the seat's work may not be saved. When it refuses (any exit code but the ones below), the seat is **not** stopped:
   it keeps running, with its rows, and is left (`why: release_refused`). When it doesn't answer (exit 3, exit 5, or
   past its `timeout_s`), the seat is asked again on the next evaluations, for up to 10 minutes after the deadline, and
   then left (`why: release_unavailable`); the pass isn't through until then (`seat_pool_drain_retrying` records what it
   did so far, so a restart carries on with it). A release command that answers 3 to every seat (a stop switch it
   honours) therefore leaves every seat. After the release, the pass reads the spec again: with `drain: false` set
   while the command ran, the seat is not stopped and goes back to admission. It also reads the seat's rows again: the
   lease holds deliveries back, not the queue, so a turn already under way can work on its rows while the command runs.
   The pass compares each row's state and claim time with what they were when the command was asked: a row claimed, or
   released and claimed again, blocked, closed or handed off since, or a new row that is not pending, means the seat is
   working on something the command never answered for. So does a row the seat itself claimed, blocked, closed or
   handed off since (the queue's transitions, by the seat as the actor), also one that arrived and was closed in
   between. Such a seat is not stopped and keeps its rows; it is asked again on the next evaluations, as one whose
   command did not answer, until 10 minutes after the deadline, and only then left (`why: work_arrived`). The rows'
   faces also change by another actor's hand (an auto-unpark when a blocker closes, a usage-limit park, a reroute), so
   the release command answers for the seat again: it lets go of a seat that is not working. A pending row that only
   arrived goes to the model with the others.
2. A [checked stop](checked-seat-stop.md), with the `expected` read at the start; a refused stop leaves the seat
   (`why: stop_failed`), its rows unmoved: back in admission while its session runs, draining once it is gone (a stop
   that failed after the kill, or a seat the pass had stopped before), so the reap does not launch it again. A stop
   that tried the kill is taken as one that stopped the seat only once tmux finds its session gone (the check the
   reap's clean makes): the kill itself can fail with the session alive, and such a seat goes back to admission. A
   session tmux finds gone is the proof a stop that found no live session gives: the pass carries on to step 3.
3. Each open row goes to the model: an in-progress row is unclaimed first, and each row moves only while it is still
   addressed to the seat, in one transaction, keeping its id and its state (a pending row wakes the model; a blocked
   one keeps what wakes it, as a reap moves it, and only one nothing would wake goes back to pending). The reroute's reason is `drain:<seat>`, not `reap:<seat>`, so a drained row is not counted as one
   that lost its seat. A row claimed, closed or moved since it was read is left as it went.
4. The node is removed and `remove_cmd` runs; when `remove_cmd` refuses, the seat stays on record
   (`why: remove_cmd_failed`).

Once a seat is stopped, a failure that follows (a row that won't move: `why: move_failed`; a removal refused:
`why: remove_failed`) leaves it draining, with the step it was at, never back in admission, where the reap would launch
it again. Its entry in `left` carries `stopped: true`, and it stays draining after the pass too, whatever its
session's record reads (a stop that failed after the kill can leave it reading running). Any other seat stopped on its
way out once the pass is through (a free seat the plain drain stopped and a restart cut short) is the plain drain's
again: it carries on to the removal, without the release command or another stop, unless a row or a held message
reached it since (it then goes back to admission, and the reap gives its rows back). `rig watchdog stop` returns the
seats left after their stop with `stopped: true` in `leftRunning` (and in their `seat_pool_left` entry). While the pass
asks a release command again, `rig watchdog show` gives `seatPool.drain.retryUntil` and the seats `waiting` (a
`seat_pool_drain_retrying` entry carries `why: work_arrived` for a seat that worked on its rows), and the stop's refusal
says until when. A seat whose lifecycle lease the delivery guard refuses (a typing guard on hold, a
draft-aware seat with input) is left as it is (`why: delivery_guard`); the plain drain puts it back in admission and
the reap tries it at the next plan, and neither stops the rest of the run. A pass cut short after the stop (a restart) carries on from that step: a seat whose session is gone is not
asked `release_cmd` again; one whose session is running is.

Messages the typing guard holds for the seat are left as a reap leaves them. The pass records
`seat_pool_drain_expired`, once, with `left` (each seat it couldn't take out, why, and `exitCode`, the release
command's in that pass, null when it did not run) and `moved` (each row and where it went, on every evaluation of the
pass). A seat left for good (refused, or a failed stop, move or removal) is not asked or stopped again in that pass.
An adopted seat is never stopped or removed by the deadline, and its rows are never moved. A pool shrinking by
`idle_grace_s` without `drain` has no deadline.

`rig watchdog stop` refuses a pool that still holds seats (`pool_has_slots`), and says when the drain's deadline
passes. Once `seat_pool_drain_expired` is recorded for the current drain, it stops a pool whose remaining seats are all
listed in that entry's `left`: in the same transaction those seats are retired (`seat_pool_left`, one per seat) and the
answer lists them in `leftRunning` (`slot`, `sessionName`, `why`), for you to deal with by hand. It still refuses
without `drain`, before the deadline, with `drain_deadline_s: 0`, or when a seat appeared after the pass. An adopted
seat never holds the stop of a draining pool.

To prove a pool is empty, read the pool, not the rig's nodes: `rig watchdog show <jobId> --json` carries `seatPool`,
with `drain` (`startedAt`, `deadlineAt`, `expired`) and `slots` (`logicalId`, `phase`, `adopted`, `nodeExists`,
`openRows`), every seat the pool still holds, from `fork_seat_pool_slots`. A seat whose node is gone but whose `remove_cmd`
refused is still listed. The pool is empty when `seatPool.slots` is `[]`, or once the stop is accepted with its
`leftRunning`.

A pool can still end with seats in it: a daemon that doesn't know the `fork-seat-pool` policy, such as an earlier
version started on the same `OPENRIG_HOME` (one from before the 183 knows the pool only as `seat-pool`), marks the job
terminal (`unknown_policy:fork-seat-pool`), and the job can't be updated
or restarted. Its seats keep running and holding their rows, and no pool holds them any more. Register a new pool with
those seats in `adopt` to take them over: a seat the ended pool added stays a seat a pool added, which the new pool
drains and reaps, and only a seat that was there before any pool is treated as adopted. Drain the pool before going
back to such a version to avoid this.

## Restarts and restores

The pool records each seat in `fork_seat_pool_slots`, and records each step on the seat before it runs. After a daemon
restart it resumes from those records: an add is resolved through its Operation-Id, a seat that was added but not
launched is prepared and launched (or removed if it is no longer wanted), and a drain finishes. A seat whose launch
completed but wasn't recorded is recognized by its running session. The pool acts only on seats it created or adopted
(`adopt`); it never takes a node over because of its name. While the rig is being restored, the pool does nothing.

An add, a launch, a drain or a reap the pool waits on for more than 10 minutes is recorded as failed with
`code: effect_timeout`, once, and the pool takes no new plan until that effect settles, so two runs never act on the
same seat. A daemon that stops cancels the pool's runs without waiting for such an effect, or for one in flight; the
step recorded on the seat is resumed at the next start.

A seat the pool added whose session died is reaped, unless its release command refuses (see
[Reaping a seat](#reaping-a-seat)); an adopted one is only launched again.

## Seeing a pool

`rig ps --nodes` lists each seat a pool holds right after its model seat, marked `└` in the SESSION column (MEMBER
with `--full`). With `--json` the daemon's order is kept, and such a seat carries `seatPoolModel`, the model's logical
id (also selectable with `--fields seatPoolModel`). The link is the pool's `fork_seat_pool_slots` row, as it is for the pool
itself: an adopted seat is listed under the model whatever its name, and a node named like a pool seat that no pool
holds is not. A seat whose model isn't listed, because `--session`, `--filter` or `--limit` left the model out, keeps
its place unmarked.

The TUI draws the seats the same way under the model, in the topology tree and in the seat tables, within the model's
pod: an adopted seat in another pod stays in its own pod, unmarked.

## Limits

- A pool works only on the daemon it's registered with: its model, its seats and the rows it reads all belong to that
  daemon. To grow seats on two hosts, register a pool on each. The pools don't coordinate, so whatever hands out the
  work decides which host's seat takes it.
- A pool has one model, and a seat belongs to one pool at a time. The pool's own seats are members of the model's pod;
  an adopted seat stays in the pod it is in.
