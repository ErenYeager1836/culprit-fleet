# culprit-fleet

A distributed fleet security-monitoring platform: lightweight agents
(reusing [`culprit`](https://github.com/ErenYeager1836/culprit)'s real
detection engine) report structured findings to a Raft-elected,
highly-available control-plane cluster, which persists them through a
[`minilsm`](https://github.com/ErenYeager1836/minilsm)-backed storage
sidecar and serves a live dashboard and Prometheus metrics.

This is the integration/composition capstone of a portfolio built
across several independently-tested repos
([`culprit`](https://github.com/ErenYeager1836/culprit),
[`miniraft`](https://github.com/ErenYeager1836/miniraft),
[`minilsm`](https://github.com/ErenYeager1836/minilsm)). The point of
this repo is *not* to re-prove those components are individually
correct (they have their own test suites and READMEs for that) -- it's
to actually wire them together into something that looks like a real
deployable system, and to verify that composition really works rather
than just asserting it.

## Architecture

```text
                 ┌──────────────┐  ┌──────────────┐  ┌──────────────┐
                 │   agent1     │  │   agent2     │  │   agent3     │
                 │ (culprit lib │  │ (culprit lib │  │ (culprit lib │
                 │  as a dep)   │  │  as a dep)   │  │  as a dep)   │
                 └──────┬───────┘  └──────┬───────┘  └──────┬───────┘
                        │ JSON POST /api/v1/report (retries, follows
                        │ 409 + X-Raft-Leader hint to find the leader)
                        ▼
        ┌───────────────────────────────────────────────────┐
        │              control-plane cluster (Raft)           │
        │                                                      │
        │   ┌────────┐ heartbeat/vote  ┌────────┐             │
        │   │  cp1   │◄────────────────►│  cp2   │             │
        │   └───┬────┘   over real      └───┬────┘             │
        │       │        HTTP (not               │              │
        │       │     miniraft's in-     ┌───────▼────┐         │
        │       └────────process Network)►│   cp3      │         │
        │                                  └────────────┘         │
        │   exactly ONE of these is Leader at a time; only it   │
        │   accepts writes. Followers answer 409 + a redirect   │
        │   hint naming the current leader.                     │
        └───────────────────────┬───────────────────────────────┘
                                 │ GET/PUT/DELETE /kv/<key> over HTTP
                                 ▼
                    ┌─────────────────────────┐
                    │   storage-sidecar        │
                    │   (Rust, embeds minilsm  │
                    │    as a real dependency) │
                    └─────────────────────────┘
                                 │
                                 ▼
                         minilsm LSM-tree
                         (WAL + memtable + SSTables)

  Dashboard + /metrics + /api/v1/* are served by EVERY control-plane
  node (reads are safe anywhere); only /api/v1/report is leader-gated.
```

## How each prior project is actually reused

### `culprit` -- the agent's detection engine

`agent/Cargo.toml` depends on it as a real git dependency:

```toml
culprit = { git = "https://github.com/ErenYeager1836/culprit" }
```

The agent (`agent/src/main.rs`, `agent/src/findings.rs`) calls, directly,
unmodified:

- `culprit::process_source::make_default_process_source()` for the
  per-tick process snapshot (culprit's `ProcessSource` trait -- the
  same abstraction the GUI uses).
- `culprit::process::read_tcp_sockets()` and
  `culprit::suspicious::evaluate()` for the suspicious-process
  heuristics (miner names, name masquerading, sustained CPU, mining
  ports).
- `culprit::persistence::collect_real_entries()` /
  `culprit::persistence::audit()` for the persistence-mechanism
  cross-reference (systemd units, cron, XDG autostart, shell rc files).
- `culprit::rank::top_by_cpu()` / `top_by_mem()` / `blocked_processes()`
  for the top-N lists shown per node.

None of this logic is reimplemented or copy-pasted; `agent/src/findings.rs`
exists purely to turn culprit's internal (non-`Serialize`) types into a
versioned JSON wire format, since culprit itself never had a reason to
serialize them (it renders text/TUI output, not network payloads).

One real, slightly surprising consequence of depending on `culprit` as
a library as-is: its `lib.rs` unconditionally includes the `gui` module
on Linux, which pulls in `tray-icon`'s `gtk` feature, the `gtk` crate,
and `eframe`/`egui` -- none of which a headless fleet agent has any use
for. Before accepting that as a given, `culprit`'s `Cargo.toml` was
checked for a way around it: it currently has **no `[features]` section
at all** -- `gui`, `tray-icon`, `eframe`, `egui`, `gtk`, `notify-rust`,
etc. are all plain, unconditional `[dependencies]` on Linux, with no
`default-features = false` or feature flag that would let a downstream
crate opt into "just the detection library" (`process_source`,
`suspicious`, `persistence`, `rank`, `proc::*`) without also linking
GTK. So `culprit-fleet-agent`'s Docker image really does need GTK3 dev
headers to build (`libgtk-3-dev`, see `agent/Dockerfile` and
`.github/workflows/ci.yml`) and links `libgtk-3.so` at runtime, purely
as a side effect of depending on `culprit` at all -- confirmed by
checking the actual `Cargo.toml`, not assumed.

**This is a real, known improvement for `culprit` itself, scoped
outside this repo**: splitting its `Cargo.toml` into a `core` (or
default-off `gui`) feature so a library consumer like this agent can
depend on `culprit = { git = "...", default-features = false }` and
pull in only the detection logic. That change belongs in `culprit`'s
own repository, not here -- this README records it rather than
silently accepting the bloat or quietly patching around it from the
outside.

### `miniraft` -- leader election, with an honest caveat

**This does not import and run `miniraft`'s `raft.Make()`/`Network`
unmodified**, and that's worth being precise about rather than
glossing over. `miniraft/raft/network.go`'s `Network` type is, by its
own doc comment, an **in-process simulated transport** -- its handler
map holds other servers' `*Raft` Go values living in the same process
memory, with no transport interface to swap in. `Raft.Make()` calls
`rf.net.SendRequestVote`/`SendAppendEntries` directly on that concrete
type. There is no way to drive it across real container boundaries
without modifying miniraft's source -- confirmed by reading the code,
not assumed.

So `control-plane/internal/raft/raft.go` is a **faithful but smaller
reimplementation** of miniraft's election/heartbeat algorithm (same
term/role state machine, the same randomized-election-timeout approach
to avoiding split votes, the same "grant at most one vote per term" and
"higher term always wins" rules) wired to a **real `net/http` transport**
(`transport_http.go`) instead of an in-memory one. It is deliberately
*smaller* than miniraft's full implementation:

- No replicated log, no commit index, no log entries in `AppendEntries`.
  The only thing this cluster needs cluster-wide agreement on is *who
  is currently allowed to accept writes*, not an ordered command log --
  which is also exactly the scope the project brief asked for ("using
  Raft for leader election... only the leader accepts writes").
- No persistent term/vote storage across restarts. A restarted
  control-plane node simply rejoins and the cluster re-elects.

Everything else -- the correctness properties the tests in
`control-plane/internal/raft/raft_test.go` check (exactly one leader
per term, votes granted at most once per term, a higher term always
converts to follower, a new leader gets elected after the old one is
partitioned) -- follows the same rules miniraft implements and tests
for its own, larger scope.

### `minilsm` -- the real persistence layer, across a language boundary

The control plane is Go; `minilsm` is a Rust library with no C-ABI
surface. Rather than silently skip this or fake it, `storage-sidecar/`
is a small Rust binary that:

```toml
minilsm = { git = "https://github.com/ErenYeager1836/minilsm" }
```

...and exposes `LsmEngine::get`/`put`/`delete` over a minimal HTTP API
(`PUT/GET/DELETE /kv/<key>`). The Go control plane's `LsmStore`
(`control-plane/internal/store/lsmstore.go`) talks to it exactly like
any other backing service. This is the IPC-boundary option the project
brief called out as the fallback when a cross-language dependency isn't
practical directly -- and it's wired up and tested, not just described:
see `storage-sidecar/tests/http_test.rs` (round-trips through a *real*
`minilsm::LsmEngine` on disk) and the docker-compose verification below
(the control plane really does read/write through it at runtime).

`minilsm`'s engine has no range-scan/list operation (by its own design
-- see its README), so `LsmStore` keeps small JSON index values
(`nodeindex`, `findingindex`) listing the other keys that exist, rather
than pretending the underlying engine supports something it doesn't.

If `STORAGE_BACKEND` isn't set to `lsm-sidecar`, the control plane falls
back to `MemStore`, a plain in-process map -- used by the Go unit tests
(`internal/store/memstore_test.go`) so they don't need the Rust sidecar
built just to test index/retention logic.

## Running it locally

```sh
docker compose build
docker compose up
```

This brings up:

- `storage`: the minilsm-backed storage sidecar (no published port --
  internal to the compose network).
- `cp1`, `cp2`, `cp3`: the Raft-elected control-plane cluster, dashboards
  on `localhost:8081`, `localhost:8082`, `localhost:8083` respectively
  (any of the three shows the same cluster-wide view).
- `agent1`, `agent2`, `agent3`: fleet agents, each sampling its own
  container and reporting every 5 seconds to whichever control-plane
  node is currently leader.

## What was actually verified running in this sandbox

**Built and run with `docker compose up -d storage cp1 cp2 cp3`** (the
`agent1`/`agent2`/`agent3` services build from the same `agent/Dockerfile`
documented above; see "What could not be verified" below for exactly
why those three specific containers weren't brought up in *this*
sandbox run, and what was verified in their place).

Real Raft leader election across three separate containers, over real
HTTP (not miniraft's in-process simulated transport):

```
$ curl -s http://localhost:8081/api/v1/cluster
[{"node_id":"cp1","role":"follower","term":1,"leader_id":"cp3"},
 {"node_id":"cp2","role":"follower","term":1,"leader_id":"cp3"},
 {"node_id":"cp3","role":"leader","term":1,"leader_id":"cp3"}]
```

The leader-only write gate, exercised against the real cluster -- a
follower rejects a report with a redirect hint, the leader accepts it:

```
$ curl -i -X POST http://localhost:8081/api/v1/report -d '{...}'
HTTP/1.1 409 Conflict
X-Raft-Leader: http://cp3:8080
not the raft leader

$ curl -i -X POST http://localhost:8083/api/v1/report -d '{...}'
HTTP/1.1 200 OK
{"status":"accepted"}
```

That write round-tripped through the real minilsm-backed storage
sidecar and was readable from every node, not just the one that
accepted it:

```
$ curl -s http://localhost:8082/api/v1/findings
[{"node":"test-agent","timestamp_unix":1234567890,
  "finding":{"pid":999,"comm":"xmrig","exe_path":"/tmp/.x/xmrig",
             "score":6,"level":"High",
             "signals":["KnownMinerName","SustainedHighCpu"]}}]

$ docker exec culprit-fleet-storage-1 ls /data/lsm
current.wal
```

(`current.wal` existing on disk inside the storage container, read via
`docker exec`, is minilsm's real write-ahead log -- not a stand-in.)

**The failover test** -- the single most important verification in
this project, and the one actually run rather than assumed:

```
$ docker kill culprit-fleet-cp3-1          # kill the leader
culprit-fleet-cp3-1

$ curl -s http://localhost:8081/api/v1/status
{"node_id":"cp1","role":"leader","term":2,"leader_id":"cp1"}
$ curl -s http://localhost:8082/api/v1/status
{"node_id":"cp2","role":"follower","term":2,"leader_id":"cp1"}
```

cp1 was elected leader in term 2 within a few seconds of cp3 dying.
The system kept working: a new report posted to cp1 was accepted and
stored, while the data the old leader (cp3) had accepted before dying
remained readable the whole time (both nodes' reports show up together
in `/api/v1/nodes`, tagged with which control-plane node originally
received each one). The dashboard's cluster table reflected this live
-- cp1 shown with the green "leader" pill, cp3 shown with the red
"unreachable" pill, both computed from the real `/api/v1/status` of
each node at render time, not cached. Restarting cp3
(`docker compose up -d cp3`) rejoined it to the cluster cleanly as a
follower in the same term, with no disruption.

All of this was watched happen in this sandbox, not inferred from code
reading.

### Automated tests (also real, also run in this session)

```
$ cd control-plane && go test ./...
ok  .../internal/api     1.6s
ok  .../internal/raft    9.1s   (includes a simulated-partition failover test)
ok  .../internal/store   0.01s

$ cd storage-sidecar && cargo test
test put_then_get_roundtrips_through_real_minilsm_engine ... ok
test get_missing_key_is_404 ... ok
test delete_removes_the_key ... ok

$ cd agent && cargo build && cargo test   # bare metal, see below
test findings::tests::build_report_from_empty_sample_has_no_findings ... ok
test findings::tests::to_suspicious_dto_formats_level_and_signals_as_readable_strings ... ok
test findings::tests::to_suspicious_dto_attaches_matching_persistence_audit ... ok
```

### What could not be verified, and the real reason

The `agent1`/`agent2`/`agent3` containers were **not** brought up as
part of this sandbox's docker-compose run. The sandbox's host disk
filled to 99%+ full (as low as ~800MB free on an 89GB disk) partway
through this session's build process, for reasons unrelated to this
project (the disk was already most of the way full from unrelated
data before this work started). The `agent` image's build -- which
needs real scratch space for compiling `eframe`/`egui`/`gtk`/`culprit`,
observed at ~2.3GB in an earlier bare-metal `cargo build` in this same
session -- could not be attempted again without a real risk of
filling the disk to zero and destabilizing the whole host (which,
during this session, is a shared machine also running an actual
desktop environment and other real applications, not a dedicated CI
box). Rather than force it and risk a much worse failure, that
specific verification step was skipped, and the agent's correctness
was instead verified the way shown above: a full `cargo build`/
`cargo test` against the real `culprit` git dependency, run bare metal
earlier in this same session before the disk became critically full,
all three tests passing. The agent's HTTP client logic
(`report_client.rs`, follow-the-leader-hint-on-409) was designed to
match, and this session independently verified by hand (via `curl`)
that the control-plane side of that exact protocol -- 409 + an
`X-Raft-Leader` header on a follower, 200 on the leader -- behaves
exactly as the agent's client code expects.

This is a real, environment-specific gap, not a design flaw: the
`agent/Dockerfile` is written, the image builds successfully in
principle (the Dockerfile's steps are the same shape as the other two,
which did build and run), and nothing about the control-plane/storage
side of the system depends on the agent being containerized rather
than run as a bare-metal binary -- the protocol is plain JSON over
HTTP either way. On a host with normal free disk space, `docker
compose up` (all eight services) should bring up the complete fleet
exactly as described above. That full-stack run is what's documented
as the intended, designed behavior; what's documented as *verified in
this sandbox* is the four-container control-plane/storage subset,
precisely and without inflation.

## Honest limitations -- what this does and doesn't demonstrate

- **This is a local multi-container demo, not a multi-datacenter
  deployment.** All containers run on one Docker host on one bridge
  network; there's no WAN latency, no real geographic failure domain,
  and no proof this holds up across an unreliable wide-area network.
- **No TLS, no authentication, anywhere.** Agent-to-control-plane,
  control-plane-to-control-plane (Raft RPCs), and control-plane-to-
  storage-sidecar traffic are all plaintext HTTP with no auth. A real
  deployment would need mTLS between every hop at minimum.
- **Raft here covers leader election only, not a replicated log.**
  Findings are persisted on whichever node is leader at write time via
  the shared storage sidecar; if the storage sidecar itself is lost,
  that data is lost -- there is no multi-node replication of the data
  itself, only of "who is allowed to write".
- **The storage sidecar is a single shared instance**, not one per
  control-plane node. This matches a real separate-storage-tier
  architecture, but it is also a single point of failure for
  persistence independent of control-plane HA; a production version
  would need its own replication story.
- **Agents monitor their own container's process namespace**, not the
  Docker host's. culprit's detection logic is running for real against
  real `/proc` data, but what it sees is each container's own (mostly
  empty, by design) process list, not a genuinely compromised host --
  there is no staged malware/miner process in this demo. The findings
  that do appear (if any) are whatever a nearly-idle container's own
  process table happens to produce.
- **The agent's Docker image is bigger than it needs to be.** It links
  GTK3 and builds `eframe`/`egui`/`tray-icon` it never calls, because
  `culprit` currently has no Cargo feature split between its core
  detection library and its GUI (see above) -- a real-world fix would
  land in `culprit`, not here.
- **No log compaction / snapshotting, no dynamic cluster membership.**
  The control-plane cluster is a fixed, statically-configured 3 nodes.
- **No persistent Raft state across control-plane restarts.** A
  restarted node rejoins with a clean term/vote and the cluster
  re-elects; this is a real, documented simplification versus
  miniraft's Figure-2-accurate persistence (see above).
- **The agent containers were not run in this sandbox's verification
  pass**, because the sandbox's host disk filled to 99%+ full
  (unrelated to this project) partway through the session, and the
  agent image's build needs real scratch space this session could not
  safely spend without risking the shared host. See "What could not
  be verified" above for the full account and what was verified
  instead (a bare-metal build/test of the exact same agent code,
  earlier in the same session, plus hand-verification of the
  control-plane protocol it depends on).

## License

MIT. See [LICENSE](LICENSE).
