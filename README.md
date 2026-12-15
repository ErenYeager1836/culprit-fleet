# culprit-fleet

A distributed fleet security-monitoring platform: lightweight agents
(reusing [`culprit`](https://github.com/ErenYeager1836/culprit)'s real
detection engine) report structured findings to a Raft-elected,
highly-available control-plane cluster, which persists them through a
[`minilsm`](https://github.com/ErenYeager1836/minilsm)-backed storage
sidecar and serves a live dashboard and Prometheus metrics.

This project composes three separately tested repositories
([`culprit`](https://github.com/ErenYeager1836/culprit),
[`miniraft`](https://github.com/ErenYeager1836/miniraft),
[`minilsm`](https://github.com/ErenYeager1836/minilsm)) into one
deployable system. Each component has its own test suite; the tests here
cover the composition: leader election over a real network, the
leader-only write path, persistence through the sidecar, and failover
with live agents (see [Verification](#verification)).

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

## How the component projects are reused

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

Depending on `culprit` as a library has one cost. Its `lib.rs` always
includes the `gui` module on Linux, which pulls in `tray-icon` with the
`gtk` feature, the `gtk` crate, and `eframe`/`egui`. `culprit`'s
`Cargo.toml` has no `[features]` section, so a downstream crate cannot
opt out of the GUI dependencies. The agent therefore needs GTK3 headers
to build (`libgtk-3-dev`, see `agent/Dockerfile` and
`.github/workflows/ci.yml`) and links `libgtk-3.so` at runtime even
though it never calls GUI code.

The fix belongs in `culprit`: a default-on `gui` feature, so the agent
could use `culprit = { git = "...", default-features = false }`.

### `miniraft` -- leader election over HTTP

The control plane does not run `miniraft`'s `raft.Make()` directly.
`miniraft/raft/network.go`'s `Network` is an in-process simulated
transport: its handler map holds the other servers' `*Raft` values in
the same process, and `Raft.Make()` calls `SendRequestVote` /
`SendAppendEntries` on that concrete type. There is no transport
interface to swap for a network one without changing `miniraft`.

`control-plane/internal/raft/raft.go` is therefore a smaller
reimplementation of miniraft's election and heartbeat algorithm (the
same term/role state machine, randomized election timeouts, at most one
vote per term, higher term always wins) on a `net/http` transport
(`transport_http.go`). It is deliberately narrower than miniraft:

- No replicated log, no commit index, no entries in `AppendEntries`.
  The cluster only needs agreement on which node may accept writes, not
  an ordered command log.
- No persistent term/vote storage. A restarted node rejoins and the
  cluster re-elects if needed.

The tests in `control-plane/internal/raft/raft_test.go` check the same
safety rules miniraft tests for its larger scope: one leader per term,
at most one vote per term, a higher term forces a step-down, and a new
leader is elected after the old one is partitioned.

### `minilsm` -- persistence across a language boundary

The control plane is Go and `minilsm` is a Rust library with no C ABI,
so `storage-sidecar/` is a small Rust binary that depends on it:

```toml
minilsm = { git = "https://github.com/ErenYeager1836/minilsm" }
```

and exposes `LsmEngine::get`/`put`/`delete` as `PUT/GET/DELETE
/kv/<key>`. The control plane's `LsmStore`
(`control-plane/internal/store/lsmstore.go`) talks to it like any other
backing service. `storage-sidecar/tests/http_test.rs` round-trips
through a real `minilsm::LsmEngine` on disk.

The sidecar was written against minilsm 0.1, which had no range scan,
so `LsmStore` keeps small JSON index values (`nodeindex`,
`findingindex`) that list the other keys. minilsm 0.2 added `scan()`;
switching the sidecar to a prefix scan would remove the index keys.

If `STORAGE_BACKEND` isn't `lsm-sidecar`, the control plane uses
`MemStore`, an in-process map. The Go unit tests
(`internal/store/memstore_test.go`) use it so they don't need the Rust
sidecar.

## Running it locally

### With Docker Compose

```sh
docker compose build
docker compose up
```

This starts:

- `storage`: the minilsm storage sidecar (internal to the compose
  network, no published port).
- `cp1`, `cp2`, `cp3`: the control-plane cluster, with dashboards on
  `localhost:8081`, `localhost:8082` and `localhost:8083`. Any node shows
  the same cluster-wide view.
- `agent1`, `agent2`, `agent3`: agents that sample their own container
  and report every 5 seconds to the current leader.

### Without Docker

`scripts/e2e.py` runs the same topology as local processes (one sidecar,
three control-plane nodes, three agents) and checks it end to end:

```sh
(cd storage-sidecar && cargo build --release)
(cd agent && cargo build --release)          # needs libgtk-3-dev
(cd control-plane && go build -o ../cp ./cmd/control-plane)
python3 scripts/e2e.py --cp ./cp \
  --sidecar storage-sidecar/target/release/culprit-fleet-storage-sidecar \
  --agent agent/target/release/culprit-fleet-agent
```

## Verification

`scripts/e2e.py` runs in CI on every push (the `e2e` job). It checks, in
order:

1. The three control-plane nodes elect one leader and agree on it.
2. Reports from all three agents are readable from every node, which
   means they went through the leader and the minilsm sidecar.
3. A follower rejects `POST /api/v1/report` with `409` and an
   `X-Raft-Leader` header naming the leader.
4. Killing the leader elects a new one in a higher term, and the agents
   follow the redirect: their next reports are accepted by the new
   leader.
5. The killed node, restarted, rejoins as a follower of the new leader.

Output of a local run:

```text
[e2e] 1. leader elected: cp3 (term 1), all nodes agree
[e2e] 2. reports from agent1 (96 processes), agent2 (96 processes), agent3 (96 processes) readable on cp1, cp2 and cp3
[e2e] 3. follower cp1 rejects writes: 409, X-Raft-Leader: http://127.0.0.1:18083
[e2e] 4. killed cp3; cp1 elected in term 2 after 3.0s
[e2e]    agents kept reporting; latest reports accepted by cp1
[e2e] 5. restarted cp3: role=follower, term=2, leader=cp1
[e2e] PASS
```

Unit tests:

```text
$ cd control-plane && go test ./...
ok  .../internal/api
ok  .../internal/raft      (includes a simulated-partition failover test)
ok  .../internal/store

$ cd storage-sidecar && cargo test
test put_then_get_roundtrips_through_real_minilsm_engine ... ok
test get_missing_key_is_404 ... ok
test delete_removes_the_key ... ok

$ cd agent && cargo test
test findings::tests::build_report_from_empty_sample_has_no_findings ... ok
test findings::tests::to_suspicious_dto_formats_level_and_signals_as_readable_strings ... ok
test findings::tests::to_suspicious_dto_attaches_matching_persistence_audit ... ok
```

## Limitations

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
  Docker host's. culprit's detection logic runs against
  real `/proc` data, but what it sees is each container's own (mostly
  empty, by design) process list, not a genuinely compromised host --
  there is no staged malware/miner process in this demo. The findings
  that do appear (if any) are whatever a nearly-idle container's own
  process table happens to produce.
- **The agent's Docker image is bigger than it needs to be.** It links
  GTK3 and builds `eframe`/`egui`/`tray-icon` it never calls, because
  `culprit` currently has no Cargo feature split between its core
  detection library and its GUI (see above) -- the fix would
  land in `culprit`, not here.
- **No log compaction / snapshotting, no dynamic cluster membership.**
  The control-plane cluster is a fixed, statically-configured 3 nodes.
- **No persistent Raft state across control-plane restarts.** A
  restarted node rejoins with a clean term/vote and the cluster
  re-elects; this is a simplification compared with
  miniraft's Figure-2-accurate persistence (see above).

## License

MIT. See [LICENSE](LICENSE).