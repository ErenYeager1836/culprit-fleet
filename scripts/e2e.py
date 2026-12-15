#!/usr/bin/env python3
"""
End-to-end check of the whole fleet, run as plain processes on one host:
the minilsm storage sidecar, a 3-node control plane and 3 agents.

It checks, in order:
  1. exactly one leader is elected and every node agrees on it
  2. all three agents' reports are accepted and readable from every node
  3. a follower answers POST /api/v1/report with 409 + X-Raft-Leader
  4. after the leader is killed (SIGKILL), a new leader is elected in a
     higher term, agents keep reporting through it, and data accepted
     before the failover is still readable
  5. the killed node rejoins as a follower of the new leader

Usage (binaries built beforehand, see the CI job):
  scripts/e2e.py --cp control-plane/cp --sidecar storage-sidecar/target/release/storage-sidecar \
                 --agent agent/target/release/culprit-fleet-agent
Exits non-zero on the first failed check and prints the process logs.
"""

import argparse
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

CP_PORTS = {"cp1": 18081, "cp2": 18082, "cp3": 18083}
SIDECAR = "127.0.0.1:17070"
AGENTS = ["agent1", "agent2", "agent3"]


def url(node, path):
    return f"http://127.0.0.1:{CP_PORTS[node]}{path}"


def get_json(node, path, timeout=2):
    with urllib.request.urlopen(url(node, path), timeout=timeout) as r:
        return json.loads(r.read())


def wait_for(what, check, timeout):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            value = check()
            if value:
                return value
        except (OSError, ValueError, urllib.error.URLError) as e:
            last = e
        time.sleep(0.25)
    raise AssertionError(f"timed out after {timeout}s waiting for {what} (last error: {last})")


class Fleet:
    def __init__(self, args, workdir):
        self.args = args
        self.workdir = workdir
        self.procs = {}

    def start(self, name, cmd, env):
        log = open(os.path.join(self.workdir, f"{name}.log"), "w")
        full_env = dict(os.environ, **env)
        self.procs[name] = subprocess.Popen(cmd, env=full_env, stdout=log, stderr=subprocess.STDOUT)

    def start_cp(self, node):
        peers = ",".join(f"{n}=http://127.0.0.1:{p}" for n, p in CP_PORTS.items())
        self.start(node, [self.args.cp], {
            "NODE_ID": node,
            "HTTP_ADDR": f"127.0.0.1:{CP_PORTS[node]}",
            "PEERS": peers,
            "STORAGE_BACKEND": "lsm-sidecar",
            "STORAGE_SIDECAR_URL": f"http://{SIDECAR}",
        })

    def kill(self, name):
        p = self.procs.pop(name)
        p.send_signal(signal.SIGKILL)
        p.wait()

    def stop_all(self):
        for name in list(self.procs):
            self.kill(name)

    def dump_logs(self):
        for f in sorted(os.listdir(self.workdir)):
            if f.endswith(".log"):
                print(f"----- {f} (last 30 lines) -----")
                with open(os.path.join(self.workdir, f)) as fh:
                    print("".join(fh.readlines()[-30:]))


def leader_view(nodes):
    """(leader, term) if every reachable node in `nodes` agrees on one leader."""
    states = [get_json(n, "/api/v1/status") for n in nodes]
    leaders = {s["leader_id"] for s in states}
    terms = {s["term"] for s in states}
    roles = sorted(s["role"] for s in states)
    if len(leaders) == 1 and "" not in leaders and len(terms) == 1 and roles.count("leader") == 1:
        return leaders.pop(), terms.pop()
    return None


def nodes_seen(cp):
    return {n["node"]: n for n in get_json(cp, "/api/v1/nodes")}


def step(msg):
    print(f"[e2e] {msg}", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--cp", required=True)
    ap.add_argument("--sidecar", required=True)
    ap.add_argument("--agent", required=True)
    args = ap.parse_args()

    workdir = tempfile.mkdtemp(prefix="culprit-fleet-e2e-")
    fleet = Fleet(args, workdir)
    ok = False
    try:
        fleet.start("storage", [args.sidecar], {
            "STORAGE_DATA_DIR": os.path.join(workdir, "lsm"),
            "STORAGE_HTTP_ADDR": SIDECAR,
        })
        for node in CP_PORTS:
            fleet.start_cp(node)

        leader, term = wait_for("a leader all three nodes agree on", lambda: leader_view(list(CP_PORTS)), 20)
        step(f"1. leader elected: {leader} (term {term}), all nodes agree")

        cp_urls = ",".join(f"http://127.0.0.1:{p}" for p in CP_PORTS.values())
        for a in AGENTS:
            fleet.start(a, [args.agent], {
                "AGENT_NODE_NAME": a,
                "SAMPLE_INTERVAL_SECS": "1",
                "CONTROL_PLANE_URLS": cp_urls,
            })
        for cp in CP_PORTS:
            wait_for(f"all agents visible on {cp}", lambda: set(AGENTS) <= set(nodes_seen(cp)), 30)
        seen = nodes_seen(leader)
        step("2. reports from " + ", ".join(
            f"{a} ({seen[a]['last_report']['process_count']} processes)" for a in AGENTS
        ) + " readable on cp1, cp2 and cp3")

        follower = next(n for n in CP_PORTS if n != leader)
        req = urllib.request.Request(url(follower, "/api/v1/report"), data=b"{}", method="POST",
                                     headers={"Content-Type": "application/json"})
        try:
            urllib.request.urlopen(req, timeout=2)
            raise AssertionError("follower accepted a write")
        except urllib.error.HTTPError as e:
            assert e.code == 409, e.code
            hint = e.headers.get("X-Raft-Leader")
            assert hint == f"http://127.0.0.1:{CP_PORTS[leader]}", hint
        step(f"3. follower {follower} rejects writes: 409, X-Raft-Leader: {hint}")

        before = {a: seen[a]["last_seen_unix"] for a in AGENTS}
        fleet.kill(leader)
        survivors = [n for n in CP_PORTS if n != leader]
        t0 = time.monotonic()
        new_leader, new_term = wait_for(
            "a new leader among the survivors",
            lambda: (v := leader_view(survivors)) and v[1] > term and v, 20)
        took = time.monotonic() - t0
        step(f"4. killed {leader}; {new_leader} elected in term {new_term} after {took:.1f}s")

        def reports_resumed():
            now = nodes_seen(new_leader)
            return all(now[a]["last_seen_unix"] > before[a] + 1 for a in AGENTS) and now
        after = wait_for("agents to report through the new leader", reports_resumed, 30)
        by = sorted({after[a]["received_by_node_id"] for a in AGENTS})
        step(f"   agents kept reporting; latest reports accepted by {', '.join(by)}")
        assert by == [new_leader], by

        fleet.start_cp(leader)
        wait_for(f"{leader} to rejoin as a follower of {new_leader}",
                 lambda: (v := leader_view(list(CP_PORTS))) and v[0] == new_leader and v, 20)
        st = get_json(leader, "/api/v1/status")
        step(f"5. restarted {leader}: role={st['role']}, term={st['term']}, leader={st['leader_id']}")
        ok = True
        step("PASS")
    except AssertionError as e:
        print(f"[e2e] FAIL: {e}", flush=True)
    finally:
        fleet.stop_all()
        if not ok:
            fleet.dump_logs()
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
