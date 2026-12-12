package raft

import (
	"testing"
	"time"
)

func setupCluster(t *testing.T, ids []string) (*fakeTransport, map[string]*Node) {
	t.Helper()
	transport := newFakeTransport()
	nodes := make(map[string]*Node)
	for _, id := range ids {
		n := NewNode(id, ids, transport.forNode(id), nil)
		nodes[id] = n
		transport.register(id, n)
	}
	for _, n := range nodes {
		n.Start()
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			n.Stop()
		}
	})
	return transport, nodes
}

func countLeaders(nodes map[string]*Node) (leaders []string, maxTerm int) {
	for id, n := range nodes {
		s := n.GetState()
		if s.Role == Leader {
			leaders = append(leaders, id)
		}
		if s.Term > maxTerm {
			maxTerm = s.Term
		}
	}
	return
}

func waitForSingleLeader(t *testing.T, nodes map[string]*Node, timeout time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		leaders, _ := countLeaders(nodes)
		if len(leaders) == 1 {
			return leaders[0]
		}
		if len(leaders) > 1 {
			t.Fatalf("more than one leader observed: %v", leaders)
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("no leader elected within %s", timeout)
	return ""
}

func TestThreeNodeClusterElectsExactlyOneLeader(t *testing.T) {
	_, nodes := setupCluster(t, []string{"a", "b", "c"})
	leader := waitForSingleLeader(t, nodes, 10*time.Second)
	if leader == "" {
		t.Fatal("expected a leader")
	}

	// Give the cluster a bit more time and confirm it stays stable (no
	// spurious re-elections from the heartbeat keeping followers happy).
	time.Sleep(1 * time.Second)
	leaders, _ := countLeaders(nodes)
	if len(leaders) != 1 || leaders[0] != leader {
		t.Fatalf("leadership changed unexpectedly: now %v, was %s", leaders, leader)
	}
}

func TestFollowersRecognizeLeaderID(t *testing.T) {
	_, nodes := setupCluster(t, []string{"a", "b", "c"})
	leader := waitForSingleLeader(t, nodes, 10*time.Second)
	time.Sleep(600 * time.Millisecond) // let a heartbeat round land on followers

	for id, n := range nodes {
		s := n.GetState()
		if s.LeaderID != leader {
			t.Errorf("node %s has leaderID=%q, want %q", id, s.LeaderID, leader)
		}
	}
}

func TestNewLeaderElectedAfterLeaderPartitioned(t *testing.T) {
	transport, nodes := setupCluster(t, []string{"a", "b", "c"})
	firstLeader := waitForSingleLeader(t, nodes, 10*time.Second)

	// Simulate killing/partitioning the leader -- it can no longer send
	// or receive RPCs, so its heartbeats stop reaching followers and
	// its own election timer (now moot) no longer matters.
	transport.partition(firstLeader, true)

	deadline := time.Now().Add(15 * time.Second)
	var newLeader string
	for time.Now().Before(deadline) {
		for id, n := range nodes {
			if id == firstLeader {
				continue
			}
			if n.GetState().Role == Leader {
				newLeader = id
			}
		}
		if newLeader != "" {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	if newLeader == "" {
		t.Fatal("no new leader elected after old leader was partitioned")
	}
	if newLeader == firstLeader {
		t.Fatal("expected a different node to become leader")
	}

	oldState := nodes[firstLeader].GetState()
	newState := nodes[newLeader].GetState()
	if newState.Term <= oldState.Term {
		t.Errorf("expected new leader's term (%d) to exceed old leader's last known term (%d)", newState.Term, oldState.Term)
	}
}

func TestVoteIsGrantedAtMostOncePerTerm(t *testing.T) {
	transport := newFakeTransport()
	voter := NewNode("voter", []string{"voter", "a", "b"}, transport.forNode("voter"), nil)
	transport.register("voter", voter)

	var r1, r2 RequestVoteReply
	voter.RequestVote(&RequestVoteArgs{Term: 1, CandidateID: "a"}, &r1)
	voter.RequestVote(&RequestVoteArgs{Term: 1, CandidateID: "b"}, &r2)

	if !r1.VoteGranted {
		t.Fatal("expected first vote in term 1 to be granted")
	}
	if r2.VoteGranted {
		t.Fatal("expected second vote request in the same term to be denied")
	}
}

func TestHigherTermAlwaysConvertsToFollower(t *testing.T) {
	transport := newFakeTransport()
	n := NewNode("x", []string{"x", "y"}, transport.forNode("x"), nil)
	transport.register("x", n)

	n.mu.Lock()
	n.role = Leader
	n.currentTerm = 5
	n.mu.Unlock()

	var reply AppendEntriesReply
	n.AppendEntries(&AppendEntriesArgs{Term: 9, LeaderID: "y"}, &reply)

	state := n.GetState()
	if state.Role != Follower {
		t.Errorf("expected node to step down to follower, got %s", state.Role)
	}
	if state.Term != 9 {
		t.Errorf("expected term to advance to 9, got %d", state.Term)
	}
	if state.LeaderID != "y" {
		t.Errorf("expected leaderID to become y, got %q", state.LeaderID)
	}
	if !reply.Success {
		t.Error("expected AppendEntries to succeed once term caught up")
	}
}
