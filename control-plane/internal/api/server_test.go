package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ErenYeager1836/culprit-fleet/control-plane/internal/metrics"
	"github.com/ErenYeager1836/culprit-fleet/control-plane/internal/model"
	"github.com/ErenYeager1836/culprit-fleet/control-plane/internal/raft"
	"github.com/ErenYeager1836/culprit-fleet/control-plane/internal/store"
)

// noopTransport never actually sends anything -- these tests drive
// raft.Node's RequestVote/AppendEntries handlers directly to force a
// specific role, so no real election needs to run.
type noopTransport struct{}

func (noopTransport) SendRequestVote(string, *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	return nil, nil
}
func (noopTransport) SendAppendEntries(string, *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	return nil, nil
}

func newTestServer(t *testing.T) (*Server, *raft.Node) {
	t.Helper()
	node := raft.NewNode("cp1", []string{"cp1", "cp2"}, noopTransport{}, nil)
	s := &Server{
		SelfID:    "cp1",
		Node:      node,
		Store:     store.NewMemStore(),
		Metrics:   metrics.NewRegistry(),
		PeerAddrs: map[string]string{"cp1": "http://cp1:8080", "cp2": "http://cp2:8080"},
		PeerList:  []string{"cp2"},
	}
	return s, node
}

// forceFollower drives the node to Follower in a known term via the
// AppendEntries handler, without starting the real election ticker.
func forceFollower(n *raft.Node, leaderID string, term int) {
	var reply raft.AppendEntriesReply
	n.AppendEntries(&raft.AppendEntriesArgs{Term: term, LeaderID: leaderID}, &reply)
}

// forceLeader drives the node to Leader by winning a one-node "election"
// against a peer that will never actually reply (fine -- majority of 2
// in a 2-node test cluster is 2, so we need the real vote-count path;
// instead we exploit that RequestVote applied to oneself isn't how
// leadership works here, so we use the exported testing seam: a
// 1-node cluster where the node IS the whole cluster).
func forceLeaderInSingleNodeCluster(t *testing.T) (*Server, *raft.Node) {
	t.Helper()
	node := raft.NewNode("cp1", []string{"cp1"}, noopTransport{}, nil)
	node.Start()
	t.Cleanup(node.Stop)
	deadline := time.Now().Add(10 * time.Second)
	for !node.IsLeader() {
		if time.Now().After(deadline) {
			t.Fatal("single-node cluster never elected itself leader")
		}
		time.Sleep(20 * time.Millisecond)
	}
	s := &Server{
		SelfID:    "cp1",
		Node:      node,
		Store:     store.NewMemStore(),
		Metrics:   metrics.NewRegistry(),
		PeerAddrs: map[string]string{"cp1": "http://cp1:8080"},
	}
	return s, node
}

func TestFollowerRejectsReportWithLeaderHint(t *testing.T) {
	s, node := newTestServer(t)
	forceFollower(node, "cp2", 1)

	report := model.FleetReport{Node: "agent-1"}
	body, _ := json.Marshal(report)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/report", bytes.NewReader(body))
	rec := httptest.NewRecorder()

	s.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409, got %d", rec.Code)
	}
	if got := rec.Header().Get("X-Raft-Leader"); got != "http://cp2:8080" {
		t.Errorf("expected X-Raft-Leader=http://cp2:8080, got %q", got)
	}
}

func TestLeaderAcceptsReportAndStoresIt(t *testing.T) {
	s, _ := forceLeaderInSingleNodeCluster(t)

	report := model.FleetReport{
		Node: "agent-1",
		Suspicious: []model.SuspiciousFinding{
			{Pid: 1, Comm: "xmrig", Score: 5, Level: "High"},
		},
	}
	body, _ := json.Marshal(report)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/report", bytes.NewReader(body))
	rec := httptest.NewRecorder()

	s.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	nodes, err := s.Store.ListNodes()
	if err != nil {
		t.Fatalf("ListNodes: %v", err)
	}
	if len(nodes) != 1 || nodes[0].Node != "agent-1" {
		t.Fatalf("expected the report to be stored, got %+v", nodes)
	}
}

func TestStatusEndpointReflectsLocalRole(t *testing.T) {
	s, node := newTestServer(t)
	forceFollower(node, "cp2", 3)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/status", nil)
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	var st StatusResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &st); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if st.Role != "follower" || st.Term != 3 || st.LeaderID != "cp2" {
		t.Errorf("unexpected status: %+v", st)
	}
}
