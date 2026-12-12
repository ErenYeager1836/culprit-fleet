// Package api wires the control plane's Raft RPC endpoints, the
// agent-report ingestion endpoint (leader-only writes), read-only
// fleet/status APIs, the Prometheus metrics endpoint, and the
// server-rendered dashboard into one net/http.Handler.
package api

import (
	"encoding/json"
	"io"
	"log"
	"net/http"
	"strconv"
	"time"

	"github.com/ErenYeager1836/culprit-fleet/control-plane/internal/metrics"
	"github.com/ErenYeager1836/culprit-fleet/control-plane/internal/model"
	"github.com/ErenYeager1836/culprit-fleet/control-plane/internal/raft"
	"github.com/ErenYeager1836/culprit-fleet/control-plane/internal/store"
)

type Server struct {
	SelfID    string
	Node      *raft.Node
	Store     store.Store
	Metrics   *metrics.Registry
	PeerAddrs map[string]string // node id -> base URL, including self
	PeerList  []string          // ids of OTHER control-plane nodes, for cluster-status fan-out
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.HandleFunc("/raft/request_vote", s.handleRequestVote)
	mux.HandleFunc("/raft/append_entries", s.handleAppendEntries)
	mux.HandleFunc("/api/v1/report", s.handleReport)
	mux.HandleFunc("/api/v1/nodes", s.handleListNodes)
	mux.HandleFunc("/api/v1/findings", s.handleListFindings)
	mux.HandleFunc("/api/v1/status", s.handleLocalStatus)
	mux.HandleFunc("/api/v1/cluster", s.handleClusterStatus)
	mux.HandleFunc("/metrics", s.handleMetrics)
	mux.HandleFunc("/", s.handleDashboard)
	return mux
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (s *Server) handleRequestVote(w http.ResponseWriter, r *http.Request) {
	var args raft.RequestVoteArgs
	if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	var reply raft.RequestVoteReply
	s.Node.RequestVote(&args, &reply)
	writeJSON(w, http.StatusOK, reply)
}

func (s *Server) handleAppendEntries(w http.ResponseWriter, r *http.Request) {
	var args raft.AppendEntriesArgs
	if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	var reply raft.AppendEntriesReply
	s.Node.AppendEntries(&args, &reply)
	writeJSON(w, http.StatusOK, reply)
}

// handleReport is the agent-facing write path. Only the current Raft
// leader accepts it; a follower answers 409 with an X-Raft-Leader
// header naming the leader's base URL (if known), which is the real
// distributed-systems correctness property this project demonstrates --
// not just "any replica can take a write", but "writes are only valid
// through the elected leader".
func (s *Server) handleReport(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	state := s.Node.GetState()
	if state.Role != raft.Leader {
		if leaderAddr, ok := s.PeerAddrs[state.LeaderID]; ok && state.LeaderID != "" {
			w.Header().Set("X-Raft-Leader", leaderAddr)
		}
		if s.Metrics != nil {
			s.Metrics.IncReportsRejected()
		}
		http.Error(w, "not the raft leader", http.StatusConflict)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "bad body", http.StatusBadRequest)
		return
	}
	var report model.FleetReport
	if err := json.Unmarshal(body, &report); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}

	if err := s.Store.SaveReport(report, s.SelfID); err != nil {
		log.Printf("[api] failed to save report from %s: %v", report.Node, err)
		http.Error(w, "storage error", http.StatusInternalServerError)
		return
	}

	if s.Metrics != nil {
		s.Metrics.AddFindings(len(report.Suspicious))
		s.Metrics.IncReportsAccepted()
		if nodes, err := s.Store.ListNodes(); err == nil {
			s.Metrics.SetNodeCount(len(nodes))
		}
	}

	writeJSON(w, http.StatusOK, map[string]string{"status": "accepted"})
}

func (s *Server) handleListNodes(w http.ResponseWriter, r *http.Request) {
	nodes, err := s.Store.ListNodes()
	if err != nil {
		http.Error(w, "storage error", http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, nodes)
}

func (s *Server) handleListFindings(w http.ResponseWriter, r *http.Request) {
	limit := 100
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			limit = n
		}
	}
	findings, err := s.Store.ListFindings(limit)
	if err != nil {
		http.Error(w, "storage error", http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, findings)
}

type StatusResponse struct {
	NodeID   string `json:"node_id"`
	Role     string `json:"role"`
	Term     int    `json:"term"`
	LeaderID string `json:"leader_id"`
}

func (s *Server) localStatus() StatusResponse {
	state := s.Node.GetState()
	return StatusResponse{
		NodeID:   s.SelfID,
		Role:     state.Role.String(),
		Term:     state.Term,
		LeaderID: state.LeaderID,
	}
}

func (s *Server) handleLocalStatus(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.localStatus())
}

// handleClusterStatus fans out to every known peer's /api/v1/status so
// the dashboard can show a real per-node role table, not just this
// node's own view. Best-effort: an unreachable peer is reported with
// role "unreachable" rather than failing the whole request.
func (s *Server) handleClusterStatus(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.fetchClusterStatus())
}

func (s *Server) fetchClusterStatus() []StatusResponse {
	out := []StatusResponse{s.localStatus()}
	client := &http.Client{Timeout: 1500 * time.Millisecond}
	for _, peerID := range s.PeerList {
		addr, ok := s.PeerAddrs[peerID]
		if !ok {
			continue
		}
		resp, err := client.Get(addr + "/api/v1/status")
		if err != nil {
			out = append(out, StatusResponse{NodeID: peerID, Role: "unreachable"})
			continue
		}
		var st StatusResponse
		if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
			out = append(out, StatusResponse{NodeID: peerID, Role: "unreachable"})
			resp.Body.Close()
			continue
		}
		resp.Body.Close()
		out = append(out, st)
	}
	return out
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_, _ = w.Write([]byte(s.Metrics.Render(s.SelfID)))
}

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
