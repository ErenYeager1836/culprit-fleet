// Package metrics exposes fleet-level Prometheus metrics in the same
// plain-text-exposition style as culprit's own promexport.rs/serve.rs
// (no client library dependency there either -- hand-rolled exposition
// format, since the metric set is small and fixed).
package metrics

import (
	"fmt"
	"sync"
	"sync/atomic"
)

type Registry struct {
	mu                sync.Mutex
	nodeCount         int64
	findingsTotal     int64
	leaderElections   int64
	reportsAccepted   int64
	reportsRejected   int64
	currentRole       string
	currentTerm       int64
}

func NewRegistry() *Registry {
	return &Registry{currentRole: "follower"}
}

func (r *Registry) SetNodeCount(n int) {
	atomic.StoreInt64(&r.nodeCount, int64(n))
}

func (r *Registry) AddFindings(n int) {
	atomic.AddInt64(&r.findingsTotal, int64(n))
}

func (r *Registry) IncLeaderElections() {
	atomic.AddInt64(&r.leaderElections, 1)
}

func (r *Registry) IncReportsAccepted() {
	atomic.AddInt64(&r.reportsAccepted, 1)
}

func (r *Registry) IncReportsRejected() {
	atomic.AddInt64(&r.reportsRejected, 1)
}

func (r *Registry) SetRaftState(role string, term int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.currentRole = role
	r.currentTerm = term
}

// Render produces the Prometheus text exposition format body for
// GET /metrics.
func (r *Registry) Render(nodeID string) string {
	r.mu.Lock()
	role := r.currentRole
	term := r.currentTerm
	r.mu.Unlock()

	roleValue := 0
	if role == "leader" {
		roleValue = 1
	}

	return fmt.Sprintf(`# HELP culprit_fleet_node_count Number of distinct fleet agent nodes that have ever reported in.
# TYPE culprit_fleet_node_count gauge
culprit_fleet_node_count{control_plane_node="%s"} %d
# HELP culprit_fleet_findings_total Total suspicious findings received across the fleet.
# TYPE culprit_fleet_findings_total counter
culprit_fleet_findings_total{control_plane_node="%s"} %d
# HELP culprit_fleet_leader_elections_total Number of times this control-plane node observed a new Raft leader.
# TYPE culprit_fleet_leader_elections_total counter
culprit_fleet_leader_elections_total{control_plane_node="%s"} %d
# HELP culprit_fleet_reports_accepted_total Agent reports this node accepted (i.e. was leader for).
# TYPE culprit_fleet_reports_accepted_total counter
culprit_fleet_reports_accepted_total{control_plane_node="%s"} %d
# HELP culprit_fleet_reports_rejected_total Agent reports this node rejected because it was not the Raft leader.
# TYPE culprit_fleet_reports_rejected_total counter
culprit_fleet_reports_rejected_total{control_plane_node="%s"} %d
# HELP culprit_fleet_is_raft_leader Whether this control-plane node currently believes it is the Raft leader.
# TYPE culprit_fleet_is_raft_leader gauge
culprit_fleet_is_raft_leader{control_plane_node="%s"} %d
# HELP culprit_fleet_raft_term Current Raft term as observed by this control-plane node.
# TYPE culprit_fleet_raft_term gauge
culprit_fleet_raft_term{control_plane_node="%s"} %d
`,
		nodeID, atomic.LoadInt64(&r.nodeCount),
		nodeID, atomic.LoadInt64(&r.findingsTotal),
		nodeID, atomic.LoadInt64(&r.leaderElections),
		nodeID, atomic.LoadInt64(&r.reportsAccepted),
		nodeID, atomic.LoadInt64(&r.reportsRejected),
		nodeID, roleValue,
		nodeID, term,
	)
}
