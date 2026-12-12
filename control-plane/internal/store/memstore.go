package store

import (
	"sort"
	"sync"

	"github.com/ErenYeager1836/culprit-fleet/control-plane/internal/model"
)

// MemStore is a simple in-process store. It is the fallback used when
// no LSM storage sidecar is configured -- see the repository README's
// honesty section on exactly when this is used instead of LsmStore.
type MemStore struct {
	mu        sync.Mutex
	nodes     map[string]model.NodeStatus
	findings  []model.FindingRecord // append-only ring, oldest trimmed first
}

func NewMemStore() *MemStore {
	return &MemStore{nodes: make(map[string]model.NodeStatus)}
}

func (m *MemStore) SaveReport(report model.FleetReport, receivedByNodeID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.nodes[report.Node] = model.NodeStatus{
		Node:         report.Node,
		LastSeenUnix: report.TimestampUnix,
		ReceivedByID: receivedByNodeID,
		LastReport:   report,
	}

	for _, f := range report.Suspicious {
		m.findings = append(m.findings, model.FindingRecord{
			Node:          report.Node,
			TimestampUnix: report.TimestampUnix,
			Finding:       f,
		})
	}
	if len(m.findings) > MaxFindingsRetained {
		m.findings = m.findings[len(m.findings)-MaxFindingsRetained:]
	}
	return nil
}

func (m *MemStore) ListNodes() ([]model.NodeStatus, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]model.NodeStatus, 0, len(m.nodes))
	for _, n := range m.nodes {
		out = append(out, n)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Node < out[j].Node })
	return out, nil
}

func (m *MemStore) ListFindings(limit int) ([]model.FindingRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := len(m.findings)
	if limit > 0 && limit < n {
		n = limit
	}
	out := make([]model.FindingRecord, n)
	// Most recent first.
	for i := 0; i < n; i++ {
		out[i] = m.findings[len(m.findings)-1-i]
	}
	return out, nil
}

var _ Store = (*MemStore)(nil)
