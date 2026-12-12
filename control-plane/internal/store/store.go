// Package store defines the persistence abstraction for fleet findings
// and provides two implementations: an in-memory one (default, used
// automatically if no LSM sidecar is configured) and one backed by
// minilsm via the storage-sidecar HTTP service (see storage-sidecar/).
package store

import "github.com/ErenYeager1836/culprit-fleet/control-plane/internal/model"

// Store is the persistence boundary: receiving a fresh report from a
// fleet agent, and answering the dashboard/API's read queries.
type Store interface {
	SaveReport(report model.FleetReport, receivedByNodeID string) error
	ListNodes() ([]model.NodeStatus, error)
	ListFindings(limit int) ([]model.FindingRecord, error)
}

const MaxFindingsRetained = 500
