// Package model defines the JSON wire format shared with the Rust
// agent (see agent/src/findings.rs) and the data this control plane
// stores and serves on the dashboard/API.
package model

// PersistenceRef mirrors agent/src/findings.rs's PersistenceRefDto.
type PersistenceRef struct {
	Kind       string `json:"kind"`
	SourceFile string `json:"source_file"`
	Command    string `json:"command"`
}

// SuspiciousFinding mirrors agent/src/findings.rs's SuspiciousFindingDto.
type SuspiciousFinding struct {
	Pid         int              `json:"pid"`
	Comm        string           `json:"comm"`
	ExePath     *string          `json:"exe_path"`
	Score       uint32           `json:"score"`
	Level       string           `json:"level"`
	Signals     []string         `json:"signals"`
	Persistence []PersistenceRef `json:"persistence"`
}

// TopProcess mirrors agent/src/findings.rs's TopProcessDto.
type TopProcess struct {
	Pid        int      `json:"pid"`
	Comm       string   `json:"comm"`
	CpuPercent *float64 `json:"cpu_percent"`
	VmRssKb    *uint64  `json:"vm_rss_kb"`
}

// FleetReport mirrors agent/src/findings.rs's FleetReport -- the exact
// JSON body the agent POSTs to /api/v1/report.
type FleetReport struct {
	SchemaVersion uint32              `json:"schema_version"`
	Node          string              `json:"node"`
	Platform      string              `json:"platform"`
	TimestampUnix uint64              `json:"timestamp_unix"`
	ProcessCount  int                 `json:"process_count"`
	BlockedCount  int                 `json:"blocked_count"`
	Suspicious    []SuspiciousFinding `json:"suspicious"`
	TopCpu        []TopProcess        `json:"top_cpu"`
	TopMem        []TopProcess        `json:"top_mem"`
}

// NodeStatus is what the dashboard/API shows per fleet node: its most
// recent report plus when it was received.
type NodeStatus struct {
	Node           string      `json:"node"`
	LastSeenUnix   uint64      `json:"last_seen_unix"`
	ReceivedByID   string      `json:"received_by_node_id"` // which control-plane node accepted this write
	LastReport     FleetReport `json:"last_report"`
}

// FindingRecord is one flattened suspicious finding, tagged with which
// fleet node it came from and when, for the fleet-wide findings feed.
type FindingRecord struct {
	Node          string            `json:"node"`
	TimestampUnix uint64            `json:"timestamp_unix"`
	Finding       SuspiciousFinding `json:"finding"`
}
