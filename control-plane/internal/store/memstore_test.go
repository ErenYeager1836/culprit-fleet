package store

import (
	"testing"

	"github.com/ErenYeager1836/culprit-fleet/control-plane/internal/model"
)

func TestMemStoreSaveAndListNodes(t *testing.T) {
	s := NewMemStore()
	report := model.FleetReport{
		Node:          "agent-1",
		TimestampUnix: 100,
		ProcessCount:  42,
		Suspicious: []model.SuspiciousFinding{
			{Pid: 7, Comm: "xmrig", Score: 6, Level: "High"},
		},
	}
	if err := s.SaveReport(report, "cp1"); err != nil {
		t.Fatalf("SaveReport: %v", err)
	}

	nodes, err := s.ListNodes()
	if err != nil {
		t.Fatalf("ListNodes: %v", err)
	}
	if len(nodes) != 1 || nodes[0].Node != "agent-1" {
		t.Fatalf("unexpected nodes: %+v", nodes)
	}
	if nodes[0].ReceivedByID != "cp1" {
		t.Errorf("expected ReceivedByID=cp1, got %q", nodes[0].ReceivedByID)
	}

	findings, err := s.ListFindings(10)
	if err != nil {
		t.Fatalf("ListFindings: %v", err)
	}
	if len(findings) != 1 || findings[0].Finding.Comm != "xmrig" {
		t.Fatalf("unexpected findings: %+v", findings)
	}
}

func TestMemStoreTrimsFindingsBeyondRetentionLimit(t *testing.T) {
	s := NewMemStore()
	for i := 0; i < MaxFindingsRetained+50; i++ {
		report := model.FleetReport{
			Node:          "agent-1",
			TimestampUnix: uint64(i),
			Suspicious: []model.SuspiciousFinding{
				{Pid: i, Comm: "proc", Score: 1, Level: "Low"},
			},
		}
		if err := s.SaveReport(report, "cp1"); err != nil {
			t.Fatalf("SaveReport: %v", err)
		}
	}
	findings, err := s.ListFindings(0)
	if err != nil {
		t.Fatalf("ListFindings: %v", err)
	}
	if len(findings) != MaxFindingsRetained {
		t.Fatalf("expected retained findings capped at %d, got %d", MaxFindingsRetained, len(findings))
	}
	// Most recent first: the very last report's pid should be first.
	if findings[0].Finding.Pid != MaxFindingsRetained+50-1 {
		t.Errorf("expected most recent finding first, got pid %d", findings[0].Finding.Pid)
	}
}

func TestMemStoreListFindingsRespectsLimit(t *testing.T) {
	s := NewMemStore()
	for i := 0; i < 5; i++ {
		report := model.FleetReport{
			Node:          "agent-1",
			TimestampUnix: uint64(i),
			Suspicious: []model.SuspiciousFinding{
				{Pid: i, Comm: "proc", Score: 1, Level: "Low"},
			},
		}
		_ = s.SaveReport(report, "cp1")
	}
	findings, err := s.ListFindings(2)
	if err != nil {
		t.Fatalf("ListFindings: %v", err)
	}
	if len(findings) != 2 {
		t.Fatalf("expected 2 findings, got %d", len(findings))
	}
	if findings[0].Finding.Pid != 4 {
		t.Errorf("expected most recent (pid 4) first, got %d", findings[0].Finding.Pid)
	}
}
