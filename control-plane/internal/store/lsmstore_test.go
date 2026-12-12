package store

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/ErenYeager1836/culprit-fleet/control-plane/internal/model"
)

// fakeKVServer is a minimal in-process stand-in for the real
// storage-sidecar's HTTP surface (storage-sidecar/src/main.rs), used
// here to unit-test LsmStore's index-maintenance logic (sanitized keys,
// nodeindex/findingindex read-modify-write) without needing to build
// and run the real Rust binary during `go test`. The real end-to-end
// path -- this store talking to the actual minilsm-backed sidecar -- is
// exercised by the docker-compose integration described in the README,
// not by this unit test.
func newFakeKVServer() *httptest.Server {
	var mu sync.Mutex
	data := make(map[string][]byte)
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Path[len("/kv/"):]
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			data[key] = body
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			v, ok := data[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(v)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
}

func TestLsmStoreSaveReportAndListNodes(t *testing.T) {
	srv := newFakeKVServer()
	defer srv.Close()
	s := NewLsmStore(srv.URL)

	report := model.FleetReport{
		Node:          "agent-1",
		TimestampUnix: 100,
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

	findings, err := s.ListFindings(10)
	if err != nil {
		t.Fatalf("ListFindings: %v", err)
	}
	if len(findings) != 1 || findings[0].Finding.Comm != "xmrig" {
		t.Fatalf("unexpected findings: %+v", findings)
	}
}

func TestLsmStoreDeduplicatesNodeIndexAcrossMultipleReports(t *testing.T) {
	srv := newFakeKVServer()
	defer srv.Close()
	s := NewLsmStore(srv.URL)

	for i := 0; i < 3; i++ {
		report := model.FleetReport{Node: "agent-1", TimestampUnix: uint64(i)}
		if err := s.SaveReport(report, "cp1"); err != nil {
			t.Fatalf("SaveReport: %v", err)
		}
	}
	nodes, err := s.ListNodes()
	if err != nil {
		t.Fatalf("ListNodes: %v", err)
	}
	if len(nodes) != 1 {
		t.Fatalf("expected exactly 1 deduplicated node entry, got %d", len(nodes))
	}
	if nodes[0].LastSeenUnix != 2 {
		t.Errorf("expected latest report (timestamp 2) to win, got %d", nodes[0].LastSeenUnix)
	}
}

func TestSanitizeKeySegmentHandlesSpecialCharacters(t *testing.T) {
	got := sanitizeKeySegment("agent:1/weird name")
	if got != "agent_1_weird_name" {
		t.Errorf("unexpected sanitized key: %q", got)
	}
}
