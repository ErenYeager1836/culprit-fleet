// culprit-fleet control plane: one node of a small Raft-elected cluster
// that ingests agent reports (leader only), persists them, and serves
// the fleet dashboard, JSON API, and Prometheus metrics.
//
// Configuration is entirely via environment variables, set per-node in
// docker-compose.yml:
//
//	NODE_ID            this node's id, e.g. "cp1" (required)
//	HTTP_ADDR          address to listen on, e.g. ":8080" (default ":8080")
//	PEERS              comma-separated "id=baseURL" pairs for EVERY node
//	                    in the cluster, including this one, e.g.
//	                    "cp1=http://cp1:8080,cp2=http://cp2:8080,cp3=http://cp3:8080"
//	STORAGE_BACKEND     "memory" (default) or "lsm-sidecar"
//	STORAGE_SIDECAR_URL base URL of the storage-sidecar service, required
//	                    if STORAGE_BACKEND=lsm-sidecar
package main

import (
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/ErenYeager1836/culprit-fleet/control-plane/internal/api"
	"github.com/ErenYeager1836/culprit-fleet/control-plane/internal/metrics"
	"github.com/ErenYeager1836/culprit-fleet/control-plane/internal/raft"
	"github.com/ErenYeager1836/culprit-fleet/control-plane/internal/store"
)

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func parsePeers(spec string) (map[string]string, []string, error) {
	peerAddrs := make(map[string]string)
	var ids []string
	for _, pair := range strings.Split(spec, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		parts := strings.SplitN(pair, "=", 2)
		if len(parts) != 2 {
			return nil, nil, fmt.Errorf("invalid PEERS entry %q, want id=url", pair)
		}
		id, url := strings.TrimSpace(parts[0]), strings.TrimSpace(parts[1])
		peerAddrs[id] = url
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return nil, nil, fmt.Errorf("PEERS must list at least one node")
	}
	return peerAddrs, ids, nil
}

func main() {
	nodeID := os.Getenv("NODE_ID")
	if nodeID == "" {
		log.Fatal("NODE_ID is required")
	}
	httpAddr := envOr("HTTP_ADDR", ":8080")
	peersSpec := os.Getenv("PEERS")
	if peersSpec == "" {
		log.Fatal("PEERS is required (comma-separated id=url pairs, including this node)")
	}

	peerAddrs, allIDs, err := parsePeers(peersSpec)
	if err != nil {
		log.Fatalf("bad PEERS: %v", err)
	}
	if _, ok := peerAddrs[nodeID]; !ok {
		log.Fatalf("NODE_ID %q must appear in PEERS", nodeID)
	}
	var otherIDs []string
	for _, id := range allIDs {
		if id != nodeID {
			otherIDs = append(otherIDs, id)
		}
	}

	metricsRegistry := metrics.NewRegistry()

	var backend store.Store
	switch envOr("STORAGE_BACKEND", "memory") {
	case "lsm-sidecar":
		sidecarURL := os.Getenv("STORAGE_SIDECAR_URL")
		if sidecarURL == "" {
			log.Fatal("STORAGE_SIDECAR_URL is required when STORAGE_BACKEND=lsm-sidecar")
		}
		log.Printf("[%s] using minilsm-backed storage via sidecar at %s", nodeID, sidecarURL)
		backend = store.NewLsmStore(sidecarURL)
	default:
		log.Printf("[%s] using in-memory storage (STORAGE_BACKEND=memory)", nodeID)
		backend = store.NewMemStore()
	}

	transport := raft.NewHTTPTransport(peerAddrs)
	onLeaderChange := func(oldLeader, newLeader string, term int) {
		log.Printf("[%s] leader change: %q -> %q (term %d)", nodeID, oldLeader, newLeader, term)
		metricsRegistry.IncLeaderElections()
	}
	node := raft.NewNode(nodeID, allIDs, transport, onLeaderChange)
	node.Start()

	// Keep metrics' role/term view fresh without coupling raft to metrics
	// directly -- simple polling loop since this is observability, not a
	// hot path.
	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			s := node.GetState()
			metricsRegistry.SetRaftState(s.Role.String(), int64(s.Term))
		}
	}()

	server := &api.Server{
		SelfID:    nodeID,
		Node:      node,
		Store:     backend,
		Metrics:   metricsRegistry,
		PeerAddrs: peerAddrs,
		PeerList:  otherIDs,
	}

	log.Printf("[%s] listening on %s, peers=%v", nodeID, httpAddr, allIDs)
	if err := http.ListenAndServe(httpAddr, server.Handler()); err != nil {
		log.Fatal(err)
	}
}
