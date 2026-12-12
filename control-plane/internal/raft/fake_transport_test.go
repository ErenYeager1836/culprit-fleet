package raft

import (
	"fmt"
	"sync"
)

// fakeTransport is an in-memory stand-in for HTTPTransport, used only by
// this package's own tests so election correctness can be verified
// deterministically and fast -- the same role miniraft's simulated
// Network plays for ITS tests. It is never used by the real control
// plane (see transport_http.go for that).
type fakeTransport struct {
	mu       sync.Mutex
	nodes    map[string]*Node
	cut      map[string]bool // peer ids that are unreachable from/to everyone
}

func newFakeTransport() *fakeTransport {
	return &fakeTransport{
		nodes: make(map[string]*Node),
		cut:   make(map[string]bool),
	}
}

func (f *fakeTransport) register(id string, n *Node) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nodes[id] = n
}

func (f *fakeTransport) partition(id string, cut bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cut[id] = cut
}

// reachable reports whether a message between `from` and `to` can be
// delivered: both ends must be un-cut. Partitioning a node has to block
// it in BOTH directions (it can neither reach others nor be reached),
// otherwise a "killed" leader could still successfully push heartbeats
// out even though nothing can reach it to vote it out -- exactly the
// asymmetric-partition bug this check exists to avoid.
func (f *fakeTransport) reachable(from, to string) (*Node, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cut[from] || f.cut[to] {
		return nil, false
	}
	n, ok := f.nodes[to]
	return n, ok
}

// forNode returns a Transport view bound to a specific sender id, so
// `reachable` can see both ends of each call. The real HTTPTransport
// has no such concept (there is no in-process notion of "from" over a
// real socket) -- this exists only to make the fake transport a
// faithful stand-in for partition tests.
func (f *fakeTransport) forNode(id string) Transport {
	return &fakeTransportView{parent: f, from: id}
}

type fakeTransportView struct {
	parent *fakeTransport
	from   string
}

func (v *fakeTransportView) SendRequestVote(peer string, args *RequestVoteArgs) (*RequestVoteReply, error) {
	n, ok := v.parent.reachable(v.from, peer)
	if !ok {
		return nil, fmt.Errorf("peer %s unreachable from %s", peer, v.from)
	}
	var reply RequestVoteReply
	n.RequestVote(args, &reply)
	return &reply, nil
}

func (v *fakeTransportView) SendAppendEntries(peer string, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	n, ok := v.parent.reachable(v.from, peer)
	if !ok {
		return nil, fmt.Errorf("peer %s unreachable from %s", peer, v.from)
	}
	var reply AppendEntriesReply
	n.AppendEntries(args, &reply)
	return &reply, nil
}

var _ Transport = (*fakeTransportView)(nil)
