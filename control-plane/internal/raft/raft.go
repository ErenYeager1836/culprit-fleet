// Package raft implements leader election for culprit-fleet's
// control-plane cluster: randomized election timeouts, a RequestVote
// RPC, term-based leader legitimacy, and heartbeat-based AppendEntries,
// following the same core algorithm as Ongaro & Ousterhout's Raft paper
// ("In Search of an Understandable Consensus Algorithm", §5.2) and as
// faithfully implemented and tested in this author's own prior project,
// github.com/ErenYeager1836/miniraft.
//
// # Relationship to miniraft -- read this before assuming "just imports it"
//
// This package does NOT import miniraft's raft.Make()/Network and run it
// unmodified. That was the first thing tried; it turned out not to work
// for a genuine reason worth stating plainly rather than quietly working
// around: miniraft's Network type is an in-process simulated transport by
// design (its own doc comment says so -- it exists so miniraft's tests
// can exercise packet loss/partitions/delay without opening real
// sockets). Raft.Make() wires a server directly to a concrete *Network
// whose handler map holds other servers' *Raft values living in the SAME
// Go process/memory space; there is no transport interface to swap in,
// so it cannot drive RequestVote/AppendEntries across real container
// boundaries without modifying miniraft's source. Forking/patching
// upstream to add a transport interface was in scope for "reuse", but
// reimplementing just the election/heartbeat subset against a real HTTP
// transport (below) was the smaller, more honest option -- and it is a
// deliberately SMALLER port than miniraft's full implementation:
//
//   - No replicated log, no commit index, no AppendEntries log entries.
//     The only thing this cluster needs cluster-wide agreement on is
//     "who is currently allowed to accept writes" -- not an ordered
//     command log -- so RequestVote here carries no LastLogIndex/
//     LastLogTerm, and AppendEntries is heartbeat-only.
//   - No persistent term/vote storage across restarts (miniraft's
//     Figure-2-accurate implementation has this; this package does not,
//     since a restarted control-plane node simply rejoins and the
//     cluster re-elects, which is an acceptable simplification at this
//     project's scope -- see the repository README's honesty section).
//
// Everything that IS here -- the term/role state machine, randomized
// election timeout to avoid split votes, the "grant at most one vote
// per term" rule, and "a higher term always wins and converts to
// follower" -- follows the same rules miniraft implements and tests in
// raft/raft.go, just against a real net/http transport instead of an
// in-memory one.
package raft

import (
	"log"
	"math/rand"
	"sync"
	"time"
)

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return "unknown"
	}
}

const (
	minElectionTimeout  = 1500 * time.Millisecond
	electionTimeoutFuzz = 1500 * time.Millisecond
	heartbeatInterval   = 400 * time.Millisecond
	rpcTimeout          = 1 * time.Second
)

// RequestVoteArgs/Reply implement the RequestVote RPC (trimmed: no log
// comparison fields, see package doc).
type RequestVoteArgs struct {
	Term        int    `json:"term"`
	CandidateID string `json:"candidate_id"`
}

type RequestVoteReply struct {
	Term        int  `json:"term"`
	VoteGranted bool `json:"vote_granted"`
}

// AppendEntriesArgs/Reply double as the heartbeat RPC -- there is no log
// to carry, see package doc.
type AppendEntriesArgs struct {
	Term     int    `json:"term"`
	LeaderID string `json:"leader_id"`
}

type AppendEntriesReply struct {
	Term    int  `json:"term"`
	Success bool `json:"success"`
}

// Transport sends RPCs to a named peer. HTTPTransport (transport_http.go)
// is the real, production implementation used across container
// boundaries; tests use an in-memory fake (raft_test.go) so election
// logic can be exercised deterministically and fast, the same way
// miniraft's own test suite uses its simulated Network -- but that fake
// lives only in this package's tests, never in the real request path.
type Transport interface {
	SendRequestVote(peer string, args *RequestVoteArgs) (*RequestVoteReply, error)
	SendAppendEntries(peer string, args *AppendEntriesArgs) (*AppendEntriesReply, error)
}

// Node is one control-plane server's Raft-election state. All exported
// methods are safe for concurrent use.
type Node struct {
	mu        sync.Mutex
	id        string
	peers     []string // every node id in the cluster, including self
	transport Transport

	currentTerm int
	votedFor    string
	role        Role
	leaderID    string

	electionResetAt time.Time
	dead            bool
	doneCh          chan struct{}

	onLeaderChange func(oldLeader, newLeader string, term int) // for metrics; may be nil
}

func NewNode(id string, peers []string, transport Transport, onLeaderChange func(string, string, int)) *Node {
	n := &Node{
		id:              id,
		peers:           peers,
		transport:       transport,
		role:            Follower,
		votedFor:        "",
		electionResetAt: time.Now(),
		doneCh:          make(chan struct{}),
		onLeaderChange:  onLeaderChange,
	}
	return n
}

// Start launches the background election ticker. Returns immediately.
func (n *Node) Start() {
	go n.electionTicker()
}

func (n *Node) Stop() {
	n.mu.Lock()
	if n.dead {
		n.mu.Unlock()
		return
	}
	n.dead = true
	n.mu.Unlock()
	close(n.doneCh)
}

// State is a snapshot of this node's view of the cluster, safe to expose
// over the API/dashboard.
type State struct {
	ID       string
	Term     int
	Role     Role
	LeaderID string
}

func (n *Node) GetState() State {
	n.mu.Lock()
	defer n.mu.Unlock()
	return State{ID: n.id, Term: n.currentTerm, Role: n.role, LeaderID: n.leaderID}
}

func (n *Node) IsLeader() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.role == Leader
}

func (n *Node) electionTicker() {
	for {
		timeout := minElectionTimeout + time.Duration(rand.Int63n(int64(electionTimeoutFuzz)))
		select {
		case <-n.doneCh:
			return
		case <-time.After(timeout):
		}

		n.mu.Lock()
		shouldStart := n.role != Leader && time.Since(n.electionResetAt) >= timeout
		n.mu.Unlock()
		if shouldStart {
			n.startElection()
		}
	}
}

func (n *Node) startElection() {
	n.mu.Lock()
	if n.dead || n.role == Leader {
		n.mu.Unlock()
		return
	}
	n.role = Candidate
	n.currentTerm++
	n.votedFor = n.id
	n.electionResetAt = time.Now()
	term := n.currentTerm
	peers := append([]string(nil), n.peers...)
	n.mu.Unlock()

	log.Printf("[raft %s] starting election for term %d", n.id, term)

	var mu sync.Mutex
	votes := 1 // vote for self
	majority := len(peers)/2 + 1
	done := false

	// A single-node "cluster" (or any case where the self-vote alone
	// already reaches a majority) must become leader without waiting on
	// any peer reply -- there may be zero peers to even ask.
	if votes >= majority {
		n.mu.Lock()
		if !n.dead && n.role == Candidate && n.currentTerm == term {
			done = true
			n.becomeLeaderLocked()
		}
		n.mu.Unlock()
		return
	}

	for _, p := range peers {
		if p == n.id {
			continue
		}
		go func(peer string) {
			reply, err := n.transport.SendRequestVote(peer, &RequestVoteArgs{Term: term, CandidateID: n.id})
			if err != nil {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if n.dead {
				return
			}
			if reply.Term > n.currentTerm {
				n.becomeFollowerLocked(reply.Term, "")
				return
			}
			if n.role != Candidate || n.currentTerm != term {
				return // stale reply from an election we're no longer running
			}
			mu.Lock()
			defer mu.Unlock()
			if reply.VoteGranted {
				votes++
				if !done && votes >= majority {
					done = true
					n.becomeLeaderLocked()
				}
			}
		}(p)
	}
}

// becomeLeaderLocked requires n.mu held by the caller via startElection's
// RLock pattern -- actually invoked while n.mu is held (see above), so it
// must not re-lock.
func (n *Node) becomeLeaderLocked() {
	if n.role != Candidate {
		return
	}
	old := n.leaderID
	n.role = Leader
	n.leaderID = n.id
	term := n.currentTerm
	log.Printf("[raft %s] elected leader for term %d", n.id, term)
	if n.onLeaderChange != nil {
		go n.onLeaderChange(old, n.id, term)
	}
	go n.heartbeatLoop(term)
}

func (n *Node) becomeFollowerLocked(term int, leaderID string) {
	old := n.leaderID
	n.role = Follower
	n.currentTerm = term
	n.votedFor = ""
	n.leaderID = leaderID
	n.electionResetAt = time.Now()
	if leaderID != "" && leaderID != old && n.onLeaderChange != nil {
		go n.onLeaderChange(old, leaderID, term)
	}
}

func (n *Node) heartbeatLoop(term int) {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()
	for {
		n.mu.Lock()
		if n.dead || n.role != Leader || n.currentTerm != term {
			n.mu.Unlock()
			return
		}
		peers := append([]string(nil), n.peers...)
		n.mu.Unlock()

		for _, p := range peers {
			if p == n.id {
				continue
			}
			go n.sendHeartbeat(p, term)
		}

		select {
		case <-n.doneCh:
			return
		case <-ticker.C:
		}
	}
}

func (n *Node) sendHeartbeat(peer string, term int) {
	reply, err := n.transport.SendAppendEntries(peer, &AppendEntriesArgs{Term: term, LeaderID: n.id})
	if err != nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.dead {
		return
	}
	if reply.Term > n.currentTerm {
		n.becomeFollowerLocked(reply.Term, "")
	}
}

// RequestVote is the RPC handler invoked when another node (via HTTP, or
// a test's fake transport) asks this node for its vote.
func (n *Node) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.currentTerm {
		reply.Term = n.currentTerm
		reply.VoteGranted = false
		return
	}
	if args.Term > n.currentTerm {
		n.becomeFollowerLocked(args.Term, "")
	}

	reply.Term = n.currentTerm
	if n.votedFor == "" || n.votedFor == args.CandidateID {
		n.votedFor = args.CandidateID
		n.electionResetAt = time.Now()
		reply.VoteGranted = true
	} else {
		reply.VoteGranted = false
	}
}

// AppendEntries is the RPC handler invoked on a heartbeat from the
// current leader.
func (n *Node) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.currentTerm {
		reply.Term = n.currentTerm
		reply.Success = false
		return
	}
	if args.Term > n.currentTerm || n.role != Follower {
		n.becomeFollowerLocked(args.Term, args.LeaderID)
	} else {
		n.leaderID = args.LeaderID
		n.electionResetAt = time.Now()
	}
	reply.Term = n.currentTerm
	reply.Success = true
}
