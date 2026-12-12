package raft

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// HTTPTransport is the real transport used between control-plane
// containers: plain JSON over HTTP, one POST per RPC. This is the
// production path (unlike the in-memory fake transport used only in
// this package's own tests). `peer` arguments across this whole package
// are always node IDs (e.g. "cp1"), never URLs directly -- HTTPTransport
// is the one place that resolves an ID to its base URL, via the
// peerAddrs map it's constructed with.
type HTTPTransport struct {
	client    *http.Client
	peerAddrs map[string]string // node id -> base URL, e.g. "cp2" -> "http://cp2:8080"
}

func NewHTTPTransport(peerAddrs map[string]string) *HTTPTransport {
	return &HTTPTransport{
		client:    &http.Client{Timeout: rpcTimeout},
		peerAddrs: peerAddrs,
	}
}

func (t *HTTPTransport) post(url string, body interface{}, out interface{}) error {
	buf, err := json.Marshal(body)
	if err != nil {
		return err
	}
	resp, err := t.client.Post(url, "application/json", bytes.NewReader(buf))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %d from %s", resp.StatusCode, url)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func (t *HTTPTransport) SendRequestVote(peer string, args *RequestVoteArgs) (*RequestVoteReply, error) {
	addr, ok := t.peerAddrs[peer]
	if !ok {
		return nil, fmt.Errorf("unknown peer id %q", peer)
	}
	var reply RequestVoteReply
	if err := t.post(addr+"/raft/request_vote", args, &reply); err != nil {
		return nil, err
	}
	return &reply, nil
}

func (t *HTTPTransport) SendAppendEntries(peer string, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	addr, ok := t.peerAddrs[peer]
	if !ok {
		return nil, fmt.Errorf("unknown peer id %q", peer)
	}
	var reply AppendEntriesReply
	if err := t.post(addr+"/raft/append_entries", args, &reply); err != nil {
		return nil, err
	}
	return &reply, nil
}

var _ Transport = (*HTTPTransport)(nil)

// timeoutDuration exposes rpcTimeout for callers outside the package
// that want a consistent default (e.g. health checks).
func DefaultRPCTimeout() time.Duration { return rpcTimeout }
