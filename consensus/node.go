package consensus

import (
	"errors"
	"fmt"
	"slices"
	"sync"
)

const appendBatchSize = 8

// Role is a node's current Raft role.
type Role uint8

const (
	Follower Role = iota
	Candidate
	Leader
)

// Node provides transport-independent election and replication decisions.
// The caller drives timeouts and delivers RPCs; membership is fixed at creation.
type Node struct {
	mu            sync.Mutex
	id            string
	peers         map[string]bool
	state         *State
	role          Role
	votes         map[string]bool
	next, matched map[string]uint64
}

func NewNode(id string, members []string, state *State) (*Node, error) {
	if id == "" || state == nil {
		return nil, errors.New("consensus: node requires an ID and state")
	}
	peers := make(map[string]bool)
	for _, member := range members {
		if member == "" || peers[member] {
			return nil, errors.New("consensus: empty or duplicate member")
		}
		peers[member] = true
	}
	if !peers[id] {
		return nil, errors.New("consensus: members must include node ID")
	}
	configured := slices.Clone(members)
	slices.Sort(configured)
	state.mu.Lock()
	defer state.mu.Unlock()
	next := state.state
	if next.NodeID == "" && len(next.Members) == 0 {
		next.NodeID, next.Members = id, configured
		if err := state.persist(next); err != nil {
			return nil, err
		}
	} else if next.NodeID != id || !slices.Equal(next.Members, configured) {
		return nil, errors.New("consensus: stored node ID or membership differs from configuration")
	}
	return &Node{id: id, peers: peers, state: state, role: Follower}, nil
}

func (n *Node) majority() int { return len(n.peers)/2 + 1 }

// Status returns a point-in-time role, term, and commit index.
func (n *Node) Status() (Role, uint64, uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.state.mu.Lock()
	defer n.state.mu.Unlock()
	return n.role, n.state.state.Term, n.state.commit
}

// CommittedSince returns copies of committed entries after index. The caller
// applies them in order and must durably track the index it has applied. After
// restart, commit may temporarily lag an already-applied index; no entries are
// returned until the node learns a newer commit index from a leader.
func (n *Node) CommittedSince(index uint64) ([]Entry, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.state.mu.Lock()
	defer n.state.mu.Unlock()
	if index > uint64(len(n.state.state.Log)) {
		return nil, errors.New("consensus: requested index exceeds log")
	}
	if index >= n.state.commit {
		return nil, nil
	}
	entries := make([]Entry, 0, n.state.commit-index)
	for _, entry := range n.state.state.Log[index:n.state.commit] {
		entries = append(entries, Entry{Term: entry.Term, Data: append([]byte(nil), entry.Data...)})
	}
	return entries, nil
}

// StartElection durably increments the term and votes for this node before
// returning a request to send to each peer.
func (n *Node) StartElection() (VoteRequest, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.state.mu.Lock()
	defer n.state.mu.Unlock()
	next := n.state.state
	if next.Term == ^uint64(0) {
		return VoteRequest{}, errors.New("consensus: term overflow")
	}
	next.Term++
	next.VotedFor = n.id
	if err := n.state.persist(next); err != nil {
		return VoteRequest{}, err
	}
	n.role = Candidate
	n.votes = map[string]bool{n.id: true}
	index := uint64(len(next.Log))
	var term uint64
	if index > 0 {
		term = next.Log[index-1].Term
	}
	if len(n.votes) >= n.majority() {
		n.becomeLeaderLocked(index)
	}
	return VoteRequest{Term: next.Term, CandidateID: n.id, LastLogIndex: index, LastLogTerm: term}, nil
}

func (n *Node) becomeLeaderLocked(last uint64) {
	n.role = Leader
	n.next = make(map[string]uint64)
	n.matched = make(map[string]uint64)
	for peer := range n.peers {
		if peer != n.id {
			n.next[peer] = last + 1
		}
	}
	n.matched[n.id] = last
}

func (n *Node) observeTermLocked(term uint64) error {
	n.state.mu.Lock()
	defer n.state.mu.Unlock()
	if term <= n.state.state.Term {
		return nil
	}
	next := n.state.state
	next.Term, next.VotedFor = term, ""
	if err := n.state.persist(next); err != nil {
		return err
	}
	n.role = Follower
	return nil
}

// RecordVote consumes a response to the election identified by requestTerm.
func (n *Node) RecordVote(peer string, requestTerm uint64, resp VoteResponse) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.peers[peer] || peer == n.id {
		return errors.New("consensus: unknown voting peer")
	}
	if err := n.observeTermLocked(resp.Term); err != nil {
		return err
	}
	n.state.mu.Lock()
	defer n.state.mu.Unlock()
	if n.role != Candidate || requestTerm != n.state.state.Term || resp.Term != requestTerm {
		return nil
	}
	if resp.Granted {
		n.votes[peer] = true
	}
	if len(n.votes) >= n.majority() {
		n.becomeLeaderLocked(uint64(len(n.state.state.Log)))
	}
	return nil
}

// HandleVote processes an incoming RequestVote and steps down for a newer term.
func (n *Node) HandleVote(req VoteRequest) (VoteResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.peers[req.CandidateID] || req.CandidateID == n.id {
		return VoteResponse{}, errors.New("consensus: unknown candidate")
	}
	n.state.mu.Lock()
	oldTerm := n.state.state.Term
	n.state.mu.Unlock()
	resp, err := n.state.RequestVote(req)
	if err == nil && resp.Term > oldTerm {
		n.role = Follower
	}
	return resp, err
}

// HandleAppend processes a leader's AppendEntries request.
func (n *Node) HandleAppend(req AppendRequest) (AppendResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.state.mu.Lock()
	oldTerm := n.state.state.Term
	n.state.mu.Unlock()
	resp, err := n.state.AppendEntries(req)
	n.state.mu.Lock()
	currentTerm := n.state.state.Term
	n.state.mu.Unlock()
	if currentTerm > oldTerm || (err == nil && req.Term >= oldTerm) {
		n.role = Follower
	}
	return resp, err
}

// Propose appends a local entry. It is not committed until a majority confirms it.
func (n *Node) Propose(data []byte) (uint64, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.state.mu.Lock()
	defer n.state.mu.Unlock()
	if n.role != Leader {
		return 0, errors.New("consensus: not leader")
	}
	next := n.state.state
	next.Log = append(append([]Entry(nil), next.Log...), Entry{Term: next.Term, Data: append([]byte(nil), data...)})
	if err := n.state.persist(next); err != nil {
		return 0, err
	}
	index := uint64(len(next.Log))
	n.matched[n.id] = index
	if n.majority() == 1 {
		n.state.commit = index
	}
	return index, nil
}

// AppendFor constructs an AppendEntries request for a member, including heartbeats.
func (n *Node) AppendFor(peer string) (AppendRequest, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.state.mu.Lock()
	defer n.state.mu.Unlock()
	if n.role != Leader {
		return AppendRequest{}, errors.New("consensus: not leader")
	}
	next, ok := n.next[peer]
	if !ok {
		return AppendRequest{}, errors.New("consensus: unknown replication peer")
	}
	prev := next - 1
	var prevTerm uint64
	if prev > 0 {
		prevTerm = n.state.state.Log[prev-1].Term
	}
	end := min(uint64(len(n.state.state.Log)), prev+appendBatchSize)
	entries := make([]Entry, 0, end-prev)
	for _, entry := range n.state.state.Log[prev:end] {
		entries = append(entries, Entry{Term: entry.Term, Data: append([]byte(nil), entry.Data...)})
	}
	return AppendRequest{Term: n.state.state.Term, LeaderID: n.id, PrevLogIndex: prev, PrevLogTerm: prevTerm, Entries: entries, LeaderCommit: n.state.commit}, nil
}

// RecordAppend records a response to the exact request sent to the peer.
// At most one request per peer may be in flight; stale responses are ignored.
func (n *Node) RecordAppend(peer string, req AppendRequest, resp AppendResponse) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.peers[peer] || peer == n.id {
		return errors.New("consensus: unknown replication peer")
	}
	if err := n.observeTermLocked(resp.Term); err != nil {
		return err
	}
	n.state.mu.Lock()
	defer n.state.mu.Unlock()
	if n.role != Leader || req.Term != n.state.state.Term || resp.Term != req.Term || req.PrevLogIndex+1 != n.next[peer] {
		return nil
	}
	if !resp.Success {
		if n.next[peer] > 1 {
			n.next[peer]--
		}
		return nil
	}
	last := req.PrevLogIndex + uint64(len(req.Entries))
	if last > uint64(len(n.state.state.Log)) {
		return fmt.Errorf("consensus: invalid append response")
	}
	if last > n.matched[peer] {
		n.matched[peer] = last
	}
	n.next[peer] = last + 1
	for index := uint64(len(n.state.state.Log)); index > n.state.commit; index-- {
		if n.state.state.Log[index-1].Term != n.state.state.Term {
			continue
		}
		count := 0
		for member := range n.peers {
			if n.matched[member] >= index {
				count++
			}
		}
		if count >= n.majority() {
			n.state.commit = index
			break
		}
	}
	return nil
}
