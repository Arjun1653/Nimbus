package consensus

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"time"
)

var (
	ErrNotLeader       = errors.New("consensus: not leader")
	ErrClosed          = errors.New("consensus: replica closed")
	ErrCommandTooLarge = errors.New("consensus: encoded command exceeds 256 KiB")
)

const maxCommandSize = 256 << 10

// ClusterStatus reports the local node's view of the cluster. LeaderID is
// empty when the replica has no current leader hint.
type ClusterStatus struct {
	ID, LeaderID                    string
	Role                            Role
	Term, CommitIndex, AppliedIndex uint64
	Members                         []string
}

// Record is a copied key and value from the applied state.
type Record struct {
	Key, Value []byte
}

// ReplicatedStore is the contract used by the orchestrator.
type ReplicatedStore interface {
	Propose(context.Context, Command) (uint64, error)
	Get(context.Context, []byte) ([]byte, bool, error)
	RangeScan(context.Context, []byte, []byte) ([]Record, error)
	ClusterStatus() ClusterStatus
}

// Transport makes peer RPCs. Implementations must honor context cancellation.
type Transport interface {
	RequestVote(context.Context, string, VoteRequest) (VoteResponse, error)
	AppendEntries(context.Context, string, AppendRequest) (AppendResponse, error)
}

const (
	heartbeatInterval = 40 * time.Millisecond
	electionMin       = 300 * time.Millisecond
	electionJitter    = 300 * time.Millisecond
	rpcTimeout        = 150 * time.Millisecond
)

// Replica runs timers and applies a Node's committed log. It owns both the
// Node and Machine for the lifetime of the runtime.
type Replica struct {
	mu                               sync.Mutex
	ctx                              context.Context
	cancel                           context.CancelFunc
	wg                               sync.WaitGroup
	node                             *Node
	machine                          *Machine
	transport                        Transport
	members                          []string
	leaderID                         string
	electionDeadline, quorumDeadline time.Time
	contact                          map[string]time.Time
	lastProposed, readRound          uint64
	readAck                          map[string]uint64
	vote                             VoteRequest
	changed                          chan struct{}
	err                              error
}

var _ ReplicatedStore = (*Replica)(nil)

// StartReplica starts the node. Call Close before closing its storage.
func StartReplica(node *Node, machine *Machine, transport Transport) (*Replica, error) {
	if node == nil || machine == nil || (len(node.peers) > 1 && transport == nil) {
		return nil, errors.New("consensus: replica requires a node, machine and peer transport")
	}
	node.state.mu.Lock()
	applied := machine.Applied()
	if applied > uint64(len(node.state.state.Log)) {
		node.state.mu.Unlock()
		return nil, errors.New("consensus: applied index exceeds recovered log")
	}
	node.state.commit = max(node.state.commit, applied)
	node.state.mu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	r := &Replica{ctx: ctx, cancel: cancel, node: node, machine: machine, transport: transport, changed: make(chan struct{})}
	for id := range node.peers {
		r.members = append(r.members, id)
	}
	sort.Strings(r.members)
	r.resetElectionLocked()
	if err := r.applyLocked(); err != nil {
		cancel()
		return nil, err
	}
	r.wg.Add(len(r.members))
	go r.tickLoop(r.tick)
	for _, peer := range r.members {
		if peer != node.id {
			go r.runPeer(peer)
		}
	}
	return r, nil
}

func (r *Replica) Close() {
	r.mu.Lock()
	r.failLocked(ErrClosed)
	r.mu.Unlock()
	r.wg.Wait()
}

func (r *Replica) failLocked(err error) {
	if r.err == nil {
		r.err = err
		r.leaderID = ""
		r.cancel()
		r.notifyLocked()
	}
}

func (r *Replica) notifyLocked() {
	close(r.changed)
	r.changed = make(chan struct{})
}

func (r *Replica) resetElectionLocked() {
	r.electionDeadline = time.Now().Add(electionMin + time.Duration(rand.Int63n(int64(electionJitter))))
}

func (r *Replica) tickLoop(tick func()) {
	defer r.wg.Done()
	timer := time.NewTicker(heartbeatInterval)
	defer timer.Stop()
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-timer.C:
			tick()
		}
	}
}

func (r *Replica) tick() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return
	}
	role, _, _ := r.node.Status()
	now := time.Now()
	if role == Leader {
		if now.Before(r.quorumDeadline) {
			return
		}
		active := 1
		for _, last := range r.contact {
			if now.Sub(last) <= electionMin {
				active++
			}
		}
		if active < r.node.majority() {
			r.node.mu.Lock()
			r.node.role = Follower
			r.node.mu.Unlock()
			r.leaderID = ""
			r.resetElectionLocked()
			r.notifyLocked()
		}
		return
	}
	if now.Before(r.electionDeadline) {
		return
	}
	vote, err := r.node.StartElection()
	if err != nil {
		r.failLocked(err)
		return
	}
	r.vote, r.leaderID = vote, ""
	r.resetElectionLocked()
	if role, _, _ := r.node.Status(); role == Leader {
		r.leadLocked()
	}
	r.notifyLocked()
}

func (r *Replica) leadLocked() {
	// Commit an entry in this term even on an idle cluster. This allows any
	// committed prefix from previous terms to be recovered and applied.
	index, err := r.node.Propose(nil)
	if err != nil {
		r.failLocked(err)
		return
	}
	r.lastProposed = index
	r.readAck = make(map[string]uint64)
	r.leaderID = r.node.id
	r.contact = make(map[string]time.Time)
	r.quorumDeadline = time.Now().Add(electionMin)
	if err := r.applyLocked(); err != nil {
		r.failLocked(err)
	}
}

func (r *Replica) applyLocked() error {
	index := r.machine.Applied()
	entries, err := r.node.CommittedSince(index)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		index++
		if err := r.machine.Apply(index, entry); err != nil {
			return fmt.Errorf("apply entry %d: %w", index, err)
		}
	}
	return nil
}

func (r *Replica) runPeer(peer string) {
	var votedTerm uint64
	r.tickLoop(func() {
		r.mu.Lock()
		if r.err != nil {
			r.mu.Unlock()
			return
		}
		role, term, _ := r.node.Status()
		switch {
		case role == Candidate && term != votedTerm:
			vote := r.vote
			r.mu.Unlock()
			ctx, cancel := context.WithTimeout(r.ctx, rpcTimeout)
			resp, err := r.transport.RequestVote(ctx, peer, vote)
			cancel()
			if err == nil {
				votedTerm = term
				r.recordVote(peer, term, resp)
			}
		case role == Leader:
			req, err := r.node.AppendFor(peer)
			// Only reads already waiting before this RPC was sent can use its reply.
			round := r.readRound
			r.mu.Unlock()
			if err != nil {
				return
			}
			ctx, cancel := context.WithTimeout(r.ctx, rpcTimeout)
			resp, err := r.transport.AppendEntries(ctx, peer, req)
			cancel()
			if err == nil {
				r.recordAppend(peer, req, resp, round)
			}
		default:
			r.mu.Unlock()
		}
	})
}

func (r *Replica) recordVote(peer string, term uint64, resp VoteResponse) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return
	}
	before, oldTerm, _ := r.node.Status()
	if err := r.node.RecordVote(peer, term, resp); err != nil {
		r.failLocked(err)
		return
	}
	after, newTerm, _ := r.node.Status()
	if newTerm > oldTerm {
		r.leaderID = ""
	}
	if before != Leader && after == Leader {
		r.leadLocked()
	}
	if before != after || oldTerm != newTerm {
		r.notifyLocked()
	}
}

func (r *Replica) recordAppend(peer string, req AppendRequest, resp AppendResponse, round uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return
	}
	before, oldTerm, oldCommit := r.node.Status()
	if err := r.node.RecordAppend(peer, req, resp); err != nil {
		r.failLocked(err)
		return
	}
	role, term, commit := r.node.Status()
	readProgress := false
	if role == Leader && req.Term == term && resp.Term == term {
		r.contact[peer] = time.Now()
		if resp.Success && round > r.readAck[peer] {
			r.readAck[peer] = round
			readProgress = true
		}
	}
	if term > oldTerm {
		r.leaderID = ""
	}
	if commit > oldCommit {
		if err := r.applyLocked(); err != nil {
			r.failLocked(err)
		}
	}
	if readProgress || before != role || oldTerm != term || oldCommit != commit {
		r.notifyLocked()
	}
}

func (r *Replica) handleVote(req VoteRequest) (VoteResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return VoteResponse{}, r.err
	}
	if req.Term == 0 || req.CandidateID == r.node.id || !r.node.peers[req.CandidateID] {
		return VoteResponse{}, errors.New("consensus: invalid candidate")
	}
	_, oldTerm, _ := r.node.Status()
	resp, err := r.node.HandleVote(req)
	if err != nil {
		r.failLocked(err)
		return VoteResponse{}, err
	}
	if resp.Term > oldTerm {
		r.leaderID = ""
		r.notifyLocked()
	}
	if resp.Granted {
		r.resetElectionLocked()
	}
	return resp, nil
}

func (r *Replica) handleAppend(req AppendRequest) (AppendResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return AppendResponse{}, r.err
	}
	if req.Term == 0 || req.LeaderID == r.node.id || !r.node.peers[req.LeaderID] || len(req.Entries) > appendBatchSize {
		return AppendResponse{}, errors.New("consensus: invalid append request")
	}
	for _, entry := range req.Entries {
		if entry.Term == 0 || entry.Term > req.Term || len(entry.Data) > maxCommandSize {
			return AppendResponse{}, errors.New("consensus: invalid append entry")
		}
	}
	_, oldTerm, oldCommit := r.node.Status()
	resp, err := r.node.HandleAppend(req)
	if err != nil {
		r.failLocked(err)
		return AppendResponse{}, err
	}
	if req.Term >= oldTerm {
		r.leaderID = req.LeaderID
		r.resetElectionLocked()
	}
	_, _, commit := r.node.Status()
	if commit > oldCommit {
		if err := r.applyLocked(); err != nil {
			r.failLocked(err)
			return AppendResponse{}, err
		}
	}
	if req.Term >= oldTerm {
		r.notifyLocked()
	}
	return resp, nil
}

func (r *Replica) ClusterStatus() ClusterStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	role, term, commit := r.node.Status()
	if r.err != nil {
		role = Follower
	}
	return ClusterStatus{ID: r.node.id, LeaderID: r.leaderID, Role: role, Term: term, CommitIndex: commit, AppliedIndex: r.machine.Applied(), Members: append([]string(nil), r.members...)}
}

// Propose waits for a majority and local application. An error after append
// leaves the outcome unknown, including when the context is canceled.
func (r *Replica) Propose(ctx context.Context, command Command) (uint64, error) {
	data, err := EncodeCommand(command)
	if err != nil {
		return 0, err
	}
	if len(data) > maxCommandSize {
		return 0, ErrCommandTooLarge
	}
	return r.barrier(ctx, data)
}

// Get confirms leadership with a fresh quorum before reading applied state.
func (r *Replica) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	if len(key) == 0 {
		return nil, false, errors.New("consensus: empty key")
	}
	if _, err := r.barrier(ctx, nil); err != nil {
		return nil, false, err
	}
	value, found := r.machine.Get(key)
	return value, found, nil
}

// RangeScan returns a linearizable, byte-ordered snapshot of [start, end).
// An empty bound is unbounded.
func (r *Replica) RangeScan(ctx context.Context, start, end []byte) ([]Record, error) {
	if len(end) > 0 && bytes.Compare(start, end) > 0 {
		return nil, errors.New("consensus: range start is after end")
	}
	if _, err := r.barrier(ctx, nil); err != nil {
		return nil, err
	}
	return r.machine.scan(start, end)
}

func (r *Replica) readConfirmedLocked(round uint64) bool {
	votes := 1 // the leader itself
	for _, confirmed := range r.readAck {
		if confirmed >= round {
			votes++
		}
	}
	return votes >= r.node.majority()
}

// A nil command is a read. Wait for this term's opening no-op and all prior
// proposals (including timed-out ones) to be applied, and for a majority
// to answer heartbeats sent after the read began. No clock lease is used.
func (r *Replica) barrier(ctx context.Context, data []byte) (uint64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if r.err != nil {
		return 0, r.err
	}
	role, term, _ := r.node.Status()
	if role != Leader {
		return 0, ErrNotLeader
	}
	var round uint64
	if data == nil {
		r.readRound++
		round = r.readRound
	} else {
		index, err := r.node.Propose(data)
		if err != nil {
			r.failLocked(err)
			return 0, err
		}
		r.lastProposed = index
		if err := r.applyLocked(); err != nil {
			r.failLocked(err)
			return 0, err
		}
	}
	index := r.lastProposed
	for {
		if r.err != nil {
			return 0, r.err
		}
		role, currentTerm, _ := r.node.Status()
		if role != Leader || currentTerm != term {
			return 0, ErrNotLeader
		}
		if r.machine.Applied() >= index && (data != nil || r.readConfirmedLocked(round)) {
			return index, nil
		}
		changed := r.changed
		r.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-changed:
		}
		r.mu.Lock()
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}
}
