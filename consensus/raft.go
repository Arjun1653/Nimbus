// Package consensus implements the Raft protocol used by Nimbus.
package consensus

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/apadewar/nimbus/storage"
)

// Entry is an entry in the Raft log. Index is its one-based position.
type Entry struct {
	Term uint64 `json:"term"`
	Data []byte `json:"data"`
}

type persistentState struct {
	Term     uint64   `json:"term"`
	VotedFor string   `json:"voted_for"`
	Log      []Entry  `json:"log"`
	NodeID   string   `json:"node_id,omitempty"`
	Members  []string `json:"members,omitempty"`
}

// State holds the durable state and implements the follower-side Raft RPC rules.
// It stores its state under one key, so each transition is one durable KV write.
// The KV must be dedicated to this node's consensus metadata.
type State struct {
	mu     sync.Mutex
	kv     storage.KV
	state  persistentState
	commit uint64
}

var stateKey = []byte("nimbus/raft/state")

// OpenState restores a node's current term, vote, and log from its local KV.
func OpenState(kv storage.KV) (*State, error) {
	if kv == nil {
		return nil, errors.New("consensus: nil storage")
	}
	s := &State{kv: kv}
	data, found, err := kv.Get(stateKey)
	if err != nil {
		return nil, fmt.Errorf("read raft state: %w", err)
	}
	if found {
		if err := json.Unmarshal(data, &s.state); err != nil {
			return nil, fmt.Errorf("decode raft state: %w", err)
		}
		for _, entry := range s.state.Log {
			if entry.Term == 0 || entry.Term > s.state.Term {
				return nil, errors.New("consensus: invalid persisted log term")
			}
		}
	}
	return s, nil
}

func (s *State) persist(next persistentState) error {
	data, err := json.Marshal(next)
	if err != nil {
		return err
	}
	if err := s.kv.Put(stateKey, data); err != nil {
		return fmt.Errorf("persist raft state: %w", err)
	}
	s.state = next
	return nil
}

// VoteRequest and VoteResponse carry the RequestVote RPC fields.
type VoteRequest struct {
	Term                      uint64
	CandidateID               string
	LastLogIndex, LastLogTerm uint64
}
type VoteResponse struct {
	Term    uint64
	Granted bool
}

// RequestVote grants at most one vote per term, only to an up-to-date candidate.
func (s *State) RequestVote(req VoteRequest) (VoteResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if req.CandidateID == "" || req.Term == 0 {
		return VoteResponse{}, errors.New("consensus: invalid vote request")
	}
	next := s.state
	if req.Term < next.Term {
		return VoteResponse{Term: next.Term}, nil
	}
	changed := false
	if req.Term > next.Term {
		next.Term, next.VotedFor, changed = req.Term, "", true
	}
	lastIndex := uint64(len(next.Log))
	var lastTerm uint64
	if lastIndex > 0 {
		lastTerm = next.Log[lastIndex-1].Term
	}
	upToDate := req.LastLogTerm > lastTerm || (req.LastLogTerm == lastTerm && req.LastLogIndex >= lastIndex)
	granted := upToDate && (next.VotedFor == "" || next.VotedFor == req.CandidateID)
	if granted && next.VotedFor != req.CandidateID {
		next.VotedFor, changed = req.CandidateID, true
	}
	if changed {
		if err := s.persist(next); err != nil {
			return VoteResponse{}, err
		}
	}
	return VoteResponse{Term: next.Term, Granted: granted}, nil
}

// AppendRequest and AppendResponse carry the AppendEntries RPC fields.
type AppendRequest struct {
	Term                      uint64
	LeaderID                  string
	PrevLogIndex, PrevLogTerm uint64
	Entries                   []Entry
	LeaderCommit              uint64
}
type AppendResponse struct {
	Term    uint64
	Success bool
}

// AppendEntries verifies the preceding log entry and replaces conflicting uncommitted entries.
func (s *State) AppendEntries(req AppendRequest) (AppendResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if req.Term == 0 {
		return AppendResponse{}, errors.New("consensus: invalid append term")
	}
	for _, e := range req.Entries {
		if e.Term == 0 || e.Term > req.Term {
			return AppendResponse{}, errors.New("consensus: invalid entry term")
		}
	}
	next := s.state
	if req.Term < next.Term {
		return AppendResponse{Term: next.Term}, nil
	}
	changed := false
	if req.Term > next.Term {
		next.Term, next.VotedFor, changed = req.Term, "", true
	}
	match := req.PrevLogIndex <= uint64(len(next.Log)) && (req.PrevLogIndex != 0 || req.PrevLogTerm == 0)
	if match && req.PrevLogIndex > 0 {
		match = next.Log[req.PrevLogIndex-1].Term == req.PrevLogTerm
	}
	if !match {
		if changed {
			if err := s.persist(next); err != nil {
				return AppendResponse{}, err
			}
		}
		return AppendResponse{Term: next.Term}, nil
	}
	for i, entry := range req.Entries {
		index := req.PrevLogIndex + uint64(i) + 1
		if index <= uint64(len(next.Log)) && next.Log[index-1].Term == entry.Term {
			continue
		}
		if index <= s.commit {
			if changed {
				if err := s.persist(next); err != nil {
					return AppendResponse{}, err
				}
			}
			return AppendResponse{}, errors.New("consensus: attempted to overwrite committed entry")
		}
		log := append([]Entry(nil), next.Log[:index-1]...)
		for _, e := range req.Entries[i:] {
			log = append(log, Entry{Term: e.Term, Data: append([]byte(nil), e.Data...)})
		}
		next.Log, changed = log, true
		break
	}
	if changed {
		if err := s.persist(next); err != nil {
			return AppendResponse{}, err
		}
	}
	if req.LeaderCommit > s.commit {
		// A follower may have a divergent suffix beyond this request. Only
		// entries the leader has confirmed in this RPC can be committed.
		lastMatched := req.PrevLogIndex + uint64(len(req.Entries))
		commit := req.LeaderCommit
		if commit > lastMatched {
			commit = lastMatched
		}
		if commit > s.commit {
			s.commit = commit
		}
	}
	return AppendResponse{Term: next.Term, Success: true}, nil
}
