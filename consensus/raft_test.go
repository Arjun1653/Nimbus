package consensus

import (
	"testing"

	"github.com/apadewar/nimbus/storage"
)

func TestVotePersistsAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	kv, err := storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	s, err := OpenState(kv)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := s.RequestVote(VoteRequest{Term: 2, CandidateID: "a"})
	if err != nil || !resp.Granted {
		t.Fatalf("first vote: %+v, %v", resp, err)
	}
	if err := kv.Close(); err != nil {
		t.Fatal(err)
	}
	kv, err = storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer kv.Close()
	s, err = OpenState(kv)
	if err != nil {
		t.Fatal(err)
	}
	resp, err = s.RequestVote(VoteRequest{Term: 2, CandidateID: "b"})
	if err != nil || resp.Granted || resp.Term != 2 {
		t.Fatalf("second vote: %+v, %v", resp, err)
	}
}

func TestHeartbeatDoesNotCommitUnmatchedSuffix(t *testing.T) {
	kv, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer kv.Close()
	s, err := OpenState(kv)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.AppendEntries(AppendRequest{Term: 1, Entries: []Entry{{Term: 1}, {Term: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.AppendEntries(AppendRequest{Term: 2, PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if s.commit != 1 {
		t.Fatalf("commit = %d; unmatched suffix must not be committed", s.commit)
	}
}

func TestAppendConflictAndVoteLogFreshness(t *testing.T) {
	kv, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer kv.Close()
	s, err := OpenState(kv)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := s.AppendEntries(AppendRequest{Term: 1, Entries: []Entry{{Term: 1, Data: []byte("old")}}})
	if err != nil || !resp.Success {
		t.Fatalf("append: %+v %v", resp, err)
	}
	vote, err := s.RequestVote(VoteRequest{Term: 2, CandidateID: "stale"})
	if err != nil || vote.Granted || vote.Term != 2 {
		t.Fatalf("stale vote: %+v %v", vote, err)
	}
	resp, err = s.AppendEntries(AppendRequest{Term: 2, PrevLogIndex: 1, PrevLogTerm: 2})
	if err != nil || resp.Success {
		t.Fatalf("mismatched predecessor: %+v %v", resp, err)
	}
	resp, err = s.AppendEntries(AppendRequest{Term: 2, Entries: []Entry{{Term: 2, Data: []byte("new")}}, LeaderCommit: 1})
	if err != nil || !resp.Success || string(s.state.Log[0].Data) != "new" || s.commit != 1 {
		t.Fatalf("replace: %+v %v", resp, err)
	}
	_, err = s.AppendEntries(AppendRequest{Term: 3, Entries: []Entry{{Term: 3}}})
	if err == nil || s.state.Term != 3 {
		t.Fatalf("committed overwrite should fail and persist term: %v", err)
	}
}
