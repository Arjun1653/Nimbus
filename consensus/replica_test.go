package consensus

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/apadewar/nimbus/storage"
)

// Drive delivery by hand so a reply to a packet sent before a read can be
// delayed until after the read starts. No timer or network ordering assumptions.
func TestReadRequiresPostRequestQuorum(t *testing.T) {
	logs, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer logs.Close()
	data, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer data.Close()
	state, err := OpenState(logs)
	if err != nil {
		t.Fatal(err)
	}
	node, err := NewNode("a", []string{"a", "b", "c"}, state)
	if err != nil {
		t.Fatal(err)
	}
	machine, err := OpenMachine(data)
	if err != nil {
		t.Fatal(err)
	}
	vote, err := node.StartElection()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	r := &Replica{node: node, machine: machine, ctx: ctx, cancel: cancel, changed: make(chan struct{})}
	defer r.Close()
	r.recordVote("b", vote.Term, VoteResponse{Term: vote.Term, Granted: true})
	ack := func(round uint64) {
		t.Helper()
		req, err := node.AppendFor("b")
		if err != nil {
			t.Fatal(err)
		}
		r.recordAppend("b", req, AppendResponse{Term: req.Term, Success: true}, round)
	}
	ack(0) // commit the opening no-op
	beforeLog, beforeData := logs.Seq(), data.Seq()
	stale, err := node.AppendFor("b")
	if err != nil {
		t.Fatal(err)
	}
	startRead := func(round uint64) <-chan error {
		t.Helper()
		result := make(chan error, 1)
		go func() { _, err := r.RangeScan(ctx, nil, nil); result <- err }()
		for {
			r.mu.Lock()
			started := r.readRound == round
			r.mu.Unlock()
			if started {
				return result
			}
			select {
			case err := <-result:
				t.Fatalf("premature read result: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(time.Millisecond):
			}
		}
	}
	confirmed := func(round uint64) bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.readConfirmedLocked(round)
	}
	first := startRead(1)
	r.recordAppend("b", stale, AppendResponse{Term: vote.Term, Success: true}, 0)
	if confirmed(1) {
		t.Fatal("old heartbeat authorized a read")
	}
	second := startRead(2)
	ack(1)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if confirmed(2) {
		t.Fatal("shared a heartbeat with a later read")
	}
	ack(2)
	if err := <-second; err != nil {
		t.Fatal(err)
	}
	if logs.Seq() != beforeLog || data.Seq() != beforeData {
		t.Fatal("read mutated durable state")
	}
	interrupted := startRead(3)
	_, err = r.handleVote(VoteRequest{CandidateID: "b", Term: vote.Term + 1, LastLogIndex: 1, LastLogTerm: vote.Term})
	if err != nil {
		t.Fatal(err)
	}
	if err := <-interrupted; !errors.Is(err, ErrNotLeader) {
		t.Fatalf("read after losing leadership: %v", err)
	}
}
