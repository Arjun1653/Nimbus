package consensus

import (
	"testing"

	"github.com/apadewar/nimbus/storage"
)

func TestElectionReplicationAndFailover(t *testing.T) {
	members := []string{"a", "b", "c"}
	nodes := make(map[string]*Node)
	for _, id := range members {
		kv, err := storage.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { kv.Close() })
		s, err := OpenState(kv)
		if err != nil {
			t.Fatal(err)
		}
		nodes[id], err = NewNode(id, members, s)
		if err != nil {
			t.Fatal(err)
		}
	}
	elect := func(candidate, voter string) {
		t.Helper()
		req, err := nodes[candidate].StartElection()
		if err != nil {
			t.Fatal(err)
		}
		resp, err := nodes[voter].HandleVote(req)
		if err != nil {
			t.Fatal(err)
		}
		if err := nodes[candidate].RecordVote(voter, req.Term, resp); err != nil {
			t.Fatal(err)
		}
		role, _, _ := nodes[candidate].Status()
		if role != Leader {
			t.Fatal("expected leader")
		}
	}
	replicate := func(leader, follower string) {
		t.Helper()
		req, err := nodes[leader].AppendFor(follower)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := nodes[follower].HandleAppend(req)
		if err != nil {
			t.Fatal(err)
		}
		if err := nodes[leader].RecordAppend(follower, req, resp); err != nil {
			t.Fatal(err)
		}
	}
	elect("a", "b")
	index, err := nodes["a"].Propose([]byte("first"))
	if err != nil || index != 1 {
		t.Fatalf("proposal: %d %v", index, err)
	}
	_, _, commit := nodes["a"].Status()
	if commit != 0 {
		t.Fatal("committed without majority")
	}
	replicate("a", "b")
	_, _, commit = nodes["a"].Status()
	if commit != 1 {
		t.Fatal("majority did not commit")
	}
	replicate("a", "b")
	_, _, commit = nodes["b"].Status()
	if commit != 1 {
		t.Fatal("follower did not learn commit")
	}
	// a is unavailable; b can win a new term with c and continue.
	elect("b", "c")
	index, err = nodes["b"].Propose([]byte("second"))
	if err != nil || index != 2 {
		t.Fatalf("new leader proposal: %d %v", index, err)
	}
	// c initially lacks entry 1, so the leader backs up and retries.
	replicate("b", "c")
	replicate("b", "c")
	_, _, commit = nodes["b"].Status()
	if commit != 2 {
		t.Fatal("new leader did not commit")
	}
	// A response from the higher term causes the old leader to step down.
	oldReq, err := nodes["a"].AppendFor("b")
	if err != nil {
		t.Fatal(err)
	}
	resp, err := nodes["b"].HandleAppend(oldReq)
	if err != nil {
		t.Fatal(err)
	}
	if err := nodes["a"].RecordAppend("b", oldReq, resp); err != nil {
		t.Fatal(err)
	}
	role, _, _ := nodes["a"].Status()
	if role != Follower {
		t.Fatal("old leader did not step down")
	}
}

func TestCommittedEntriesApplyToMachine(t *testing.T) {
	stateKV, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer stateKV.Close()
	machineKV, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer machineKV.Close()
	state, err := OpenState(stateKV)
	if err != nil {
		t.Fatal(err)
	}
	node, err := NewNode("a", []string{"a"}, state)
	if err != nil {
		t.Fatal(err)
	}
	machine, err := OpenMachine(machineKV)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := node.StartElection(); err != nil {
		t.Fatal(err)
	}
	data, err := EncodeCommand(Command{Key: []byte("key"), Value: []byte("value")})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := node.Propose(data); err != nil {
		t.Fatal(err)
	}
	entries, err := node.CommittedSince(machine.Applied())
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if err := machine.Apply(machine.Applied()+1, entry); err != nil {
			t.Fatal(err)
		}
	}
	value, found := machine.Get([]byte("key"))
	if !found || string(value) != "value" {
		t.Fatal("committed value not applied")
	}
	entries, err = node.CommittedSince(machine.Applied())
	if err != nil || len(entries) != 0 {
		t.Fatalf("already applied: %v %v", entries, err)
	}
	// Commit is volatile. On restart it can lag the durable applied index.
	recovered, err := OpenState(stateKV)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewNode("a", []string{"a", "b", "c"}, recovered); err == nil {
		t.Fatal("reopened node accepted different membership")
	}
	restarted, err := NewNode("a", []string{"a"}, recovered)
	if err != nil {
		t.Fatal(err)
	}
	entries, err = restarted.CommittedSince(machine.Applied())
	if err != nil || len(entries) != 0 {
		t.Fatalf("restart awaiting commit: %v %v", entries, err)
	}
}
