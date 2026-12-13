package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/apadewar/nimbus/consensus"
	"github.com/apadewar/nimbus/consensus/internal/raftpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestRaftNodeProcess runs the same server entry point in a subprocess.
func TestRaftNodeProcess(t *testing.T) {
	for i, arg := range os.Args {
		if arg == "--" {
			if err := serve(os.Args[i+1:]); err != nil {
				t.Fatal(err)
			}
			return
		}
	}
	t.Skip("subprocess entry point")
}

func TestProcessFailover(t *testing.T) {
	dir := t.TempDir()
	ids := []string{"node-a", "node-b", "node-c"}
	writeTestPKI(t, dir, append(append([]string(nil), ids...), "demo-client"))
	addresses := reserveAddresses(t, ids)
	var cluster []string
	for _, id := range ids {
		cluster = append(cluster, id+"="+addresses[id])
	}
	config, err := consensus.LoadTLS(filepath.Join(dir, "ca.pem"),
		filepath.Join(dir, "demo-client.pem"), filepath.Join(dir, "demo-client.key"))
	if err != nil {
		t.Fatal(err)
	}
	type process struct {
		cmd    *exec.Cmd
		output *bytes.Buffer
	}
	running := make(map[string]process)
	stop := func(id string) {
		if proc, ok := running[id]; ok {
			_ = proc.cmd.Process.Kill()
			_ = proc.cmd.Wait()
			delete(running, id)
			if t.Failed() {
				t.Logf("%s process output: %s", id, proc.output.String())
			}
		}
	}
	t.Cleanup(func() {
		for _, id := range ids {
			stop(id)
		}
	})
	start := func(id string) {
		t.Helper()
		cmd := exec.Command(os.Args[0], "-test.run=^TestRaftNodeProcess$", "--",
			"-id", id, "-cluster", strings.Join(cluster, ","), "-data", filepath.Join(dir, id),
			"-ca", filepath.Join(dir, "ca.pem"), "-cert", filepath.Join(dir, id+".pem"),
			"-key", filepath.Join(dir, id+".key"))
		output := new(bytes.Buffer)
		cmd.Stdout, cmd.Stderr = output, output
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		running[id] = process{cmd, output}
	}
	clients := make(map[string]raftpb.StoreClient)
	for _, id := range ids {
		start(id)
		conn, err := consensus.DialTLS(addresses[id], id, config)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		clients[id] = raftpb.NewStoreClient(conn)
	}
	findLeader := func(minTerm uint64) *raftpb.StatusResponse {
		t.Helper()
		var leader *raftpb.StatusResponse
		eventually(t, "a single leader with a committed entry in its term", func() bool {
			leader = nil
			for _, id := range ids {
				if _, online := running[id]; !online {
					continue
				}
				info, err := nodeStatus(clients[id])
				if err != nil || info.Role != raftpb.Role_LEADER {
					continue
				}
				if leader != nil {
					return false
				}
				leader = info
			}
			return leader != nil && leader.Term >= minTerm && leader.AppliedIndex > 0
		})
		return leader
	}
	put := func(id, key, value string) uint64 {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		resp, err := clients[id].Propose(ctx, &raftpb.CommandRequest{Key: []byte(key), Value: []byte(value)})
		if err != nil {
			t.Fatal(err)
		}
		return resp.Index
	}
	get := func(id, key, want string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		resp, err := clients[id].Get(ctx, &raftpb.GetRequest{Key: []byte(key)})
		if err != nil || !resp.GetFound() || string(resp.GetValue()) != want {
			t.Fatalf("%s read %q: response %v, error %v, want %q", id, key, resp, err, want)
		}
	}

	first := findLeader(1)
	index := put(first.Id, "before", "survived")
	t.Logf("leader %s (term %d) committed index %d, then was killed", first.Id, first.Term, index)
	stop(first.Id)
	second := findLeader(first.Term + 1)
	get(second.Id, "before", "survived")
	steady, err := nodeStatus(clients[second.Id])
	if err != nil {
		t.Fatal(err)
	}
	get(second.Id, "before", "survived")
	afterRead, err := nodeStatus(clients[second.Id])
	if err != nil {
		t.Fatal(err)
	}
	if afterRead.AppliedIndex != steady.AppliedIndex {
		t.Errorf("read appended to the log: %d -> %d", steady.AppliedIndex, afterRead.AppliedIndex)
	}
	index = put(second.Id, "after", "accepted")
	t.Logf("leader %s (term %d) kept the first value and committed index %d", second.Id, second.Term, index)

	start(first.Id)
	eventually(t, "restarted node to apply the post-failover write", func() bool {
		info, err := nodeStatus(clients[first.Id])
		return err == nil && info.AppliedIndex >= index && info.LeaderId == second.Id
	})
	t.Logf("%s restarted and applied index %d", first.Id, index)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	conn, err := consensus.DialTLS(addresses[second.Id], second.Id, config)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	defer conn.Close()
	_, err = raftpb.NewPeerClient(conn).RequestVote(ctx, &raftpb.VoteRequest{
		Term: second.Term + 100, CandidateId: first.Id,
	})
	cancel()
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("peer RPC using the wrong certificate: %v", err)
	}

	for _, id := range ids {
		if id != second.Id {
			stop(id)
		}
	}
	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	readResult := make(chan error, 1)
	go func(ctx context.Context) {
		_, err := clients[second.Id].Get(ctx, &raftpb.GetRequest{Key: []byte("before")})
		readResult <- err
	}(ctx)
	_, err = clients[second.Id].Propose(ctx, &raftpb.CommandRequest{Key: []byte("isolated"), Value: []byte("uncommitted")})
	readErr := <-readResult
	cancel()
	if status.Code(readErr) != codes.Unavailable {
		t.Fatalf("isolated leader served a read or returned the wrong error: %v", readErr)
	}
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("isolated node acknowledged a write or returned the wrong error: %v", err)
	}
	t.Log("isolated former leader rejected a write after losing its majority")

	stop(second.Id)
	for _, id := range ids {
		start(id)
	}
	recovered := findLeader(second.Term + 1)
	get(recovered.Id, "before", "survived")
	get(recovered.Id, "after", "accepted")
	t.Logf("all processes restarted and leader %s recovered both acknowledged writes", recovered.Id)
}

func nodeStatus(client raftpb.StoreClient) (*raftpb.StatusResponse, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	return client.Status(ctx, &raftpb.StatusRequest{})
}

func eventually(t *testing.T, goal string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(12 * time.Second)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", goal)
}

func reserveAddresses(t *testing.T, ids []string) map[string]string {
	t.Helper()
	addresses := make(map[string]string)
	for _, id := range ids {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer listener.Close()
		addresses[id] = listener.Addr().String()
	}
	return addresses
}

func writeTestPKI(t *testing.T, dir string, ids []string) {
	t.Helper()
	newKey := func() *ecdsa.PrivateKey {
		t.Helper()
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		return key
	}
	write := func(file, kind string, der []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, file), pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0600); err != nil {
			t.Fatal(err)
		}
	}
	sign := func(tmpl, parent *x509.Certificate, key, signer *ecdsa.PrivateKey) []byte {
		t.Helper()
		der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &key.PublicKey, signer)
		if err != nil {
			t.Fatal(err)
		}
		return der
	}
	now := time.Now()
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Nimbus failover test CA"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caKey := newKey()
	write("ca.pem", "CERTIFICATE", sign(ca, ca, caKey, caKey))
	for i, id := range ids {
		key := newKey()
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(int64(i + 2)), Subject: pkix.Name{CommonName: id}, DNSNames: []string{id},
			NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, KeyUsage: x509.KeyUsageDigitalSignature,
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		}
		write(id+".pem", "CERTIFICATE", sign(tmpl, ca, key, caKey))
		der, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		write(id+".key", "EC PRIVATE KEY", der)
	}
}
