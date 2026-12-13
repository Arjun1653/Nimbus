package orchestrator

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/moby/moby/client"
)

func TestDockerAgentRejectsEarlierTermAfterReopen(t *testing.T) {
	dir := t.TempDir()
	first, err := NewDockerAgent("test", "node", dir)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	for _, term := range []uint64{1, 3} {
		if err := first.saveTerm(term); err != nil {
			t.Fatal(err)
		}
	}
	reopened, err := NewDockerAgent("test", "node", dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err := reopened.Apply(context.Background(), 2, nil); !errors.Is(err, ErrStaleTerm) {
		t.Fatalf("reopened agent accepted earlier term: %v", err)
	}
}

type switchableAgent struct {
	NodeAgent
	unreachable bool
}

func serveTestAgent(t *testing.T, agent NodeAgent) *RemoteAgent {
	t.Helper()
	const controllerID = "test-controller"
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), DNSNames: []string{controllerID},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	server := httptest.NewUnstartedServer(AgentHandler(agent, []string{controllerID}))
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots}
	server.StartTLS()
	t.Cleanup(server.Close)
	tlsConfig := server.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	tlsConfig.Certificates = []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}}
	remote, err := NewRemoteAgent(server.URL, tlsConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(remote.Close)
	return remote
}

func (a *switchableAgent) Observe(ctx context.Context) (map[ReplicaID]ContainerState, error) {
	if a.unreachable {
		return nil, errors.New("test node is unreachable")
	}
	return a.NodeAgent.Observe(ctx)
}

// TestDockerRescheduling is opt-in because it starts containers. Choose an
// image whose default command stays up, such as nginx:alpine.
func TestDockerRescheduling(t *testing.T) {
	image := os.Getenv("NIMBUS_DOCKER_TEST_IMAGE")
	if image == "" {
		t.Skip("set NIMBUS_DOCKER_TEST_IMAGE to run against Docker Engine")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	store := openTestReplica(t, ctx)
	term := store.ClusterStatus().Term
	var nonce [8]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	cluster := "test-" + hex.EncodeToString(nonce[:])
	open := func(node, dir string) *DockerAgent {
		t.Helper()
		agent, err := NewDockerAgent(cluster, node, dir)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := agent.Apply(cleanup, term, nil); err != nil {
				t.Errorf("clean up Docker containers on %s: %v", node, err)
			}
			_ = agent.Close()
		})
		return agent
	}
	aDir := t.TempDir()
	a, b := open("a", aDir), open("b", t.TempDir())
	health := &switchableAgent{NodeAgent: serveTestAgent(t, a)}
	controller, err := NewController(store, map[string]NodeAgent{"a": health, "b": serveTestAgent(t, b)}, Options{
		AgentTimeout: 2 * time.Second, HeartbeatTimeout: 5 * time.Second, ApplyTimeout: 2 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	controller.now = func() time.Time { return now }
	spec := WorkloadSpec{ID: "web", Image: image, ReplicaCount: 2}
	if err := controller.SubmitWorkload(ctx, spec); err != nil {
		t.Fatal(err)
	}
	reconcile := func() {
		t.Helper()
		if err := controller.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
	}
	check := func(agent *DockerAgent, count int) map[ReplicaID]ContainerState {
		t.Helper()
		actual, err := agent.Observe(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(actual) != count {
			t.Fatalf("found %d containers, want %d: %+v", len(actual), count, actual)
		}
		for id, state := range actual {
			if state.Status != Ready {
				t.Fatalf("replica %+v is %s", id, state.Status)
			}
		}
		return actual
	}
	reconcile()
	first := check(a, 1)
	check(b, 1)
	reconcile()
	for id, state := range check(a, 1) {
		if state.ContainerID != first[id].ContainerID {
			t.Fatalf("reapplying the same placement replaced %+v", id)
		}
		if _, err := a.docker.ContainerStop(ctx, state.ContainerID, client.ContainerStopOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	reconcile()
	check(a, 1)
	t.Log("two healthy logical nodes each started a real Docker container")

	health.unreachable = true
	reconcile()
	now = now.Add(5 * time.Second)
	reconcile()
	check(b, 2)
	health.unreachable = false
	reconcile()
	check(a, 0)
	t.Log("the healthy node started the replacement, and the returning node removed its stale container")

	spec.DesiredState = Stopped
	if err := controller.SubmitWorkload(ctx, spec); err != nil {
		t.Fatal(err)
	}
	reconcile()
	check(b, 0)
}
