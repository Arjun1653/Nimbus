package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"io"
	"math"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apadewar/nimbus/orchestrator"
	"github.com/moby/moby/client"
)

// TestNodeFailureDemo runs real control-plane and agent binaries on loopback,
// with separate identities and data directories on a shared Docker engine.
func TestNodeFailureDemo(t *testing.T) {
	image := os.Getenv("NIMBUS_DOCKER_TEST_IMAGE")
	if image == "" {
		t.Skip("set NIMBUS_DOCKER_TEST_IMAGE to run the multi-process Docker demo")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	dir := t.TempDir()
	controlBin := buildDemoBinary(t, ctx, dir, "controlplane", ".")
	agentBin := buildDemoBinary(t, ctx, dir, "nodeagent", "../nodeagent")
	ids := []string{"node-a", "node-b", "node-c"}
	writeDemoCertificates(t, dir, []string{"node-a", "node-b", "node-c", "agent-a", "agent-b", "agent-c", "operator", "remediator"})
	sockets := demoAddresses(t, 3*len(ids))
	raft := make(map[string]string)
	agents := make(map[string]string)
	api := make(map[string]string)
	for i, id := range ids {
		raft[id] = sockets[3*i]
		agents[id] = "https://" + sockets[3*i+1]
		api[id] = "https://" + sockets[3*i+2]
	}
	ca := filepath.Join(dir, "ca.pem")
	var nonce [8]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	cluster := "demo-" + hex.EncodeToString(nonce[:])
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		for _, id := range ids {
			agent, err := orchestrator.NewDockerAgent(cluster, id, filepath.Join(dir, id+"-docker"))
			if err == nil {
				err = agent.Apply(cleanup, math.MaxUint64, nil)
				_ = agent.Close()
			}
			if err != nil {
				t.Errorf("remove demo containers on %s: %v", id, err)
			}
		}
	})
	processes := make(map[string]*exec.Cmd)
	logs := make(map[string][]string)
	stop := func(name string) {
		if cmd := processes[name]; cmd != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			delete(processes, name)
		}
	}
	t.Cleanup(func() {
		for name := range processes {
			stop(name)
		}
		if t.Failed() {
			for name, paths := range logs {
				for _, path := range paths {
					data, _ := os.ReadFile(path)
					if len(data) > 4096 {
						data = data[len(data)-4096:]
					}
					t.Logf("%s process log: %s", name, data)
				}
			}
		}
	})
	start := func(name, binary string, args ...string) {
		t.Helper()
		log, err := os.CreateTemp(dir, name+"-*.log")
		if err != nil {
			t.Fatal(err)
		}
		defer log.Close()
		cmd := exec.Command(binary, args...)
		cmd.Stdout, cmd.Stderr = log, log
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		processes[name] = cmd
		logs[name] = append(logs[name], log.Name())
	}
	startAgent := func(id string) {
		name := strings.Replace(id, "node-", "agent-", 1)
		start(name, agentBin, "-id", id, "-cluster", cluster,
			"-listen", strings.TrimPrefix(agents[id], "https://"),
			"-data", filepath.Join(dir, id+"-docker"), "-ca", ca,
			"-cert", filepath.Join(dir, name+".pem"), "-key", filepath.Join(dir, name+".key"),
			"-controllers", strings.Join(ids, ","))
	}
	for _, id := range ids {
		startAgent(id)
		cfg := config{
			ID: id, Listen: strings.TrimPrefix(api[id], "https://"), DataDir: filepath.Join(dir, id+"-raft"),
			CA: ca, Cert: filepath.Join(dir, id+".pem"), Key: filepath.Join(dir, id+".key"),
			Members: raft, Agents: agents, Operators: []string{"operator"}, Remediators: []string{"remediator"},
			HeartbeatTimeout: "1500ms", ReconcileInterval: "200ms",
		}
		data, err := json.Marshal(cfg)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, id+".json")
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		start(id, controlBin, "-config", path)
	}

	operator := demoClient(t, dir, "operator")
	remediator := demoClient(t, dir, "remediator")
	probe := func() string {
		for _, id := range ids {
			if processes[id] != nil {
				code, _ := demoRequest(ctx, operator, http.MethodGet, api[id]+"/v1/workloads/leader-probe", nil)
				if code == http.StatusNotFound {
					return id
				}
			}
		}
		return ""
	}
	var leader string
	demoWait(t, ctx, "initial Raft leader", func() bool {
		leader = probe()
		return leader != ""
	})
	code, result := demoRequest(ctx, remediator, http.MethodGet, agents[leader]+"/v1/containers", nil)
	if code != http.StatusForbidden {
		t.Fatalf("remediator contacted the node agent directly: HTTP %d: %s", code, result)
	}
	spec := orchestrator.WorkloadSpec{Image: image, ReplicaCount: 3}
	put := func(who *http.Client, want int) {
		t.Helper()
		body, err := json.Marshal(spec)
		if err != nil {
			t.Fatal(err)
		}
		code, result := demoRequest(ctx, who, http.MethodPut, api[leader]+"/v1/workloads/web", body)
		if code != want {
			t.Fatalf("submit workload: HTTP %d, want %d: %s", code, want, result)
		}
	}
	put(remediator, http.StatusForbidden)
	put(operator, http.StatusAccepted)
	read := func() orchestrator.WorkloadStatus {
		var status orchestrator.WorkloadStatus
		code, data := demoRequest(ctx, remediator, http.MethodGet, api[leader]+"/v1/workloads/web", nil)
		if code == http.StatusOK {
			_ = json.Unmarshal(data, &status)
		}
		return status
	}
	waitReady := func(label string, check func(orchestrator.WorkloadStatus) bool) orchestrator.WorkloadStatus {
		t.Helper()
		var status orchestrator.WorkloadStatus
		demoWait(t, ctx, label, func() bool {
			status = read()
			if status.Spec.Image != spec.Image || len(status.Assignments) != spec.ReplicaCount {
				return false
			}
			for _, slot := range status.Assignments {
				if slot.Status != orchestrator.Ready {
					return false
				}
			}
			return check(status)
		})
		return status
	}
	initial := waitReady("one running container per node", func(status orchestrator.WorkloadStatus) bool {
		nodes := make(map[string]bool)
		for _, slot := range status.Assignments {
			nodes[slot.NodeID] = true
		}
		return len(nodes) == 3
	})
	failed := leader
	stop(failed)
	stop(strings.Replace(failed, "node-", "agent-", 1))
	t.Logf("killed %s's controller (the Raft leader) and Docker agent processes", failed)
	demoWait(t, ctx, "replacement Raft leader", func() bool {
		leader = probe()
		return leader != "" && leader != failed
	})
	recovered := waitReady("replacement container on a surviving node", func(status orchestrator.WorkloadStatus) bool {
		for i, slot := range status.Assignments {
			if slot.NodeID == failed || (initial.Assignments[i].NodeID == failed && slot.ContainerID == initial.Assignments[i].ContainerID) {
				return false
			}
		}
		return true
	})
	t.Logf("%s became leader and restored all %d running replicas on the two surviving nodes", leader, len(recovered.Assignments))

	startAgent(failed)
	demoWait(t, ctx, "returning agent to remove its obsolete container", func() bool {
		agent, err := orchestrator.NewDockerAgent(cluster, failed, filepath.Join(dir, failed+"-docker"))
		if err != nil {
			return false
		}
		defer agent.Close()
		status, err := agent.Observe(ctx)
		return err == nil && len(status) == 0
	})
	t.Log("the returning agent removed its stale container")

	action := func(path string) {
		t.Helper()
		code, body := demoRequest(ctx, remediator, http.MethodPost, api[leader]+path, nil)
		if code != http.StatusAccepted {
			t.Fatalf("%s: HTTP %d: %s", path, code, body)
		}
	}
	victim := recovered.Assignments[0]
	action("/v1/containers/" + victim.ContainerID + "/restart")
	restarted := waitReady("requested container replacement", func(status orchestrator.WorkloadStatus) bool {
		return status.Assignments[0].ContainerID != victim.ContainerID
	})
	action("/v1/workloads/web/reschedule")
	moved := waitReady("workload moved by reschedule action", func(status orchestrator.WorkloadStatus) bool {
		for i, slot := range status.Assignments {
			if slot.NodeID == restarted.Assignments[i].NodeID {
				return false
			}
		}
		return true
	})
	docker, err := client.New(client.FromEnv)
	if err != nil {
		t.Fatal(err)
	}
	defer docker.Close()
	inspected, err := docker.ImageInspect(ctx, image)
	if err != nil {
		t.Fatal(err)
	}
	if inspected.ID == image {
		t.Fatal("use an image tag for the demo so rollback can be exercised against its local image ID")
	}
	spec.Image = inspected.ID
	put(operator, http.StatusAccepted)
	allReplaced := func(prior orchestrator.WorkloadStatus) func(orchestrator.WorkloadStatus) bool {
		return func(status orchestrator.WorkloadStatus) bool {
			for i, slot := range status.Assignments {
				if slot.ContainerID == prior.Assignments[i].ContainerID {
					return false
				}
			}
			return true
		}
	}
	updated := waitReady("updated image reference", allReplaced(moved))
	action("/v1/workloads/web/rollback")
	spec.Image = image
	waitReady("rollback to the verified image reference", allReplaced(updated))
	t.Log("verified restart, reschedule and rollback through the restricted HTTPS API")
}

func demoWait(t *testing.T, ctx context.Context, target string, check func() bool) {
	t.Helper()
	deadline, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		if check() {
			return
		}
		select {
		case <-deadline.Done():
			t.Fatalf("timed out waiting for %s", target)
		case <-ticker.C:
		}
	}
}

func buildDemoBinary(t *testing.T, ctx context.Context, dir, name, pkg string) string {
	t.Helper()
	path := filepath.Join(dir, name+".exe")
	out, err := exec.CommandContext(ctx, "go", "build", "-o", path, pkg).CombinedOutput()
	if err != nil {
		t.Fatalf("build %s: %v\n%s", name, err, out)
	}
	return path
}

func demoAddresses(t *testing.T, n int) []string {
	t.Helper()
	addresses := make([]string, n)
	for i := range addresses {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		addresses[i] = l.Addr().String()
	}
	return addresses
}

func demoRequest(ctx context.Context, c *http.Client, method, url string, payload []byte) (int, []byte) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(payload))
	if err != nil {
		return 0, []byte(err.Error())
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.Do(req)
	if err != nil {
		return 0, []byte(err.Error())
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	return resp.StatusCode, data
}

func demoClient(t *testing.T, dir, id string) *http.Client {
	t.Helper()
	tlsConfig, err := orchestrator.LoadAgentTLS(filepath.Join(dir, "ca.pem"),
		filepath.Join(dir, id+".pem"), filepath.Join(dir, id+".key"))
	if err != nil {
		t.Fatal(err)
	}
	c := &http.Client{Transport: &http.Transport{TLSClientConfig: tlsConfig}}
	t.Cleanup(c.CloseIdleConnections)
	return c
}

func writeDemoCertificates(t *testing.T, dir string, names []string) {
	t.Helper()
	write := func(path, block string, der []byte) {
		t.Helper()
		data := pem.EncodeToMemory(&pem.Block{Type: block, Bytes: der})
		if err := os.WriteFile(filepath.Join(dir, path), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	key := func() (ed25519.PublicKey, ed25519.PrivateKey) {
		t.Helper()
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		return pub, priv
	}
	sign := func(cert, issuer *x509.Certificate, pub ed25519.PublicKey, priv ed25519.PrivateKey) []byte {
		t.Helper()
		data, err := x509.CreateCertificate(rand.Reader, cert, issuer, pub, priv)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	now := time.Now()
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	pub, priv := key()
	write("ca.pem", "CERTIFICATE", sign(ca, ca, pub, priv))
	for i, name := range names {
		cert := &x509.Certificate{
			SerialNumber: big.NewInt(int64(i) + 2), NotBefore: ca.NotBefore, NotAfter: ca.NotAfter,
			KeyUsage: x509.KeyUsageDigitalSignature, DNSNames: []string{name},
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		}
		if !slices.Contains([]string{"operator", "remediator"}, name) {
			cert.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
			cert.ExtKeyUsage = append(cert.ExtKeyUsage, x509.ExtKeyUsageServerAuth)
		}
		pub, signingKey := key()
		write(name+".pem", "CERTIFICATE", sign(cert, ca, pub, priv))
		der, err := x509.MarshalPKCS8PrivateKey(signingKey)
		if err != nil {
			t.Fatalf("encode %s key: %v", name, err)
		}
		write(name+".key", "PRIVATE KEY", der)
	}
}
