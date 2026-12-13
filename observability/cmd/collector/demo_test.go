package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apadewar/nimbus/observability"
	"github.com/apadewar/nimbus/orchestrator"
)

// TestObservableFailover runs the production binaries on one Docker host.
func TestObservableFailover(t *testing.T) {
	image := os.Getenv("NIMBUS_DOCKER_TEST_IMAGE")
	if image == "" {
		t.Skip("set NIMBUS_DOCKER_TEST_IMAGE to an image tag that runs and logs (e.g. nginx:alpine)")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	dir := t.TempDir()
	agentsRoot := filepath.Join("..", "..", "..", "orchestrator")
	control := demoBuild(t, ctx, agentsRoot, "./cmd/controlplane", dir, "controlplane")
	agentBin := demoBuild(t, ctx, agentsRoot, "./cmd/nodeagent", dir, "nodeagent")
	collector := demoBuild(t, ctx, ".", ".", dir, "collector")
	dashboard, err := filepath.Abs(filepath.Join("..", "..", "..", "dashboard", "dist"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dashboard, "index.html")); err != nil {
		t.Fatalf("build dashboard first with npm run build: %v", err)
	}
	ids := []string{"node-a", "node-b", "node-c"}
	ca := demoCertificates(t, dir, append(slices.Clone(ids), "collector", "operator", "dashboard"))
	var unique [8]byte
	if _, err := rand.Read(unique[:]); err != nil {
		t.Fatal(err)
	}
	clusterID := "obs-demo-" + hex.EncodeToString(unique[:])
	bind := demoPorts(t, 10)
	raft, agents := make(map[string]string), make(map[string]string)
	controlURLs := make([]string, len(ids))
	for i, id := range ids {
		raft[id] = bind[i*3]
		agents[id] = "https://" + bind[i*3+1]
		controlURLs[i] = "https://" + bind[i*3+2]
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		for _, id := range ids {
			agent, err := orchestrator.NewDockerAgent(clusterID, id, filepath.Join(dir, id+"-docker"))
			if err == nil {
				err = agent.Apply(ctx, math.MaxUint64, nil)
				_ = agent.Close()
			}
			if err != nil {
				t.Errorf("clean up containers for %s: %v", id, err)
			}
		}
	})
	procs := make(map[string]*exec.Cmd)
	logs := make(map[string][]string)
	stop := func(name string) {
		if proc := procs[name]; proc != nil {
			_ = proc.Process.Kill()
			_ = proc.Wait()
			delete(procs, name)
		}
	}
	t.Cleanup(func() {
		for name := range procs {
			stop(name)
		}
		if t.Failed() {
			for name, paths := range logs {
				for _, path := range paths {
					data, _ := os.ReadFile(path)
					if len(data) > 4096 {
						data = data[len(data)-4096:]
					}
					t.Logf("%s: %s", name, data)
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
		proc := exec.Command(binary, args...)
		proc.Stdout, proc.Stderr = log, log
		if err := proc.Start(); err != nil {
			t.Fatal(err)
		}
		logs[name] = append(logs[name], log.Name())
		procs[name] = proc
	}
	cfgFile := func(name string, value any) string {
		t.Helper()
		data, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, name+".json")
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	cert := func(id string) string { return filepath.Join(dir, id+".pem") }
	key := func(id string) string { return filepath.Join(dir, id+".key") }
	startAgent := func(id string, i int) {
		start(id+"-agent", agentBin, "-id", id, "-cluster", clusterID, "-listen", bind[i*3+1],
			"-data", filepath.Join(dir, id+"-docker"), "-ca", ca, "-cert", cert(id), "-key", key(id),
			"-controllers", strings.Join(ids, ","), "-telemetry-readers", "collector")
	}
	for i, id := range ids {
		startAgent(id, i)
		start(id, control, "-config", cfgFile(id, map[string]any{
			"id": id, "listen": bind[i*3+2], "data_dir": filepath.Join(dir, id+"-raft"),
			"ca": ca, "cert": cert(id), "key": key(id), "raft_members": raft, "agents": agents,
			"operators": []string{"operator"}, "telemetry_readers": []string{"collector"},
			"reconcile_interval": "300ms", "heartbeat_timeout": "2500ms",
		}))
	}
	start("collector", collector, "-config", cfgFile("collector", config{
		Listen: bind[9], DataDir: filepath.Join(dir, "observations"), CA: ca, Cert: cert("collector"), Key: key("collector"),
		Agents: agents, ControlPlanes: controlURLs, Readers: []string{"dashboard"}, DashboardDir: dashboard, Interval: "1s",
	}))

	client := func(id string) *http.Client {
		t.Helper()
		tlsConfig, err := orchestrator.LoadAgentTLS(ca, cert(id), key(id))
		if err != nil {
			t.Fatal(err)
		}
		c := &http.Client{Transport: &http.Transport{TLSClientConfig: tlsConfig}, Timeout: 3 * time.Second}
		t.Cleanup(c.CloseIdleConnections)
		return c
	}
	viewer, operator := client("dashboard"), client("operator")
	base := "https://" + bind[9]
	overview := func() observability.Snapshot {
		var snapshot observability.Snapshot
		status, bytes := demoRequest(ctx, viewer, http.MethodGet, base+"/v1/overview", nil)
		if status == http.StatusOK {
			_ = json.Unmarshal(bytes, &snapshot)
		}
		return snapshot
	}
	var leader string
	demoWait(t, ctx, "leader and three node telemetry samples", func() bool {
		snapshot := overview()
		if !snapshot.ClusterReachable || snapshot.Cluster == nil || len(snapshot.Nodes) != 3 {
			return false
		}
		for _, node := range snapshot.Nodes {
			if !node.Reachable || node.Sample == nil || node.Sample.MemoryTotal == 0 {
				return false
			}
		}
		leader = snapshot.Cluster.LeaderID
		return slices.Contains(ids, leader)
	})
	htmlCode, html := demoRequest(ctx, viewer, http.MethodGet, base+"/", nil)
	if htmlCode != http.StatusOK || !bytes.Contains(html, []byte("Nimbus | Cluster overview")) || !bytes.Contains(html, []byte("/assets/")) {
		t.Fatalf("dashboard build was not served: HTTP %d", htmlCode)
	}
	if code, _ := demoRequest(ctx, operator, http.MethodGet, base+"/v1/overview", nil); code != http.StatusForbidden {
		t.Fatalf("unexpected reader access: HTTP %d", code)
	}
	payload, err := json.Marshal(orchestrator.WorkloadSpec{Image: image, ReplicaCount: 3})
	if err != nil {
		t.Fatal(err)
	}
	i := slices.Index(ids, leader)
	if code, body := demoRequest(ctx, operator, http.MethodPut, controlURLs[i]+"/v1/workloads/web", payload); code != http.StatusAccepted {
		t.Fatalf("submit workload: HTTP %d: %s", code, body)
	}
	ready := func(snapshot observability.Snapshot, failed string) bool {
		if !snapshot.ClusterReachable || snapshot.Cluster == nil || len(snapshot.Cluster.Workloads) != 1 {
			return false
		}
		workload := snapshot.Cluster.Workloads[0]
		if len(workload.Assignments) != 3 {
			return false
		}
		for _, placement := range workload.Assignments {
			if placement.Status != orchestrator.Ready || placement.NodeID == failed {
				return false
			}
		}
		return true
	}
	demoWait(t, ctx, "three running replicas with container logs and metrics", func() bool {
		snapshot := overview()
		if !ready(snapshot, "") {
			return false
		}
		window := url.Values{"start": {time.Now().Add(-time.Minute).UTC().Format(time.RFC3339Nano)}, "end": {time.Now().UTC().Format(time.RFC3339Nano)}}
		slot := snapshot.Cluster.Workloads[0].Assignments[0]
		window.Set("node", slot.NodeID)
		window.Set("metric", observability.MemoryBytes)
		window.Set("container", slot.ContainerID)
		metricCode, rawMetrics := demoRequest(ctx, viewer, http.MethodGet, base+"/v1/metrics?"+window.Encode(), nil)
		var metrics observability.Results[observability.MetricPoint]
		if metricCode != 200 || json.Unmarshal(rawMetrics, &metrics) != nil || len(metrics.Items) == 0 {
			return false
		}
		window.Del("node")
		window.Del("container")
		window.Set("workload", "web")
		metricCode, rawMetrics = demoRequest(ctx, viewer, http.MethodGet, base+"/v1/metrics?"+window.Encode(), nil)
		if metricCode != 200 || json.Unmarshal(rawMetrics, &metrics) != nil || len(metrics.Items) == 0 || metrics.Items[0].WorkloadID != "web" {
			return false
		}
		window.Set("container", slot.ContainerID)
		logCode, rawLogs := demoRequest(ctx, viewer, http.MethodGet, base+"/v1/logs?"+window.Encode(), nil)
		var logs observability.Results[observability.LogEntry]
		return logCode == 200 && json.Unmarshal(rawLogs, &logs) == nil && len(logs.Items) > 0
	})
	failed := leader
	dashboardVerified := func() {}
	if browser := os.Getenv("NIMBUS_DASHBOARD_BROWSER"); browser != "" {
		dashboardVerified = observeBrowser(t, ctx, filepath.Dir(dashboard), browser, base, cert("dashboard"), key("dashboard"), failed)
	}
	stop(failed)
	stop(failed + "-agent")
	t.Logf("killed node %s, including its Raft leader and telemetry agent", failed)
	demoWait(t, ctx, "dashboard data showing a new leader, an unreachable node and restored replicas", func() bool {
		view := overview()
		if !ready(view, failed) || view.Cluster.LeaderID == failed || view.Nodes[failed].Reachable {
			return false
		}
		return slices.ContainsFunc(view.Events, func(e observability.Event) bool { return strings.Contains(e.Message, "moved from "+failed) })
	})
	t.Log("overview reported the node outage, Raft leader change and workload reschedule")
	dashboardVerified()
	startAgent(failed, i)
	demoWait(t, ctx, "recovered telemetry after agent restart", func() bool {
		view := overview()
		return view.Nodes[failed].Reachable && slices.ContainsFunc(view.Events, func(e observability.Event) bool {
			return e.Message == failed+" telemetry recovered"
		})
	})
	t.Log("dashboard assets, time-range queries, collected Docker logs and agent recovery verified")
}

func observeBrowser(t *testing.T, ctx context.Context, dashboardDir, browser, origin, cert, key, leader string) func() {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, "node", filepath.Join(dashboardDir, "scripts", "check-failover.mjs"), origin, cert, key, leader, browser)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	markers := make(chan string, 8)
	done := make(chan error, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			markers <- scanner.Text()
		}
		close(markers)
		done <- cmd.Wait()
	}()
	expect := func(marker string) {
		t.Helper()
		for value := range markers {
			if value == marker {
				return
			}
		}
		t.Fatalf("dashboard never reported %q: %v\n%s", marker, <-done, stderr.String())
	}
	expect("ready")
	return func() {
		t.Helper()
		expect("verified")
		if err := <-done; err != nil {
			t.Fatalf("browser check: %v\n%s", err, stderr.String())
		}
		t.Log("the live dashboard updated in the same browser session after node failure")
	}
}

func demoRequest(ctx context.Context, c *http.Client, method, target string, payload []byte) (int, []byte) {
	req, err := http.NewRequestWithContext(ctx, method, target, bytes.NewReader(payload))
	if err != nil {
		return 0, []byte(err.Error())
	}
	req.Header.Set("Content-Type", "application/json")
	r, err := c.Do(req)
	if err != nil {
		return 0, []byte(err.Error())
	}
	defer r.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	return r.StatusCode, data
}

func demoWait(t *testing.T, ctx context.Context, description string, check func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		if check() {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s", description)
		case <-ticker.C:
		}
	}
}

func demoBuild(t *testing.T, ctx context.Context, module, pkg, dir, name string) string {
	t.Helper()
	path := filepath.Join(dir, name+".exe")
	cmd := exec.CommandContext(ctx, "go", "build", "-o", path, pkg)
	cmd.Dir = module
	if data, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build %s: %v\n%s", name, err, data)
	}
	return path
}

func demoPorts(t *testing.T, count int) []string {
	t.Helper()
	addresses := make([]string, count)
	for i := range addresses {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer listener.Close()
		addresses[i] = listener.Addr().String()
	}
	return addresses
}

func demoCertificates(t *testing.T, dir string, names []string) string {
	t.Helper()
	write := func(path, kind string, data []byte) {
		t.Helper()
		if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data}), 0600); err != nil {
			t.Fatal(err)
		}
	}
	key := func() (ed25519.PublicKey, ed25519.PrivateKey) {
		t.Helper()
		p, k, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		return p, k
	}
	sign := func(cert, issuer *x509.Certificate, p ed25519.PublicKey, k ed25519.PrivateKey) []byte {
		t.Helper()
		data, err := x509.CreateCertificate(rand.Reader, cert, issuer, p, k)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	now := time.Now()
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour)}
	public, signer := key()
	path := filepath.Join(dir, "ca.pem")
	write(path, "CERTIFICATE", sign(ca, ca, public, signer))
	for i, id := range names {
		public, private := key()
		cert := &x509.Certificate{
			SerialNumber: big.NewInt(int64(i + 2)), DNSNames: []string{id}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
			NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, KeyUsage: x509.KeyUsageDigitalSignature,
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		}
		write(filepath.Join(dir, id+".pem"), "CERTIFICATE", sign(cert, ca, public, signer))
		der, err := x509.MarshalPKCS8PrivateKey(private)
		if err != nil {
			t.Fatal(fmt.Errorf("encode %s key: %w", id, err))
		}
		write(filepath.Join(dir, id+".key"), "PRIVATE KEY", der)
	}
	return path
}
