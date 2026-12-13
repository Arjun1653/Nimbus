// Command collector records Nimbus telemetry and serves its query API.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/apadewar/nimbus/observability"
	"github.com/apadewar/nimbus/orchestrator"
	"github.com/apadewar/nimbus/storage"
)

type config struct {
	Listen        string            `json:"listen"`
	DataDir       string            `json:"data_dir"`
	CA            string            `json:"ca"`
	Cert          string            `json:"cert"`
	Key           string            `json:"key"`
	Agents        map[string]string `json:"agents"`
	ControlPlanes []string          `json:"control_planes"`
	Readers       []string          `json:"readers"`
	DashboardDir  string            `json:"dashboard_dir,omitempty"`
	Interval      string            `json:"interval,omitempty"`
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	path := flag.String("config", "", "collector JSON configuration")
	flag.Parse()
	if *path == "" || flag.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "usage: collector -config collector.json")
		os.Exit(2)
	}
	if err := run(ctx, *path); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var cfg config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return err
	}
	if cfg.Listen == "" || cfg.DataDir == "" || len(cfg.Readers) == 0 {
		return errors.New("listen, data_dir, and reader identities are required")
	}
	interval := 3 * time.Second
	if cfg.Interval != "" {
		interval, err = time.ParseDuration(cfg.Interval)
		if err != nil || interval <= 0 {
			return errors.New("interval must be a positive duration")
		}
	}
	tlsConfig, err := orchestrator.LoadAgentTLS(cfg.CA, cfg.Cert, cfg.Key)
	if err != nil {
		return err
	}
	readers, err := observability.NewClusterReader(cfg.ControlPlanes, tlsConfig)
	if err != nil {
		return err
	}
	defer readers.Close()
	nodes := make(map[string]orchestrator.TelemetrySource, len(cfg.Agents))
	for id, origin := range cfg.Agents {
		node, err := orchestrator.NewRemoteAgent(origin, tlsConfig)
		if err != nil {
			return fmt.Errorf("configure agent %s: %w", id, err)
		}
		defer node.Close()
		nodes[id] = node
	}
	kv, err := storage.Open(cfg.DataDir)
	if err != nil {
		return err
	}
	defer kv.Close()
	store := observability.NewStore(kv)
	collector, err := observability.NewCollector(store, nodes, readers.Read)
	if err != nil {
		return err
	}
	var dashboard fs.FS
	if cfg.DashboardDir != "" {
		dashboard = os.DirFS(cfg.DashboardDir)
		if _, err := fs.Stat(dashboard, "index.html"); err != nil {
			return fmt.Errorf("open dashboard build: %w", err)
		}
	}
	server := &http.Server{
		Addr: cfg.Listen, TLSConfig: tlsConfig, Handler: observability.Handler(store, collector.Snapshot, dashboard, cfg.Readers),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: time.Minute,
	}
	serving := make(chan error, 1)
	go func() { serving <- server.ListenAndServeTLS("", "") }()
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = collector.Run(runCtx, interval)
	}()
	var runErr error
	select {
	case runErr = <-serving:
	case <-ctx.Done():
	}
	stop()
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdown); err != nil {
		_ = server.Close()
		runErr = errors.Join(runErr, err)
	}
	<-done
	return runErr
}
