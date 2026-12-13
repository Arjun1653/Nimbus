// Command controlplane runs a Nimbus scheduler alongside a Raft member.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/apadewar/nimbus/consensus"
	"github.com/apadewar/nimbus/orchestrator"
)

type config struct {
	ID                string            `json:"id"`
	Listen            string            `json:"listen"`
	RaftListen        string            `json:"raft_listen,omitempty"`
	DataDir           string            `json:"data_dir"`
	CA                string            `json:"ca"`
	Cert              string            `json:"cert"`
	Key               string            `json:"key"`
	Members           map[string]string `json:"raft_members"`
	Agents            map[string]string `json:"agents"`
	Operators         []string          `json:"operators"`
	Remediators       []string          `json:"remediators,omitempty"`
	TelemetryReaders  []string          `json:"telemetry_readers,omitempty"`
	ReconcileInterval string            `json:"reconcile_interval,omitempty"`
	HeartbeatTimeout  string            `json:"heartbeat_timeout,omitempty"`
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	flags := flag.NewFlagSet("controlplane", flag.ExitOnError)
	path := flags.String("config", "", "path to the control-plane JSON config")
	flags.Parse(os.Args[1:])
	if *path == "" || flags.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "usage: controlplane -config controlplane.json")
		os.Exit(2)
	}
	if err := run(ctx, *path); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, path string) error {
	payload, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var cfg config
	if err := json.Unmarshal(payload, &cfg); err != nil {
		return err
	}
	if cfg.Listen == "" || len(cfg.Agents) == 0 || len(cfg.Operators) == 0 {
		return errors.New("set listen address, at least one node agent, and operator certificate identities")
	}
	interval, err := duration(cfg.ReconcileInterval, time.Second)
	if err != nil {
		return fmt.Errorf("reconcile interval: %w", err)
	}
	heartbeat, err := duration(cfg.HeartbeatTimeout, 5*time.Second)
	if err != nil {
		return fmt.Errorf("heartbeat timeout: %w", err)
	}
	tlsConfig, err := consensus.LoadTLS(cfg.CA, cfg.Cert, cfg.Key)
	if err != nil {
		return err
	}
	agents := make(map[string]orchestrator.NodeAgent, len(cfg.Agents))
	for id, endpoint := range cfg.Agents {
		agent, err := orchestrator.NewRemoteAgent(endpoint, tlsConfig)
		if err != nil {
			return fmt.Errorf("configure node agent %s: %w", id, err)
		}
		defer agent.Close()
		agents[id] = agent
	}
	member, err := consensus.StartMember(consensus.MemberConfig{
		ID: cfg.ID, ListenAddress: cfg.RaftListen, DataDir: cfg.DataDir,
		Addresses: cfg.Members, TLS: tlsConfig, PeerOnly: true,
	})
	if err != nil {
		return err
	}
	defer member.Close()
	controller, err := orchestrator.NewController(member.Store, agents, orchestrator.Options{HeartbeatTimeout: heartbeat})
	if err != nil {
		return err
	}
	api := &http.Server{
		Addr: cfg.Listen, TLSConfig: tlsConfig.Clone(),
		Handler:           orchestrator.ControlHandlerWithReaders(controller, cfg.Operators, cfg.Remediators, cfg.TelemetryReaders),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: time.Minute,
	}
	apiDone := make(chan error, 1)
	go func() { apiDone <- api.ListenAndServeTLS("", "") }()
	runCtx, stop := context.WithCancel(ctx)
	controllerDone := make(chan struct{})
	go func() {
		defer close(controllerDone)
		_ = controller.Run(runCtx, interval)
	}()
	var runErr error
	select {
	case runErr = <-member.Done:
	case runErr = <-apiDone:
	case <-ctx.Done():
	}
	stop()
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := api.Shutdown(shutdown); err != nil {
		_ = api.Close()
		runErr = errors.Join(runErr, err)
	}
	<-controllerDone
	return runErr
}

func duration(value string, fallback time.Duration) (time.Duration, error) {
	if value == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(value)
	if err != nil {
		return 0, err
	}
	if d <= 0 {
		return 0, errors.New("duration must be positive")
	}
	return d, nil
}
