// Command nodeagent exposes the local Docker agent to the control plane.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/apadewar/nimbus/orchestrator"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	id := flag.String("id", "", "stable agent node ID")
	cluster := flag.String("cluster", "", "stable orchestrator cluster ID")
	listen := flag.String("listen", "127.0.0.1:7443", "HTTPS listen address")
	state := flag.String("data", "", "directory for agent state")
	ca := flag.String("ca", "", "trusted CA PEM file")
	cert := flag.String("cert", "", "server certificate PEM file")
	key := flag.String("key", "", "server key PEM file")
	controllers := flag.String("controllers", "", "comma-separated allowed controller certificate DNS SANs")
	readers := flag.String("telemetry-readers", "", "comma-separated allowed telemetry reader certificate DNS SANs")
	flag.Parse()
	if flag.NArg() != 0 || *id == "" || *cluster == "" || *state == "" || *ca == "" || *cert == "" || *key == "" || *controllers == "" {
		return errors.New("usage: nodeagent -id ID -cluster CLUSTER -data DIR -ca CA.pem -cert NODE.pem -key KEY.pem -controllers NAME[,NAME]")
	}
	controllerIDs := strings.Split(*controllers, ",")
	for i, name := range controllerIDs {
		controllerIDs[i] = strings.TrimSpace(name)
		if controllerIDs[i] == "" {
			return errors.New("controller certificate DNS SAN cannot be empty")
		}
	}
	config, err := orchestrator.LoadAgentTLS(*ca, *cert, *key)
	if err != nil {
		return err
	}
	agent, err := orchestrator.NewDockerAgent(*cluster, *id, *state)
	if err != nil {
		return err
	}
	defer agent.Close()
	server := &http.Server{
		Addr: *listen, TLSConfig: config, Handler: orchestrator.AgentHandlerWithTelemetry(agent, agent, controllerIDs, strings.FieldsFunc(*readers, func(r rune) bool { return r == ',' || r == ' ' })),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 130 * time.Second, IdleTimeout: time.Minute,
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- server.ListenAndServeTLS("", "") }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
			return err
		}
		return nil
	}
}
