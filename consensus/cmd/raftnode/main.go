// Command raftnode runs a Nimbus consensus replica in a fixed cluster.
package main

import (
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"github.com/apadewar/nimbus/consensus"
	"github.com/apadewar/nimbus/storage"
)

func main() {
	if err := serve(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func serve(args []string) error {
	flags := flag.NewFlagSet("raftnode", flag.ContinueOnError)
	id := flags.String("id", "", "node ID (must match the certificate DNS SAN)")
	listen := flags.String("listen", "", "local listen address (defaults to the address in -cluster)")
	cluster := flags.String("cluster", "", "comma-separated id=host:port entries for all nodes")
	dir := flags.String("data", "", "this node's persistent data directory")
	ca := flags.String("ca", "", "cluster CA PEM file")
	cert := flags.String("cert", "", "node certificate PEM file")
	key := flags.String("key", "", "node key PEM file")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *id == "" || *dir == "" || *ca == "" || *cert == "" || *key == "" {
		return errors.New("usage: raftnode -id ID -cluster ID=HOST:PORT,... -data DIR -ca CA.pem -cert NODE.pem -key KEY.pem")
	}
	addresses := make(map[string]string)
	var members []string
	for _, entry := range strings.Split(*cluster, ",") {
		member, address, ok := strings.Cut(entry, "=")
		if !ok || member == "" || addresses[member] != "" {
			return fmt.Errorf("invalid or duplicate member %q", entry)
		}
		if _, _, err := net.SplitHostPort(address); err != nil {
			return fmt.Errorf("invalid address for %s: %w", member, err)
		}
		addresses[member] = address
		members = append(members, member)
	}
	if len(members) < 3 || addresses[*id] == "" {
		return errors.New("cluster must include this node and at least two other members")
	}
	if *listen == "" {
		*listen = addresses[*id]
	}

	tlsConfig, err := consensus.LoadTLS(*ca, *cert, *key)
	if err != nil {
		return err
	}
	if !slices.Contains(tlsConfig.Certificates[0].Leaf.DNSNames, *id) {
		return fmt.Errorf("node certificate must identify %q", *id)
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	logKV, err := storage.Open(filepath.Join(*dir, "raft"))
	if err != nil {
		return err
	}
	defer logKV.Close()
	state, err := consensus.OpenState(logKV)
	if err != nil {
		return err
	}
	node, err := consensus.NewNode(*id, members, state)
	if err != nil {
		return err
	}
	machineKV, err := storage.Open(filepath.Join(*dir, "machine"))
	if err != nil {
		return err
	}
	defer machineKV.Close()
	machine, err := consensus.OpenMachine(machineKV)
	if err != nil {
		return err
	}
	transport, err := consensus.NewPeerTransport(*id, addresses, tlsConfig)
	if err != nil {
		return err
	}
	defer transport.Close()
	replica, err := consensus.StartReplica(node, machine, transport)
	if err != nil {
		return err
	}
	defer replica.Close()
	server := consensus.NewRPCServer(replica, tlsConfig)
	defer server.Stop()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(stop)
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	select {
	case err := <-done:
		return err
	case <-stop:
		return nil
	}
}
