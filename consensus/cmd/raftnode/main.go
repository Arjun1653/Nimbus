// Command raftnode runs a Nimbus consensus replica in a fixed cluster.
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/apadewar/nimbus/consensus"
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
	for _, entry := range strings.Split(*cluster, ",") {
		member, address, ok := strings.Cut(entry, "=")
		if !ok || member == "" || addresses[member] != "" {
			return fmt.Errorf("invalid or duplicate member %q", entry)
		}
		addresses[member] = address
	}

	tlsConfig, err := consensus.LoadTLS(*ca, *cert, *key)
	if err != nil {
		return err
	}
	member, err := consensus.StartMember(consensus.MemberConfig{
		ID: *id, ListenAddress: *listen, DataDir: *dir, Addresses: addresses, TLS: tlsConfig,
	})
	if err != nil {
		return err
	}
	defer member.Close()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(stop)
	select {
	case err := <-member.Done:
		return err
	case <-stop:
		return nil
	}
}
