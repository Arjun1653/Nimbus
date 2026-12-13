package consensus

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"slices"

	"github.com/apadewar/nimbus/storage"
)

// MemberConfig configures the hosting and persistence of a fixed Raft member.
type MemberConfig struct {
	ID, ListenAddress, DataDir string
	Addresses                  map[string]string
	TLS                        *tls.Config
	// PeerOnly serves Raft RPCs without exposing raw store operations.
	PeerOnly bool
}

// Member hosts a replicated store and its peer listener. Call Close once when
// the containing process has stopped using Store.
type Member struct {
	Store ReplicatedStore
	Done  <-chan error
	close func() error
}

func (m *Member) Close() error { return m.close() }

// StartMember opens durable state and serves it over TLS. Higher layers use
// the returned ReplicatedStore contract for all data operations.
func StartMember(cfg MemberConfig) (_ *Member, err error) {
	if len(cfg.Addresses) < 3 || cfg.Addresses[cfg.ID] == "" || cfg.DataDir == "" || cfg.TLS == nil {
		return nil, errors.New("consensus: member requires data directory, TLS and a cluster of at least three including its ID")
	}
	if len(cfg.TLS.Certificates) == 0 || cfg.TLS.Certificates[0].Leaf == nil ||
		!slices.Contains(cfg.TLS.Certificates[0].Leaf.DNSNames, cfg.ID) {
		return nil, fmt.Errorf("consensus: certificate must identify %q", cfg.ID)
	}
	members := make([]string, 0, len(cfg.Addresses))
	for id, address := range cfg.Addresses {
		if id == "" {
			return nil, errors.New("consensus: empty member ID")
		}
		if _, _, err := net.SplitHostPort(address); err != nil {
			return nil, fmt.Errorf("consensus: invalid address for %s: %w", id, err)
		}
		members = append(members, id)
	}
	if cfg.ListenAddress == "" {
		cfg.ListenAddress = cfg.Addresses[cfg.ID]
	}
	var cleanup []func() error
	closeAll := func() error {
		var errs []error
		for i := len(cleanup) - 1; i >= 0; i-- {
			errs = append(errs, cleanup[i]())
		}
		return errors.Join(errs...)
	}
	defer func() {
		if err != nil {
			_ = closeAll()
		}
	}()
	listener, err := net.Listen("tcp", cfg.ListenAddress)
	if err != nil {
		return nil, err
	}
	cleanup = append(cleanup, func() error { _ = listener.Close(); return nil })
	logKV, err := storage.Open(filepath.Join(cfg.DataDir, "raft"))
	if err != nil {
		return nil, err
	}
	cleanup = append(cleanup, logKV.Close)
	state, err := OpenState(logKV)
	if err != nil {
		return nil, err
	}
	node, err := NewNode(cfg.ID, members, state)
	if err != nil {
		return nil, err
	}
	machineKV, err := storage.Open(filepath.Join(cfg.DataDir, "machine"))
	if err != nil {
		return nil, err
	}
	cleanup = append(cleanup, machineKV.Close)
	machine, err := OpenMachine(machineKV)
	if err != nil {
		return nil, err
	}
	transport, err := NewPeerTransport(cfg.ID, cfg.Addresses, cfg.TLS)
	if err != nil {
		return nil, err
	}
	cleanup = append(cleanup, func() error { transport.Close(); return nil })
	replica, err := StartReplica(node, machine, transport)
	if err != nil {
		return nil, err
	}
	cleanup = append(cleanup, func() error { replica.Close(); return nil })
	server := newRPCServer(replica, cfg.TLS, !cfg.PeerOnly)
	cleanup = append(cleanup, func() error { server.Stop(); return nil })
	done := make(chan error, 1)
	go func() {
		// A fatal persistence or application error cancels the replica even
		// while the gRPC listener is healthy. Surface it to the host as well.
		served := make(chan error, 1)
		go func() { served <- server.Serve(listener) }()
		select {
		case err := <-served:
			done <- err
		case <-replica.ctx.Done():
			replica.mu.Lock()
			done <- replica.err
			replica.mu.Unlock()
		}
	}()
	return &Member{Store: replica, Done: done, close: closeAll}, nil
}
