package consensus

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/apadewar/nimbus/consensus/internal/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// LoadTLS loads a certificate and the private CA trusted by this cluster.
// Each replica certificate must contain its node ID as a DNS SAN and allow
// both client and server authentication.
func LoadTLS(caFile, certFile, keyFile string) (*tls.Config, error) {
	pem, err := os.ReadFile(caFile)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, errors.New("consensus: no CA certificate found")
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	if cert.Leaf == nil {
		cert.Leaf, err = x509.ParseCertificate(cert.Certificate[0])
		if err != nil {
			return nil, err
		}
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    roots,
		RootCAs:      roots,
	}, nil
}

// DialTLS dials a server whose certificate identifies the expected node ID.
func DialTLS(address, id string, config *tls.Config) (*grpc.ClientConn, error) {
	if address == "" || id == "" || config == nil {
		return nil, errors.New("consensus: dial requires an address, node ID and TLS config")
	}
	c := config.Clone()
	c.ServerName = id
	c.VerifyConnection = func(state tls.ConnectionState) error {
		if len(state.PeerCertificates) == 0 || !slices.Contains(state.PeerCertificates[0].DNSNames, id) {
			return fmt.Errorf("consensus: server certificate does not identify %q", id)
		}
		return nil
	}
	return grpc.NewClient(address, grpc.WithTransportCredentials(credentials.NewTLS(c)))
}

// PeerTransport implements Transport over authenticated gRPC connections.
type PeerTransport struct {
	clients map[string]raftpb.PeerClient
	conns   []*grpc.ClientConn
}

func NewPeerTransport(id string, addresses map[string]string, config *tls.Config) (*PeerTransport, error) {
	t := &PeerTransport{clients: make(map[string]raftpb.PeerClient)}
	for peerID, address := range addresses {
		if peerID == id {
			continue
		}
		conn, err := DialTLS(address, peerID, config)
		if err != nil {
			t.Close()
			return nil, err
		}
		t.conns = append(t.conns, conn)
		t.clients[peerID] = raftpb.NewPeerClient(conn)
	}
	return t, nil
}

func (t *PeerTransport) Close() {
	for _, conn := range t.conns {
		_ = conn.Close()
	}
}

func (t *PeerTransport) RequestVote(ctx context.Context, id string, req VoteRequest) (VoteResponse, error) {
	resp, err := t.clients[id].RequestVote(ctx, &raftpb.VoteRequest{
		Term: req.Term, CandidateId: req.CandidateID, LastLogIndex: req.LastLogIndex, LastLogTerm: req.LastLogTerm,
	})
	if err != nil {
		return VoteResponse{}, err
	}
	return VoteResponse{Term: resp.Term, Granted: resp.Granted}, nil
}

func (t *PeerTransport) AppendEntries(ctx context.Context, id string, req AppendRequest) (AppendResponse, error) {
	entries := make([]*raftpb.Entry, len(req.Entries))
	for i, e := range req.Entries {
		entries[i] = &raftpb.Entry{Term: e.Term, Data: e.Data}
	}
	resp, err := t.clients[id].AppendEntries(ctx, &raftpb.AppendRequest{
		Term: req.Term, LeaderId: req.LeaderID, PrevLogIndex: req.PrevLogIndex, PrevLogTerm: req.PrevLogTerm,
		Entries: entries, LeaderCommit: req.LeaderCommit,
	})
	if err != nil {
		return AppendResponse{}, err
	}
	return AppendResponse{Term: resp.Term, Success: resp.Success}, nil
}

type rpcServer struct {
	raftpb.UnimplementedPeerServer
	raftpb.UnimplementedStoreServer
	replica *Replica
}

// NewRPCServer serves cluster RPCs and the demo client API over mutual TLS.
// The cluster CA may issue client certificates for callers of the store API.
func NewRPCServer(replica *Replica, config *tls.Config) *grpc.Server {
	return newRPCServer(replica, config, true)
}

func newRPCServer(replica *Replica, config *tls.Config, serveStore bool) *grpc.Server {
	c := config.Clone()
	c.ClientAuth = tls.RequireAndVerifyClientCert
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(c)), grpc.WaitForHandlers(true))
	svc := &rpcServer{replica: replica}
	raftpb.RegisterPeerServer(server, svc)
	if serveStore {
		raftpb.RegisterStoreServer(server, svc)
	}
	return server
}

func checkPeer(ctx context.Context, claimedID string) error {
	p, ok := peer.FromContext(ctx)
	if ok {
		if info, ok := p.AuthInfo.(credentials.TLSInfo); ok && len(info.State.VerifiedChains) > 0 {
			if slices.Contains(info.State.PeerCertificates[0].DNSNames, claimedID) {
				return nil
			}
		}
	}
	return status.Error(codes.PermissionDenied, "peer certificate does not match claimed node ID")
}

func (s *rpcServer) RequestVote(ctx context.Context, req *raftpb.VoteRequest) (*raftpb.VoteResponse, error) {
	if err := checkPeer(ctx, req.CandidateId); err != nil {
		return nil, err
	}
	resp, err := s.replica.handleVote(VoteRequest{
		Term: req.Term, CandidateID: req.CandidateId, LastLogIndex: req.LastLogIndex, LastLogTerm: req.LastLogTerm,
	})
	if err != nil {
		return nil, rpcError(err)
	}
	return &raftpb.VoteResponse{Term: resp.Term, Granted: resp.Granted}, nil
}

func (s *rpcServer) AppendEntries(ctx context.Context, req *raftpb.AppendRequest) (*raftpb.AppendResponse, error) {
	if err := checkPeer(ctx, req.LeaderId); err != nil {
		return nil, err
	}
	entries := make([]Entry, len(req.Entries))
	for i, e := range req.Entries {
		entries[i] = Entry{Term: e.GetTerm(), Data: e.GetData()}
	}
	resp, err := s.replica.handleAppend(AppendRequest{
		Term: req.Term, LeaderID: req.LeaderId, PrevLogIndex: req.PrevLogIndex, PrevLogTerm: req.PrevLogTerm,
		Entries: entries, LeaderCommit: req.LeaderCommit,
	})
	if err != nil {
		return nil, rpcError(err)
	}
	return &raftpb.AppendResponse{Term: resp.Term, Success: resp.Success}, nil
}

func (s *rpcServer) Status(context.Context, *raftpb.StatusRequest) (*raftpb.StatusResponse, error) {
	info := s.replica.ClusterStatus()
	return &raftpb.StatusResponse{Id: info.ID, LeaderId: info.LeaderID, Role: raftpb.Role(info.Role),
		Term: info.Term, CommitIndex: info.CommitIndex, AppliedIndex: info.AppliedIndex, Members: info.Members}, nil
}

func (s *rpcServer) Propose(ctx context.Context, req *raftpb.CommandRequest) (*raftpb.CommandResponse, error) {
	if len(req.Key) == 0 || (req.Delete && len(req.Value) != 0) {
		return nil, status.Error(codes.InvalidArgument, "key required and delete cannot specify a value")
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	index, err := s.replica.Propose(ctx, Command{Key: req.Key, Value: req.Value, Delete: req.Delete})
	if err != nil {
		return nil, rpcError(err)
	}
	return &raftpb.CommandResponse{Index: index}, nil
}

func (s *rpcServer) Get(ctx context.Context, req *raftpb.GetRequest) (*raftpb.GetResponse, error) {
	if len(req.Key) == 0 {
		return nil, status.Error(codes.InvalidArgument, "key required")
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	value, found, err := s.replica.Get(ctx, req.Key)
	if err != nil {
		return nil, rpcError(err)
	}
	return &raftpb.GetResponse{Value: value, Found: found}, nil
}

func rpcError(err error) error {
	switch {
	case errors.Is(err, ErrNotLeader), errors.Is(err, ErrClosed):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, ErrCommandTooLarge):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	default:
		return status.Error(codes.Internal, err.Error())
	}
}
