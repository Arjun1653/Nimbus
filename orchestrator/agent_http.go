package orchestrator

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
)

const agentMessageLimit = 4 << 20

// LoadAgentTLS loads the private CA and a client or server certificate.
// Agent server certificates need a SAN that matches the address used by clients.
func LoadAgentTLS(caPath, certPath, keyPath string) (*tls.Config, error) {
	data, err := os.ReadFile(caPath)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(data) {
		return nil, errors.New("orchestrator: no CA certificates found")
	}
	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert},
		RootCAs: roots, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert,
	}, nil
}

type placements struct {
	Term    uint64          `json:"term"`
	Desired []ContainerSpec `json:"desired"`
}

// AgentHandler exposes the node-agent protocol. It accepts only clients with
// a verified certificate and one of the configured controller DNS SANs.
func AgentHandler(agent NodeAgent, controllerIDs []string) http.Handler {
	controllers := slices.Clone(controllerIDs)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/containers", func(w http.ResponseWriter, r *http.Request) {
		report, err := agent.Observe(r.Context())
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		containers := make([]ContainerState, 0, len(report))
		for _, state := range report {
			containers = append(containers, state)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(containers)
	})
	mux.HandleFunc("POST /v1/placements", func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, agentMessageLimit)
		var req placements
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&req); err != nil || req.Term == 0 || req.Desired == nil {
			http.Error(w, "invalid placements request", http.StatusBadRequest)
			return
		}
		if err := dec.Decode(new(json.RawMessage)); err != io.EOF {
			http.Error(w, "invalid placements request", http.StatusBadRequest)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
		defer cancel()
		if err := agent.Apply(ctx, req.Term, req.Desired); err != nil {
			if errors.Is(err, ErrStaleTerm) {
				http.Error(w, err.Error(), http.StatusConflict)
			} else {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
			}
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hasClientIdentity(r, controllers) {
			mux.ServeHTTP(w, r)
			return
		}
		http.Error(w, "controller identity required", http.StatusForbidden)
	})
}

// AgentHandlerWithTelemetry adds read-only routes for a collector identity.
func AgentHandlerWithTelemetry(agent NodeAgent, telemetry TelemetrySource, controllerIDs, readerIDs []string) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/", AgentHandler(agent, controllerIDs))
	readers := slices.Clone(readerIDs)
	handle := func(fn http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if !hasClientIdentity(r, readers) {
				http.Error(w, "telemetry reader identity required", http.StatusForbidden)
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
			defer cancel()
			fn(w, r.WithContext(ctx))
		}
	}
	mux.HandleFunc("GET /v1/telemetry", handle(func(w http.ResponseWriter, r *http.Request) {
		sample, err := telemetry.Sample(r.Context())
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		writeJSON(w, http.StatusOK, sample)
	}))
	mux.HandleFunc("GET /v1/telemetry/containers/{id}/logs", handle(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		since, sinceErr := time.Parse(time.RFC3339Nano, q.Get("since"))
		until, untilErr := time.Parse(time.RFC3339Nano, q.Get("until"))
		limit, limitErr := strconv.Atoi(q.Get("limit"))
		if sinceErr != nil || untilErr != nil || limitErr != nil || !since.Before(until) || limit < 1 || limit > 2000 {
			http.Error(w, "invalid log window or limit", http.StatusBadRequest)
			return
		}
		logs, err := telemetry.Logs(r.Context(), r.PathValue("id"), since, until, limit)
		if errors.Is(err, ErrContainerNotFound) {
			http.Error(w, err.Error(), http.StatusNotFound)
		} else if errors.Is(err, ErrLogWindowTooLarge) {
			http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
		} else if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
		} else {
			writeJSON(w, http.StatusOK, logs)
		}
	}))
	return mux
}

func hasClientIdentity(r *http.Request, allowed []string) bool {
	if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 {
		return false
	}
	leaf := r.TLS.VerifiedChains[0][0]
	for _, id := range allowed {
		if slices.Contains(leaf.DNSNames, id) {
			return true
		}
	}
	return false
}

// RemoteAgent implements NodeAgent over mutual TLS.
type RemoteAgent struct {
	endpoint string
	client   *http.Client
}

var _ NodeAgent = (*RemoteAgent)(nil)

func NewRemoteAgent(endpoint string, config *tls.Config) (*RemoteAgent, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || (u.Path != "" && u.Path != "/") ||
		u.RawQuery != "" || u.Fragment != "" || u.User != nil || config == nil || config.InsecureSkipVerify {
		return nil, errors.New("orchestrator: agent requires an HTTPS origin and TLS verification")
	}
	transport := &http.Transport{
		TLSClientConfig: config.Clone(), TLSHandshakeTimeout: 5 * time.Second, IdleConnTimeout: 90 * time.Second,
	}
	return &RemoteAgent{endpoint: strings.TrimSuffix(endpoint, "/"), client: &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func (a *RemoteAgent) Close() { a.client.CloseIdleConnections() }

func (a *RemoteAgent) Observe(ctx context.Context) (map[ReplicaID]ContainerState, error) {
	var containers []ContainerState
	if err := a.readJSON(ctx, "/v1/containers", &containers); err != nil {
		return nil, err
	}
	if containers == nil {
		return nil, errors.New("orchestrator: missing agent container report")
	}
	report := make(map[ReplicaID]ContainerState, len(containers))
	for _, state := range containers {
		if _, exists := report[state.ReplicaID]; exists {
			return nil, errors.New("orchestrator: agent reported duplicate replica")
		}
		report[state.ReplicaID] = state
	}
	return report, nil
}

func (a *RemoteAgent) Sample(ctx context.Context) (NodeTelemetry, error) {
	var sample NodeTelemetry
	err := a.readJSON(ctx, "/v1/telemetry", &sample)
	return sample, err
}

func (a *RemoteAgent) Logs(ctx context.Context, id string, since, until time.Time, limit int) ([]ContainerLog, error) {
	query := url.Values{"since": {since.Format(time.RFC3339Nano)}, "until": {until.Format(time.RFC3339Nano)}, "limit": {strconv.Itoa(limit)}}
	var logs []ContainerLog
	err := a.readJSON(ctx, "/v1/telemetry/containers/"+url.PathEscape(id)+"/logs?"+query.Encode(), &logs)
	return logs, err
}

func (a *RemoteAgent) readJSON(ctx context.Context, path string, into any) error {
	resp, err := a.call(ctx, http.MethodGet, path, nil, http.StatusOK)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, agentMessageLimit+1))
	if err != nil {
		return err
	}
	if len(data) > agentMessageLimit {
		return errors.New("orchestrator: agent response is too large")
	}
	return json.Unmarshal(data, into)
}

func (a *RemoteAgent) Apply(ctx context.Context, term uint64, desired []ContainerSpec) error {
	if desired == nil {
		desired = []ContainerSpec{}
	}
	body, err := json.Marshal(placements{Term: term, Desired: desired})
	if err != nil {
		return err
	}
	if len(body) > agentMessageLimit {
		return errors.New("orchestrator: agent request is too large")
	}
	resp, err := a.call(ctx, http.MethodPost, "/v1/placements", bytes.NewReader(body), http.StatusNoContent)
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

func (a *RemoteAgent) call(ctx context.Context, method, path string, body io.Reader, expected int) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, a.endpoint+path, body)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == expected {
		return resp, nil
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusConflict {
		return nil, ErrStaleTerm
	}
	if resp.StatusCode == http.StatusRequestEntityTooLarge && method == http.MethodGet {
		return nil, ErrLogWindowTooLarge
	}
	detail, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
	return nil, fmt.Errorf("orchestrator: agent returned %s: %s", resp.Status, strings.TrimSpace(string(detail)))
}
