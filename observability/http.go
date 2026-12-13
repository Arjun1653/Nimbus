package observability

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/apadewar/nimbus/orchestrator"
)

// ClusterReader follows the L3 read-only HTTPS contract.
type ClusterReader struct {
	origins []string
	client  *http.Client
}

func NewClusterReader(origins []string, config *tls.Config) (*ClusterReader, error) {
	if len(origins) == 0 || config == nil || config.InsecureSkipVerify {
		return nil, errors.New("verified TLS and at least one control-plane HTTPS origin are required")
	}
	for _, origin := range origins {
		u, err := url.Parse(origin)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
			return nil, fmt.Errorf("invalid control-plane origin %q", origin)
		}
	}
	return &ClusterReader{origins: slices.Clone(origins), client: &http.Client{
		Transport:     &http.Transport{TLSClientConfig: config.Clone(), IdleConnTimeout: time.Minute},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func (r *ClusterReader) Close() { r.client.CloseIdleConnections() }

func (r *ClusterReader) Read(ctx context.Context) (orchestrator.ClusterOverview, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan orchestrator.ClusterOverview, len(r.origins))
	for _, origin := range r.origins {
		go func() { results <- r.read(ctx, origin) }()
	}
	for range r.origins {
		select {
		case <-ctx.Done():
			return orchestrator.ClusterOverview{}, ctx.Err()
		case view := <-results:
			if view.LeaderID != "" {
				return view, nil
			}
		}
	}
	return orchestrator.ClusterOverview{}, errors.New("no control-plane leader returned cluster status")
}

func (r *ClusterReader) read(ctx context.Context, origin string) orchestrator.ClusterOverview {
	var view orchestrator.ClusterOverview
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSuffix(origin, "/")+"/v1/cluster", nil)
	if err != nil {
		return view
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return view
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&view) != nil {
		return orchestrator.ClusterOverview{}
	}
	return view
}

// Handler serves the query API and the optional same-origin dashboard.
// The hosting listener must verify TLS client certificates.
func Handler(store QueryAPI, snapshot func() Snapshot, dashboard fs.FS, readerIDs []string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/overview", func(w http.ResponseWriter, _ *http.Request) {
		respond(w, http.StatusOK, snapshot())
	})
	mux.HandleFunc("GET /v1/metrics", func(w http.ResponseWriter, r *http.Request) {
		window, limit, err := readQuery(r)
		var result Results[MetricPoint]
		if err == nil {
			q := r.URL.Query()
			result, err = store.QueryMetrics(r.Context(), MetricQuery{
				NodeID: q.Get("node"), Metric: q.Get("metric"), ContainerID: q.Get("container"),
				WorkloadID: q.Get("workload"), TimeRange: window, Limit: limit,
			})
		}
		writeQuery(w, result, err)
	})
	mux.HandleFunc("GET /v1/logs", func(w http.ResponseWriter, r *http.Request) {
		window, limit, err := readQuery(r)
		var result Results[LogEntry]
		if err == nil {
			result, err = store.QueryLogs(r.Context(), LogQuery{ContainerID: r.URL.Query().Get("container"), TimeRange: window, Limit: limit})
		}
		writeQuery(w, result, err)
	})
	if dashboard != nil {
		mux.Handle("GET /", http.FileServer(http.FS(dashboard)))
	}
	allowed := slices.Clone(readerIDs)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS != nil && len(r.TLS.VerifiedChains) > 0 {
			for _, id := range allowed {
				if slices.Contains(r.TLS.VerifiedChains[0][0].DNSNames, id) {
					mux.ServeHTTP(w, r)
					return
				}
			}
		}
		respond(w, http.StatusForbidden, map[string]string{"error": "telemetry reader certificate required"})
	})
}

func readQuery(r *http.Request) (TimeRange, int, error) {
	q := r.URL.Query()
	start, startErr := time.Parse(time.RFC3339Nano, q.Get("start"))
	end, endErr := time.Parse(time.RFC3339Nano, q.Get("end"))
	limit := 0
	var err error
	if q.Has("limit") {
		limit, err = strconv.Atoi(q.Get("limit"))
		if limit <= 0 {
			return TimeRange{}, 0, ErrInvalidQuery
		}
	}
	if startErr != nil || endErr != nil || err != nil {
		return TimeRange{}, 0, ErrInvalidQuery
	}
	return TimeRange{Start: start, End: end}, limit, nil
}

func writeQuery(w http.ResponseWriter, result any, err error) {
	if err == nil {
		respond(w, http.StatusOK, result)
		return
	}
	if errors.Is(err, ErrInvalidQuery) {
		respond(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	respond(w, http.StatusInternalServerError, map[string]string{"error": "telemetry query failed"})
}

func respond(w http.ResponseWriter, code int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(value)
}
