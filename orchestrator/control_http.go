package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"time"

	"github.com/apadewar/nimbus/consensus"
)

// ControlHandler serves the public workload API. Operators may submit specs.
// Remediators may read status and call only the three remediation actions.
func ControlHandler(controller *Controller, operatorIDs, remediatorIDs []string) http.Handler {
	return ControlHandlerWithReaders(controller, operatorIDs, remediatorIDs, nil)
}

// ClusterOverview is the read-only state needed by the dashboard.
type ClusterOverview struct {
	LeaderID  string           `json:"leader_id"`
	Term      uint64           `json:"term"`
	Members   []string         `json:"members"`
	Workloads []WorkloadStatus `json:"workloads"`
}

func ControlHandlerWithReaders(controller *Controller, operatorIDs, remediatorIDs, telemetryReaderIDs []string) http.Handler {
	operators := slices.Clone(operatorIDs)
	readers := append(slices.Clone(operatorIDs), remediatorIDs...)
	viewers := append(slices.Clone(readers), telemetryReaderIDs...)
	handle := func(allowed []string, fn func(http.ResponseWriter, *http.Request) error) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if !hasClientIdentity(r, allowed) {
				writeJSON(w, http.StatusForbidden, map[string]string{"error": "authorized client certificate required"})
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
			defer cancel()
			if err := fn(w, r.WithContext(ctx)); err != nil {
				writeControlError(w, err, controller.store.ClusterStatus().LeaderID)
			}
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/cluster", handle(viewers, func(w http.ResponseWriter, r *http.Request) error {
		workloads, err := controller.workloads(r.Context())
		if err != nil {
			return err
		}
		info := controller.store.ClusterStatus()
		if info.Role != consensus.Leader {
			return consensus.ErrNotLeader
		}
		view := ClusterOverview{LeaderID: info.LeaderID, Term: info.Term, Members: info.Members, Workloads: make([]WorkloadStatus, 0, len(workloads))}
		for _, workload := range workloads {
			view.Workloads = append(view.Workloads, workload.WorkloadStatus)
		}
		writeJSON(w, http.StatusOK, view)
		return nil
	}))
	mux.HandleFunc("PUT /v1/workloads/{id}", handle(operators, func(w http.ResponseWriter, r *http.Request) error {
		var spec WorkloadSpec
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&spec); err != nil {
			return ErrInvalidSpec
		}
		if err := dec.Decode(new(json.RawMessage)); err != io.EOF {
			return ErrInvalidSpec
		}
		if spec.ID != "" && spec.ID != r.PathValue("id") {
			return ErrInvalidSpec
		}
		spec.ID = r.PathValue("id")
		if err := controller.SubmitWorkload(r.Context(), spec); err != nil {
			return err
		}
		w.WriteHeader(http.StatusAccepted)
		return nil
	}))
	mux.HandleFunc("GET /v1/workloads/{id}", handle(readers, func(w http.ResponseWriter, r *http.Request) error {
		workload, err := controller.GetWorkloadStatus(r.Context(), r.PathValue("id"))
		if err != nil {
			return err
		}
		writeJSON(w, http.StatusOK, workload)
		return nil
	}))
	action := func(fn func(context.Context, string) error) http.HandlerFunc {
		return handle(readers, func(w http.ResponseWriter, r *http.Request) error {
			if err := fn(r.Context(), r.PathValue("id")); err != nil {
				return err
			}
			w.WriteHeader(http.StatusAccepted)
			return nil
		})
	}
	mux.HandleFunc("POST /v1/containers/{id}/restart", action(controller.Restart))
	mux.HandleFunc("POST /v1/workloads/{id}/reschedule", action(controller.Reschedule))
	mux.HandleFunc("POST /v1/workloads/{id}/rollback", action(controller.RollBack))
	return mux
}

func writeControlError(w http.ResponseWriter, err error, leader string) {
	code, message := http.StatusInternalServerError, "control plane error"
	switch {
	case errors.Is(err, ErrInvalidSpec):
		code, message = http.StatusBadRequest, err.Error()
	case errors.Is(err, ErrWorkloadNotFound), errors.Is(err, ErrContainerNotFound):
		code, message = http.StatusNotFound, err.Error()
	case errors.Is(err, ErrNoRollbackImage), errors.Is(err, ErrInactiveWorkload):
		code, message = http.StatusConflict, err.Error()
	case errors.Is(err, consensus.ErrNotLeader):
		code, message = http.StatusServiceUnavailable, "send the request to the current leader"
		if leader != "" {
			w.Header().Set("X-Nimbus-Leader", leader)
		}
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		code, message = http.StatusGatewayTimeout, "request interrupted; a submitted change may have committed"
	default:
		slog.Error("control API request failed", "error", err)
	}
	writeJSON(w, code, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
