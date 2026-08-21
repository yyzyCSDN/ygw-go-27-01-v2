package controlplane

import (
	"encoding/json"
	"io"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"example.com/pipelineflow/internal/model"
	"example.com/pipelineflow/internal/observability"
)

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	now := s.now().UTC()
	health := observability.SummarizeHealth([]observability.Component{
		{Name: "journal", State: observability.StateReady, CheckedAt: now},
		{Name: "registry", State: observability.StateReady, CheckedAt: now},
		{Name: "replica", State: observability.StateReady, CheckedAt: now},
	}, now)
	writeJSON(w, http.StatusOK, health)
}

func (s *Server) listTopics(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"items": s.svc.ListTopics(r.Context())})
}

func (s *Server) createTopic(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Name          string `json:"name"`
		Tenant        string `json:"tenant"`
		Partitions    int    `json:"partitions"`
		Replication   int    `json:"replication"`
		MaxMessageBytes int64 `json:"max_message_bytes"`
		Retention     struct {
			KeepBytes       int64 `json:"keep_bytes"`
			KeepDurationNs  int64 `json:"keep_duration_ns"`
		} `json:"retention"`
	}
	if err := decodeJSON(r, &request); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	config := model.TopicConfig{
		Name: request.Name, Tenant: model.TenantID(request.Tenant),
		Partitions: request.Partitions, Replication: request.Replication,
		MaxMessageBytes: request.MaxMessageBytes,
		Retention: model.Retention{
			KeepBytes: request.Retention.KeepBytes,
			KeepDuration: timeDuration(request.Retention.KeepDurationNs),
		},
	}
	if err := s.svc.CreateTopic(r.Context(), config); err != nil {
		writeError(w, http.StatusUnprocessableEntity, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"name": request.Name})
}

func (s *Server) listPartitions(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"items": s.svc.ListPartitions(r.Context(), r.URL.Query().Get("topic"))})
}

func (s *Server) listGroups(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"items": s.svc.Groups(r.Context())})
}

func (s *Server) registerGroup(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Group  string `json:"group"`
		Topic  string `json:"topic"`
		Member string `json:"member"`
	}
	if err := decodeJSON(r, &request); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if err := s.svc.RegisterConsumer(r.Context(), request.Group, request.Topic, request.Member); err != nil {
		writeError(w, http.StatusUnprocessableEntity, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"group": request.Group})
}

func (s *Server) listPeers(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"items": s.svc.Peers(r.Context())})
}

func (s *Server) metrics(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"items": s.svc.Metrics(r.Context())})
}

func (s *Server) lag(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"items": s.svc.Lag(r.Context(), r.URL.Query().Get("group"))})
}

func (s *Server) snapshot(w http.ResponseWriter, r *http.Request) {
	snapshot, err := s.svc.Snapshot(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, snapshot)
}

func decodeJSON(r *http.Request, target any) error {
	decoder := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	decoder.DisallowUnknownFields()
	return decoder.Decode(target)
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
}

func timeDuration(ns int64) (d time.Duration) {
	if ns <= 0 {
		return 0
	}
	return time.Duration(ns)
}

var _ = chi.URLParam
