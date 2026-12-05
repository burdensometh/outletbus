package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"outletbus/model"
	"outletbus/service"
)

type Server struct{ Service *service.Service }

func (s Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/targets/{audience}", s.targets)
	mux.HandleFunc("POST /v1/notices", s.publish)
	mux.HandleFunc("POST /v1/notices/{id}/retract", s.retract)
	mux.HandleFunc("POST /v1/dispatch", s.dispatch)
	mux.HandleFunc("POST /v1/backfill", s.backfill)
	mux.HandleFunc("GET /v1/backfill", s.backfillStatus)
	mux.HandleFunc("GET /v1/state", s.state)
	mux.HandleFunc("GET /v1/history/{key}", s.history)
	mux.HandleFunc("GET /v1/audit", s.audit)
	return mux
}
func (s Server) targets(w http.ResponseWriter, r *http.Request) {
	var targets []model.Target
	if !decode(w, r, &targets) {
		return
	}
	if err := s.Service.ConfigureTargets(r.PathValue("audience"), targets); err != nil {
		problem(w, err)
		return
	}
	write(w, http.StatusOK, map[string]any{"targets": len(targets)})
}
func (s Server) publish(w http.ResponseWriter, r *http.Request) {
	var n model.SourceNotice
	if !decode(w, r, &n) {
		return
	}
	a, err := s.Service.Publish(n)
	if err != nil {
		problem(w, err)
		return
	}
	write(w, http.StatusCreated, a)
}
func (s Server) retract(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Reason string `json:"reason"`
	}
	if !decode(w, r, &body) {
		return
	}
	a, err := s.Service.Retract(r.PathValue("id"), body.Reason)
	if err != nil {
		problem(w, err)
		return
	}
	write(w, http.StatusOK, a)
}
func (s Server) dispatch(w http.ResponseWriter, r *http.Request) {
	n, err := s.Service.Dispatch(context.Background(), 32)
	if err != nil {
		problem(w, err)
		return
	}
	write(w, http.StatusOK, map[string]int{"processed": n})
}

// backfill runs the online v2 -> v3 target-index backfill to completion.
// The optional JSON body {"batch": N} sets the watermark batch size.
func (s Server) backfill(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Batch int `json:"batch"`
	}
	if r.Body != nil {
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil && err != io.EOF {
			problem(w, err)
			return
		}
	}
	report, err := s.Service.BackfillIndex(r.Context(), body.Batch)
	if err != nil {
		problem(w, err)
		return
	}
	write(w, http.StatusOK, report)
}

func (s Server) backfillStatus(w http.ResponseWriter, r *http.Request) {
	status, marker, err := s.Service.IndexBackfillStatus()
	if err != nil {
		problem(w, err)
		return
	}
	stats, err := s.Service.IndexStats()
	if err != nil {
		problem(w, err)
		return
	}
	write(w, http.StatusOK, map[string]any{"marker_present": marker, "backfill": status, "index": stats})
}
func (s Server) state(w http.ResponseWriter, r *http.Request) {
	v, err := s.Service.Snapshot()
	if err != nil {
		problem(w, err)
		return
	}
	write(w, http.StatusOK, v)
}
func (s Server) history(w http.ResponseWriter, r *http.Request) {
	v, err := s.Service.Timeline(r.PathValue("key"))
	if err != nil {
		problem(w, err)
		return
	}
	write(w, http.StatusOK, v)
}
func (s Server) audit(w http.ResponseWriter, r *http.Request) {
	v, err := s.Service.Audit()
	if err != nil {
		problem(w, err)
		return
	}
	write(w, http.StatusOK, v)
}
func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		problem(w, err)
		return false
	}
	return true
}
func problem(w http.ResponseWriter, err error) {
	code := http.StatusBadRequest
	if strings.Contains(err.Error(), "unknown") {
		code = http.StatusNotFound
	}
	write(w, code, map[string]string{"error": err.Error()})
}
func write(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
