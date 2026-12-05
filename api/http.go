package api

import (
	"context"
	"encoding/json"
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
	mux.HandleFunc("POST /v1/rules", s.updateRules)
	mux.HandleFunc("GET /v1/rules", s.getRules)
	mux.HandleFunc("POST /v1/suppressions/reap", s.reap)
	mux.HandleFunc("GET /v1/suppressions/aggregates/{key}", s.explainAggregate)
	mux.HandleFunc("GET /v1/suppressions/deliveries/{id}", s.explainDelivery)
	mux.HandleFunc("POST /v1/dispatch", s.dispatch)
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
func (s Server) updateRules(w http.ResponseWriter, r *http.Request) {
	var rules model.RuleSet
	if !decode(w, r, &rules) {
		return
	}
	saved, err := s.Service.UpdateRules(rules)
	if err != nil {
		problem(w, err)
		return
	}
	write(w, http.StatusOK, saved)
}
func (s Server) getRules(w http.ResponseWriter, r *http.Request) {
	rules, err := s.Service.CurrentRules()
	if err != nil {
		problem(w, err)
		return
	}
	write(w, http.StatusOK, rules)
}
func (s Server) reap(w http.ResponseWriter, r *http.Request) {
	res, err := s.Service.ReapSilences()
	if err != nil {
		problem(w, err)
		return
	}
	write(w, http.StatusOK, res)
}
func (s Server) explainAggregate(w http.ResponseWriter, r *http.Request) {
	explanations, err := s.Service.ExplainAggregateSuppression(r.PathValue("key"))
	if err != nil {
		problem(w, err)
		return
	}
	write(w, http.StatusOK, map[string]any{"aggregate_key": r.PathValue("key"), "explanations": explanations})
}
func (s Server) explainDelivery(w http.ResponseWriter, r *http.Request) {
	explanation, err := s.Service.ExplainSuppression(r.PathValue("id"))
	if err != nil {
		problem(w, err)
		return
	}
	write(w, http.StatusOK, explanation)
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
