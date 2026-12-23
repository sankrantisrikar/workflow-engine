package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/sankrantisrikar/workflow-engine/engine"
	"github.com/sankrantisrikar/workflow-engine/flow"
	"github.com/sankrantisrikar/workflow-engine/store"
)

const (
	maxBody = 1 << 20
	maxWait = 30 * time.Second
)

// StartRequest begins a run.
type StartRequest struct {
	ID       string          `json:"id"`
	Workflow string          `json:"workflow"`
	Version  int             `json:"version"` // 0: the highest.
	Input    json.RawMessage `json:"input"`
}

// ClaimRequest asks for a task.
type ClaimRequest struct {
	Worker string   `json:"worker"`
	Kinds  []string `json:"kinds"`
	WaitMs int64    `json:"wait_ms"`
}

// Report is what a worker says about its lease.
type Report struct {
	Worker    string          `json:"worker"`
	Lease     store.Lease     `json:"lease"`
	Output    json.RawMessage `json:"output,omitempty"`
	Message   string          `json:"message,omitempty"`
	Permanent bool            `json:"permanent,omitempty"`
}

// RunView is the answer for one run.
type RunView struct {
	Definition flow.Definition `json:"definition"`
	Events     []engine.Event  `json:"events"`
}

// Handler serves the API. It has no login, so it must not be reachable from other machines.
// Requests that a browser sends for another website are refused.
func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/definitions", answer(func(r *http.Request, text json.RawMessage) (any, error) {
		d, err := flow.Parse(text)
		if err != nil {
			return nil, err
		}
		return nil, s.Define(d)
	}))
	mux.HandleFunc("POST /v1/runs", answer(func(r *http.Request, q StartRequest) (any, error) {
		return nil, s.Start(q.ID, q.Workflow, q.Version, q.Input)
	}))
	mux.HandleFunc("POST /v1/runs/{id}/cancel", answer(func(r *http.Request, _ struct{}) (any, error) {
		return nil, s.Cancel(r.PathValue("id"))
	}))
	mux.HandleFunc("GET /v1/runs/{id}", answer(func(r *http.Request, _ struct{}) (any, error) {
		d, history, err := s.Run(r.PathValue("id"))
		return RunView{d, history}, err
	}))
	mux.HandleFunc("GET /v1/status", answer(func(*http.Request, struct{}) (any, error) { return s.Status() }))
	mux.HandleFunc("POST /v1/claim", answer(func(r *http.Request, q ClaimRequest) (any, error) {
		wait := min(time.Duration(q.WaitMs)*time.Millisecond, maxWait)
		ctx, cancel := context.WithTimeout(r.Context(), wait)
		defer cancel()
		return s.Claim(ctx, q.Worker, q.Kinds)
	}))
	mux.HandleFunc("POST /v1/extend", answer(func(r *http.Request, q Report) (any, error) {
		return nil, s.Extend(r.Context(), q.Worker, q.Lease)
	}))
	mux.HandleFunc("POST /v1/complete", answer(func(r *http.Request, q Report) (any, error) {
		return nil, s.Complete(r.Context(), q.Worker, q.Lease, q.Output)
	}))
	mux.HandleFunc("POST /v1/fail", answer(func(r *http.Request, q Report) (any, error) {
		return nil, s.Fail(r.Context(), q.Worker, q.Lease, q.Message, q.Permanent)
	}))
	return http.NewCrossOriginProtection().Handler(mux)
}

// answer reads the JSON body, calls the function and writes the result.
func answer[Q any](do func(*http.Request, Q) (any, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var q Q
		if r.Method == http.MethodPost {
			if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody)).Decode(&q); err != nil {
				reply(w, http.StatusBadRequest, map[string]string{"error": "the body is not valid: " + err.Error()})
				return
			}
		}
		result, err := do(r, q)
		if err != nil {
			reply(w, statusOf(err), map[string]string{"error": err.Error()})
			return
		}
		reply(w, http.StatusOK, result)
	}
}

func statusOf(err error) int {
	switch {
	case errors.Is(err, engine.ErrLeaseLost):
		return http.StatusGone
	case errors.Is(err, store.ErrNotFound):
		return http.StatusNotFound
	case errors.Is(err, store.ErrConflict), errors.Is(err, engine.ErrRunOver):
		return http.StatusConflict
	case errors.Is(err, ErrStopped), errors.Is(err, store.ErrDatabase):
		return http.StatusServiceUnavailable
	}
	return http.StatusBadRequest
}

func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(body)
}
