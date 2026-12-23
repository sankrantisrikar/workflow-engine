// Package client talks to the server over HTTP.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/sankrantisrikar/workflow-engine/engine"
	"github.com/sankrantisrikar/workflow-engine/flow"
	"github.com/sankrantisrikar/workflow-engine/server"
	"github.com/sankrantisrikar/workflow-engine/store"
)

const (
	claimWait = 5 * time.Second
	timeout   = 10 * time.Second
)

// Client is safe for use by several goroutines.
type Client struct {
	base string
	http *http.Client
}

// New returns a client for a base address such as http://127.0.0.1:7000.
func New(base string) *Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = 256 // One open connection for each busy worker slot.
	return &Client{base: base, http: &http.Client{Transport: transport, Timeout: timeout}}
}

func (c *Client) call(ctx context.Context, method, path string, body, result any) error {
	text, err := json.Marshal(body)
	if err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, method, c.base+path, bytes.NewReader(text))
	if err != nil {
		return err
	}
	answer, err := c.http.Do(request)
	if err != nil {
		return err
	}
	defer answer.Body.Close()
	if answer.StatusCode == http.StatusGone {
		return engine.ErrLeaseLost
	}
	if answer.StatusCode != http.StatusOK {
		var problem struct{ Error string }
		json.NewDecoder(answer.Body).Decode(&problem)
		return fmt.Errorf("%s %s: %s: %s", method, path, answer.Status, problem.Error)
	}
	if result == nil {
		return nil
	}
	return json.NewDecoder(answer.Body).Decode(result)
}

func (c *Client) post(ctx context.Context, path string, body, result any) error {
	return c.call(ctx, http.MethodPost, path, body, result)
}

// Define stores a workflow version.
func (c *Client) Define(ctx context.Context, d flow.Definition) error {
	return c.post(ctx, "/v1/definitions", d, nil)
}

// Start begins a run. Repeating the call with the same ID is safe.
func (c *Client) Start(ctx context.Context, r server.StartRequest) error {
	return c.post(ctx, "/v1/runs", r, nil)
}

// Cancel ends a run.
func (c *Client) Cancel(ctx context.Context, run string) error {
	return c.post(ctx, "/v1/runs/"+run+"/cancel", struct{}{}, nil)
}

// Run returns the definition and the history of a run.
func (c *Client) Run(ctx context.Context, run string) (view server.RunView, err error) {
	return view, c.call(ctx, http.MethodGet, "/v1/runs/"+run, nil, &view)
}

// Status returns the overview.
func (c *Client) Status(ctx context.Context) (s server.Status, err error) {
	return s, c.call(ctx, http.MethodGet, "/v1/status", nil, &s)
}

// Claim asks for a task and waits a few seconds for one. Nil means: ask again.
func (c *Client) Claim(ctx context.Context, worker string, kinds []string) (job *store.Job, err error) {
	return job, c.post(ctx, "/v1/claim", server.ClaimRequest{Worker: worker, Kinds: kinds, WaitMs: claimWait.Milliseconds()}, &job)
}

// Extend keeps a lease alive.
func (c *Client) Extend(ctx context.Context, worker string, l store.Lease) error {
	return c.post(ctx, "/v1/extend", server.Report{Worker: worker, Lease: l}, nil)
}

// Complete stores the result of a task.
func (c *Client) Complete(ctx context.Context, worker string, l store.Lease, output json.RawMessage) error {
	return c.post(ctx, "/v1/complete", server.Report{Worker: worker, Lease: l, Output: output}, nil)
}

// Fail ends an attempt with an error.
func (c *Client) Fail(ctx context.Context, worker string, l store.Lease, message string, permanent bool) error {
	return c.post(ctx, "/v1/fail", server.Report{Worker: worker, Lease: l, Message: message, Permanent: permanent}, nil)
}
