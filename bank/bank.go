// Package bank is a pretend payment service. No money moves. It shows both kinds of outside
// services: payments honour an idempotency key, letters do not.
package bank

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// Request asks for a payment or a letter.
type Request struct {
	Key     string `json:"key"`
	Cents   int    `json:"cents"`
	Worker  string `json:"worker"`
	Attempt int    `json:"attempt"`
}

// Entry is one request that the service received.
type Entry struct {
	Request
	At       int64  `json:"at"`
	What     string `json:"what"` // payment or letter
	Receipt  string `json:"receipt"`
	Repeated bool   `json:"repeated"` // The key was known, so no second payment was made.
}

// Bank keeps everything in memory. In the demo and the tests it is never killed.
type Bank struct {
	mu       sync.Mutex
	entries  []Entry
	payments map[string]Entry // By key.
}

// New returns an empty bank.
func New() *Bank { return &Bank{payments: map[string]Entry{}} }

// ErrKeyReused means that a known key came with another amount.
var ErrKeyReused = errors.New("this key was used for a different amount")

// Pay makes one payment per key. A repeated key gets the first receipt again.
func (b *Bank) Pay(r Request) (Entry, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	first, known := b.payments[r.Key]
	if known && first.Cents != r.Cents {
		return Entry{}, ErrKeyReused
	}
	e := Entry{Request: r, At: time.Now().UnixMilli(), What: "payment", Repeated: known}
	if known {
		e.Receipt = first.Receipt
	} else {
		e.Receipt = fmt.Sprintf("P-%04d", len(b.payments)+1)
		b.payments[r.Key] = e
	}
	b.entries = append(b.entries, e)
	return e, nil
}

// Letter is sent each time, whatever the key says.
func (b *Bank) Letter(r Request) Entry {
	b.mu.Lock()
	defer b.mu.Unlock()
	e := Entry{Request: r, At: time.Now().UnixMilli(), What: "letter", Receipt: fmt.Sprintf("L-%04d", len(b.entries)+1)}
	b.entries = append(b.entries, e)
	return e
}

// Entries returns all requests in the order they came.
func (b *Bank) Entries() []Entry {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]Entry{}, b.entries...)
}

// Handler serves POST /pay and POST /letter.
func (b *Bank) Handler() http.Handler {
	mux := http.NewServeMux()
	serve := func(do func(Request) (Entry, error)) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			var q Request
			if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&q); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			e, err := do(q)
			if err != nil {
				http.Error(w, err.Error(), http.StatusConflict)
				return
			}
			json.NewEncoder(w).Encode(e)
		}
	}
	mux.HandleFunc("POST /pay", serve(b.Pay))
	mux.HandleFunc("POST /letter", serve(func(r Request) (Entry, error) { return b.Letter(r), nil }))
	return http.NewCrossOriginProtection().Handler(mux)
}

// Client calls the bank over HTTP.
type Client struct{ Base string }

// Pay asks for a payment.
func (c Client) Pay(ctx context.Context, r Request) (Entry, error) { return c.post(ctx, "/pay", r) }

// Letter asks for a letter.
func (c Client) Letter(ctx context.Context, r Request) (Entry, error) {
	return c.post(ctx, "/letter", r)
}

func (c Client) post(ctx context.Context, path string, r Request) (e Entry, err error) {
	text, err := json.Marshal(r)
	if err != nil {
		return e, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.Base+path, bytes.NewReader(text))
	if err != nil {
		return e, err
	}
	answer, err := http.DefaultClient.Do(request)
	if err != nil {
		return e, err
	}
	defer answer.Body.Close()
	if answer.StatusCode != http.StatusOK {
		return e, fmt.Errorf("bank: %s", answer.Status)
	}
	return e, json.NewDecoder(answer.Body).Decode(&e)
}
