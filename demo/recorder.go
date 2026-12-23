package demo

import (
	"reflect"
	"time"

	"github.com/sankrantisrikar/workflow-engine/bank"
	"github.com/sankrantisrikar/workflow-engine/server"
)

type refusal = server.Refusal

// Frame is one moment of the recording. It holds only counts. The page takes that many
// events from the full histories.
type Frame struct {
	At       int64          `json:"at"`
	ServerUp bool           `json:"server_up"`
	Workers  []Worker       `json:"workers"`
	Events   map[string]int `json:"events"` // By order.
	Bank     int            `json:"bank"`
	Refusals int            `json:"refusals"`
	Busy     bool           `json:"busy"`
}

// Mark says when a guided action began.
type Mark struct {
	At     int64  `json:"at"`
	Action string `json:"action"`
}

// Recording is a whole session.
type Recording struct {
	Frames   []Frame      `json:"frames"`
	Marks    []Mark       `json:"marks"`
	Runs     []Run        `json:"runs"`
	Bank     []bank.Entry `json:"bank"`
	Refusals []refusal    `json:"refusals"`
}

const maxFrames = 20_000 // A demo that runs for days must not fill the memory.

type recorder struct {
	frames []Frame
	marks  []Mark
}

// add keeps the state if something changed.
func (r *recorder) add(s State) {
	f := Frame{At: s.Now, ServerUp: s.ServerUp, Workers: s.Workers, Events: map[string]int{},
		Bank: len(s.Bank), Refusals: len(s.Refusals), Busy: s.Busy}
	for _, run := range s.Runs {
		f.Events[run.ID] = len(run.Events)
	}
	if n := len(r.frames); n > 0 {
		last := r.frames[n-1]
		last.At = f.At
		if reflect.DeepEqual(last, f) || n >= maxFrames {
			return
		}
	}
	r.frames = append(r.frames, f)
}

// mark is called while the state is locked, right after Busy became true.
func (r *recorder) mark(action string) {
	last := r.frames[len(r.frames)-1]
	last.Busy = true
	last.At = time.Now().UnixMilli()
	r.frames = append(r.frames, last)
	r.marks = append(r.marks, Mark{At: last.At, Action: action})
}

func (r *recorder) result(s State) Recording {
	return Recording{Frames: r.frames, Marks: r.marks, Runs: s.Runs, Bank: s.Bank, Refusals: s.Refusals}
}
