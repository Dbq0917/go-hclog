// Copyright IBM Corp. 2017, 2026
// SPDX-License-Identifier: MIT

package hclog

import (
	"time"
)

// SampledDroppedKey is the key used for the key/value pair attached to the
// first log entry of a new sampling window, reporting how many entries with
// the same level and message were dropped during the previous window.
const SampledDroppedKey = "dropped_logs"

// SampleOptions configures time-window based sampling of repeated log
// entries. Sampling is keyed on the combination of level and message: within
// each window the first MaxPerWindow entries are emitted as usual, any
// further entries are dropped and counted. The first entry emitted in the
// next window carries the number of dropped entries from the previous
// window as an additional key/value pair (see SampledDroppedKey).
//
// Entries at Error level or above are never sampled, so that a message that
// matters for debugging is always emitted.
type SampleOptions struct {
	// Window is the length of the sampling window. Must be greater than
	// zero for sampling to be enabled.
	Window time.Duration

	// MaxPerWindow is the maximum number of entries with the same level
	// and message that are emitted within a single window. Must be greater
	// than zero for sampling to be enabled.
	MaxPerWindow uint64
}

// sampleKey identifies a stream of identical log entries for sampling.
type sampleKey struct {
	level Level
	msg   string
}

// sampleWindow tracks the sampling state of a single sampleKey within the
// current window.
type sampleWindow struct {
	start   time.Time
	emitted uint64
	dropped uint64
}

// sampler counts log entries per (level, message) within time windows and
// decides whether an entry should be emitted. It does not hold any mutexes
// within itself: it is only called from intLogger.log while the logger's
// output mutex is held, so counting and output happen under the same lock
// and concurrent writers cannot corrupt the counts.
type sampler struct {
	window  time.Duration
	max     uint64
	windows map[sampleKey]*sampleWindow
}

// newSampler returns a sampler for the given options, or nil if the options
// do not enable sampling.
func newSampler(opts *SampleOptions) *sampler {
	if opts == nil || opts.Window <= 0 || opts.MaxPerWindow == 0 {
		return nil
	}

	return &sampler{
		window:  opts.Window,
		max:     opts.MaxPerWindow,
		windows: make(map[sampleKey]*sampleWindow),
	}
}

// check records an occurrence of the given level and message at time t and
// reports whether the entry should be emitted. If the entry opens a new
// window, dropped reports how many entries were dropped during the previous
// window so the caller can attach the count to the emitted entry.
func (s *sampler) check(t time.Time, level Level, msg string) (emit bool, dropped uint64) {
	key := sampleKey{level: level, msg: msg}
	w, ok := s.windows[key]

	if !ok || !t.Before(w.start.Add(s.window)) {
		// A new window starts with this entry. Carry over the number of
		// entries dropped in the previous window, if any.
		if ok {
			dropped = w.dropped
		}
		s.windows[key] = &sampleWindow{start: t, emitted: 1}
		return true, dropped
	}

	if w.emitted < s.max {
		w.emitted++
		return true, 0
	}

	w.dropped++
	return false, 0
}
