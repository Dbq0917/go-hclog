// Copyright IBM Corp. 2017, 2026
// SPDX-License-Identifier: MIT

package hclog

import (
	"bytes"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testClock is a manually advanced clock used to control sampling windows.
type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *testClock) timeFn() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func newSampledLogger(buf *bytes.Buffer, clock *testClock, max uint64, window time.Duration) Logger {
	return New(&LoggerOptions{
		Name:        "sampled",
		Output:      buf,
		DisableTime: true,
		TimeFn:      clock.timeFn,
		Sample: &SampleOptions{
			Window:       window,
			MaxPerWindow: max,
		},
	})
}

func outputLines(buf *bytes.Buffer) []string {
	out := strings.TrimSuffix(buf.String(), "\n")
	if out == "" {
		return nil
	}
	return strings.Split(out, "\n")
}

func TestSample(t *testing.T) {
	t.Run("emits up to max per window and drops the rest", func(t *testing.T) {
		var buf bytes.Buffer
		clock := &testClock{now: time.Now()}
		logger := newSampledLogger(&buf, clock, 2, time.Second)

		for i := 0; i < 5; i++ {
			logger.Warn("downstream flapping")
		}

		lines := outputLines(&buf)
		require.Len(t, lines, 2)
		for _, line := range lines {
			assert.Contains(t, line, "downstream flapping")
			assert.NotContains(t, line, SampledDroppedKey)
		}
	})

	t.Run("first entry of next window reports dropped count", func(t *testing.T) {
		var buf bytes.Buffer
		clock := &testClock{now: time.Now()}
		logger := newSampledLogger(&buf, clock, 1, time.Second)

		for i := 0; i < 4; i++ {
			logger.Warn("downstream flapping")
		}

		clock.advance(time.Second)
		logger.Warn("downstream flapping")

		lines := outputLines(&buf)
		require.Len(t, lines, 2)
		assert.Contains(t, lines[1], "downstream flapping")
		assert.Contains(t, lines[1], SampledDroppedKey+"=3")
	})

	t.Run("dropped count is only reported once", func(t *testing.T) {
		var buf bytes.Buffer
		clock := &testClock{now: time.Now()}
		logger := newSampledLogger(&buf, clock, 2, time.Second)

		for i := 0; i < 3; i++ {
			logger.Warn("downstream flapping")
		}

		clock.advance(time.Second)
		logger.Warn("downstream flapping")
		logger.Warn("downstream flapping")

		lines := outputLines(&buf)
		require.Len(t, lines, 4)
		assert.Contains(t, lines[2], SampledDroppedKey+"=1")
		assert.NotContains(t, lines[3], SampledDroppedKey)
	})

	t.Run("error and above are never sampled", func(t *testing.T) {
		var buf bytes.Buffer
		clock := &testClock{now: time.Now()}
		logger := newSampledLogger(&buf, clock, 1, time.Second)

		for i := 0; i < 5; i++ {
			logger.Error("disk almost full")
		}

		lines := outputLines(&buf)
		require.Len(t, lines, 5)
		for _, line := range lines {
			assert.Contains(t, line, "disk almost full")
		}
	})

	t.Run("counts are keyed by level and message", func(t *testing.T) {
		var buf bytes.Buffer
		clock := &testClock{now: time.Now()}
		logger := newSampledLogger(&buf, clock, 1, time.Second)

		logger.Warn("message a")
		logger.Warn("message a")
		logger.Warn("message b")
		logger.Info("message a")

		lines := outputLines(&buf)
		require.Len(t, lines, 3)
		assert.Contains(t, lines[0], "message a")
		assert.Contains(t, lines[1], "message b")
		assert.Contains(t, lines[2], "message a")
	})

	t.Run("subloggers share the sampling state", func(t *testing.T) {
		var buf bytes.Buffer
		clock := &testClock{now: time.Now()}
		logger := newSampledLogger(&buf, clock, 1, time.Second)

		logger.Warn("downstream flapping")
		logger.Named("sub").Warn("downstream flapping")
		logger.With("key", "val").Warn("downstream flapping")

		lines := outputLines(&buf)
		require.Len(t, lines, 1)
	})

	t.Run("json output carries the dropped count", func(t *testing.T) {
		var buf bytes.Buffer
		clock := &testClock{now: time.Now()}
		logger := New(&LoggerOptions{
			Output:      &buf,
			DisableTime: true,
			JSONFormat:  true,
			TimeFn:      clock.timeFn,
			Sample: &SampleOptions{
				Window:       time.Second,
				MaxPerWindow: 1,
			},
		})

		for i := 0; i < 3; i++ {
			logger.Warn("downstream flapping")
		}
		clock.advance(time.Second)
		logger.Warn("downstream flapping")

		lines := outputLines(&buf)
		require.Len(t, lines, 2)

		var entry map[string]any
		require.NoError(t, json.Unmarshal([]byte(lines[1]), &entry))
		assert.Equal(t, "downstream flapping", entry["@message"])
		assert.Equal(t, float64(2), entry[SampledDroppedKey])
	})

	t.Run("nil or invalid options disable sampling", func(t *testing.T) {
		for _, opts := range []*SampleOptions{
			nil,
			{},
			{Window: time.Second},
			{MaxPerWindow: 1},
		} {
			var buf bytes.Buffer
			logger := New(&LoggerOptions{
				Output:      &buf,
				DisableTime: true,
				Sample:      opts,
			})

			for i := 0; i < 3; i++ {
				logger.Warn("downstream flapping")
			}
			assert.Len(t, outputLines(&buf), 3)
		}
	})

	t.Run("concurrent writers keep exact counts", func(t *testing.T) {
		var buf bytes.Buffer
		clock := &testClock{now: time.Now()}
		logger := newSampledLogger(&buf, clock, 10, time.Second)

		const goroutines = 8
		const perGoroutine = 1000

		var wg sync.WaitGroup
		for i := 0; i < goroutines; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < perGoroutine; j++ {
					logger.Warn("downstream flapping")
				}
			}()
		}
		wg.Wait()

		// Exactly MaxPerWindow entries made it out of the first window.
		assert.Len(t, outputLines(&buf), 10)

		// The next window must report every dropped entry: no count may be
		// lost or double-counted by concurrent writers.
		clock.advance(time.Second)
		logger.Warn("downstream flapping")

		lines := outputLines(&buf)
		require.Len(t, lines, 11)
		assert.Contains(t, lines[10], SampledDroppedKey+"=7990")
	})
}
