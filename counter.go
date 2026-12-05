// Package feed is a small demo of live post counters. Likes and comments are
// added up in memory, written to the store in batches (write-behind), and the
// new totals are pushed to everyone watching the post.
package feed

import (
	"context"
	"errors"
	"sync"
	"time"
)

// Kind is the type of counter on a post.
type Kind string

const (
	Likes    Kind = "likes"
	Comments Kind = "comments"
)

// Valid reports whether k is a counter kind the service knows.
func (k Kind) Valid() bool { return k == Likes || k == Comments }

// Key names one counter: a post and a kind.
type Key struct {
	Post string
	Kind Kind
}

// Store keeps the durable totals.
//
// ApplyDeltas adds each delta to its counter and returns the new totals for
// the keys it touched. It should apply all of the deltas or none of them,
// because a failed batch is kept and sent again on the next flush.
type Store interface {
	ApplyDeltas(ctx context.Context, deltas map[Key]int64) (map[Key]int64, error)
	Get(ctx context.Context, keys []Key) (map[Key]int64, error)
}

// ErrClosed is returned by Add after Close.
var ErrClosed = errors.New("feed: closed")

// Options configure a Counter. Zero values get the defaults shown.
type Options struct {
	// FlushEvery is how often pending changes are written to the store. Default 200ms.
	FlushEvery time.Duration
	// MaxPending flushes early once this many counters have unsaved changes. Default 1000.
	MaxPending int
	// FlushTimeout limits each background store write. Default 2s.
	FlushTimeout time.Duration
	// OnFlush is called after a successful write with the new totals. It runs
	// while the flush lock is held, so updates arrive in order; it must not
	// call Flush or Counts.
	OnFlush func(totals map[Key]int64)
	// OnError is called when a background flush fails. The changes are kept
	// and retried on the next flush.
	OnError func(err error)
}

// Stats are simple counts for logs and tests.
type Stats struct {
	Adds    uint64 // calls to Add
	Flushes uint64 // successful store writes
	Failed  uint64 // failed store writes
}

// Counter buffers counter changes and writes them to a Store in batches, so a
// post that gets 500 likes in a second costs one store write, not 500.
type Counter struct {
	store Store
	opts  Options

	flushMu sync.Mutex // one flush at a time; Counts waits for it too

	mu      sync.Mutex
	pending map[Key]int64
	stats   Stats
	closed  bool

	kick chan struct{}
	stop chan struct{}
	done chan struct{}
}

// NewCounter starts a Counter that flushes to store in the background.
// Call Close to stop it and write what is left.
func NewCounter(store Store, opts Options) *Counter {
	if opts.FlushEvery <= 0 {
		opts.FlushEvery = 200 * time.Millisecond
	}
	if opts.MaxPending <= 0 {
		opts.MaxPending = 1000
	}
	if opts.FlushTimeout <= 0 {
		opts.FlushTimeout = 2 * time.Second
	}
	c := &Counter{
		store:   store,
		opts:    opts,
		pending: make(map[Key]int64),
		kick:    make(chan struct{}, 1),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
	}
	go c.loop()
	return c
}

// Add records a change to one counter. It only touches memory; the store is
// written on the next flush.
func (c *Counter) Add(k Key, delta int64) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return ErrClosed
	}
	c.pending[k] += delta
	c.stats.Adds++
	full := len(c.pending) >= c.opts.MaxPending
	c.mu.Unlock()

	if full {
		select {
		case c.kick <- struct{}{}:
		default: // a flush is already requested
		}
	}
	return nil
}

// Counts returns the stored totals plus any changes not written yet, so a
// user sees their own like straight away.
func (c *Counter) Counts(ctx context.Context, keys []Key) (map[Key]int64, error) {
	// Waiting for any running flush avoids counting a batch twice (once in
	// the store, once as pending) or not at all.
	c.flushMu.Lock()
	defer c.flushMu.Unlock()

	stored, err := c.store.Get(ctx, keys)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[Key]int64, len(keys))
	for _, k := range keys {
		out[k] = stored[k] + c.pending[k]
	}
	return out, nil
}

// Flush writes all pending changes to the store now. If the write fails the
// changes go back into the pending set, merged with anything added since.
func (c *Counter) Flush(ctx context.Context) error {
	c.flushMu.Lock()
	defer c.flushMu.Unlock()

	c.mu.Lock()
	batch := c.pending
	c.pending = make(map[Key]int64)
	c.mu.Unlock()

	for k, d := range batch {
		if d == 0 { // a like and an unlike cancel out
			delete(batch, k)
		}
	}
	if len(batch) == 0 {
		return nil
	}

	totals, err := c.store.ApplyDeltas(ctx, batch)

	c.mu.Lock()
	if err != nil {
		for k, d := range batch {
			c.pending[k] += d
		}
		c.stats.Failed++
		c.mu.Unlock()
		return err
	}
	c.stats.Flushes++
	c.mu.Unlock()

	if c.opts.OnFlush != nil {
		c.opts.OnFlush(totals)
	}
	return nil
}

// Stats returns a snapshot of the counts.
func (c *Counter) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stats
}

// Close stops the background flusher, writes what is left and makes later
// Add calls return ErrClosed. Calling it again does nothing.
func (c *Counter) Close(ctx context.Context) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.mu.Unlock()

	close(c.stop)
	<-c.done
	return c.Flush(ctx)
}

func (c *Counter) loop() {
	defer close(c.done)
	t := time.NewTicker(c.opts.FlushEvery)
	defer t.Stop()
	for {
		select {
		case <-c.stop:
			return
		case <-t.C:
		case <-c.kick:
		}
		ctx, cancel := context.WithTimeout(context.Background(), c.opts.FlushTimeout)
		if err := c.Flush(ctx); err != nil && c.opts.OnError != nil {
			c.opts.OnError(err)
		}
		cancel()
	}
}
