package feed

import (
	"context"
	"sort"
	"sync"
)

// Update is what watchers of a post receive: the latest total of one counter.
type Update struct {
	Post  string `json:"post"`
	Kind  Kind   `json:"kind"`
	Total int64  `json:"total"`
}

// Hub fans updates out to everyone watching a post.
//
// A slow watcher never blocks Publish and never builds up a backlog: each
// watcher keeps only the newest total per counter, so when it catches up it
// gets current numbers instead of every step in between.
type Hub struct {
	mu   sync.Mutex
	subs map[string]map[*Sub]struct{}
}

// NewHub returns an empty Hub.
func NewHub() *Hub {
	return &Hub{subs: make(map[string]map[*Sub]struct{})}
}

// Subscribe starts watching post. Call Close on the result when done.
func (h *Hub) Subscribe(post string) *Sub {
	s := &Sub{
		hub:     h,
		post:    post,
		pending: make(map[Kind]Update),
		ready:   make(chan struct{}, 1),
	}
	h.mu.Lock()
	if h.subs[post] == nil {
		h.subs[post] = make(map[*Sub]struct{})
	}
	h.subs[post][s] = struct{}{}
	h.mu.Unlock()
	return s
}

// Publish sends u to everyone watching u.Post. It never blocks on a watcher.
func (h *Hub) Publish(u Update) {
	h.mu.Lock()
	subs := make([]*Sub, 0, len(h.subs[u.Post]))
	for s := range h.subs[u.Post] {
		subs = append(subs, s)
	}
	h.mu.Unlock()
	for _, s := range subs {
		s.offer(u)
	}
}

// Watchers returns how many subscriptions post has.
func (h *Hub) Watchers(post string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.subs[post])
}

// Sub is one watcher of one post.
type Sub struct {
	hub  *Hub
	post string

	mu      sync.Mutex
	pending map[Kind]Update
	closed  bool
	ready   chan struct{}
}

func (s *Sub) offer(u Update) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.pending[u.Kind] = u // newer total replaces an unsent older one
	s.mu.Unlock()
	select {
	case s.ready <- struct{}{}:
	default:
	}
}

// Next waits for at least one update and returns the newest total of each
// counter that changed, sorted by kind. It returns ErrClosed after Close.
func (s *Sub) Next(ctx context.Context) ([]Update, error) {
	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return nil, ErrClosed
		}
		if len(s.pending) > 0 {
			out := make([]Update, 0, len(s.pending))
			for _, u := range s.pending {
				out = append(out, u)
			}
			s.pending = make(map[Kind]Update)
			s.mu.Unlock()
			sort.Slice(out, func(i, j int) bool { return out[i].Kind < out[j].Kind })
			return out, nil
		}
		s.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.ready:
		}
	}
}

// Close stops the subscription. Calling it again does nothing.
func (s *Sub) Close() {
	h := s.hub
	h.mu.Lock()
	delete(h.subs[s.post], s)
	if len(h.subs[s.post]) == 0 {
		delete(h.subs, s.post)
	}
	h.mu.Unlock()

	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	select {
	case s.ready <- struct{}{}:
	default:
	}
}
