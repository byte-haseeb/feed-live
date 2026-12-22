package feed

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

const writeWait = 10 * time.Second

// Counts is the JSON body returned by the HTTP API.
type Counts struct {
	Post     string `json:"post"`
	Likes    int64  `json:"likes"`
	Comments int64  `json:"comments"`
}

// Server is the HTTP and WebSocket API:
//
//	POST /posts/{id}/likes      add a like, returns 202 and the counts
//	POST /posts/{id}/comments   count a comment, returns 202 and the counts
//	GET  /posts/{id}            current counts
//	GET  /posts/{id}/live       WebSocket; sends a snapshot, then every new total
type Server struct {
	store    Store
	counter  *Counter
	hub      *Hub
	upgrader websocket.Upgrader
	mux      *http.ServeMux
	origins  map[string]bool
}

// NewServer wires a Counter and a Hub over store. opts.OnFlush is replaced:
// every flushed total is published to the post's watchers.
func NewServer(store Store, opts Options) *Server {
	s := &Server{store: store, hub: NewHub(), mux: http.NewServeMux()}
	opts.OnFlush = s.publish
	s.counter = NewCounter(store, opts)

	s.mux.HandleFunc("POST /posts/{id}/{kind}", s.add)
	s.mux.HandleFunc("GET /posts/{id}", s.get)
	s.mux.HandleFunc("GET /posts/{id}/live", s.live)
	return s
}

// AllowOrigins lets pages served from the given origins (for example
// "http://localhost:3000") read the API and open the WebSocket. Without it only
// same-origin pages can. Call it before the server starts handling requests.
func (s *Server) AllowOrigins(origins ...string) {
	s.origins = make(map[string]bool, len(origins))
	for _, o := range origins {
		s.origins[o] = true
	}
	s.upgrader.CheckOrigin = s.checkOrigin
}

func (s *Server) checkOrigin(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin == "" || s.origins[origin] {
		return true
	}
	u, err := url.Parse(origin)
	return err == nil && strings.EqualFold(u.Host, r.Host)
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if len(s.origins) > 0 {
		w.Header().Add("Vary", "Origin")
		if origin := r.Header.Get("Origin"); s.origins[origin] {
			w.Header().Set("Access-Control-Allow-Origin", origin)
		}
	}
	s.mux.ServeHTTP(w, r)
}

// Hub returns the server's hub (handy for metrics and tests).
func (s *Server) Hub() *Hub { return s.hub }

// Close writes any pending counts to the store.
func (s *Server) Close(ctx context.Context) error { return s.counter.Close(ctx) }

func (s *Server) publish(totals map[Key]int64) {
	for k, v := range totals {
		s.hub.Publish(Update{Post: k.Post, Kind: k.Kind, Total: v})
	}
}

func (s *Server) add(w http.ResponseWriter, r *http.Request) {
	post, kind := r.PathValue("id"), Kind(r.PathValue("kind"))
	if !validPost(post) || !kind.Valid() {
		http.Error(w, "unknown post or counter", http.StatusNotFound)
		return
	}
	if err := s.counter.Add(Key{Post: post, Kind: kind}, 1); err != nil {
		http.Error(w, "shutting down", http.StatusServiceUnavailable)
		return
	}
	s.writeCounts(w, r, post, http.StatusAccepted)
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	post := r.PathValue("id")
	if !validPost(post) {
		http.Error(w, "unknown post", http.StatusNotFound)
		return
	}
	s.writeCounts(w, r, post, http.StatusOK)
}

func (s *Server) writeCounts(w http.ResponseWriter, r *http.Request, post string, status int) {
	keys := []Key{{Post: post, Kind: Likes}, {Post: post, Kind: Comments}}
	c, err := s.counter.Counts(r.Context(), keys)
	if err != nil {
		http.Error(w, "store unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(Counts{Post: post, Likes: c[keys[0]], Comments: c[keys[1]]})
}

func (s *Server) live(w http.ResponseWriter, r *http.Request) {
	post := r.PathValue("id")
	if !validPost(post) {
		http.Error(w, "unknown post", http.StatusNotFound)
		return
	}
	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return // Upgrade has already replied with an error
	}
	defer conn.Close()

	// Subscribe before reading the snapshot so no flush falls in the gap.
	sub := s.hub.Subscribe(post)
	defer sub.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		// The client sends nothing we need, but reading is how we notice it
		// has gone away.
		defer cancel()
		for {
			if _, _, err := conn.NextReader(); err != nil {
				return
			}
		}
	}()

	send := func(us []Update) error {
		_ = conn.SetWriteDeadline(time.Now().Add(writeWait))
		return conn.WriteJSON(us)
	}

	// The live view shows saved totals only, the same kind of number later
	// updates carry. Pending changes appear after the next flush.
	keys := []Key{{Post: post, Kind: Comments}, {Post: post, Kind: Likes}}
	snap, err := s.store.Get(ctx, keys)
	if err != nil {
		return
	}
	first := []Update{
		{Post: post, Kind: Comments, Total: snap[keys[0]]},
		{Post: post, Kind: Likes, Total: snap[keys[1]]},
	}
	if err := send(first); err != nil {
		return
	}

	for {
		us, err := sub.Next(ctx)
		if err != nil {
			return
		}
		if err := send(us); err != nil {
			return
		}
	}
}

func validPost(id string) bool {
	if id == "" || len(id) > 64 {
		return false
	}
	for _, r := range id {
		ok := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_'
		if !ok {
			return false
		}
	}
	return true
}
