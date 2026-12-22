package feed

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

var (
	p1Likes    = Key{Post: "p1", Kind: Likes}
	p1Comments = Key{Post: "p1", Kind: Comments}
)

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for: %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func stored(t *testing.T, s Store, k Key) int64 {
	t.Helper()
	got, err := s.Get(context.Background(), []Key{k})
	if err != nil {
		t.Fatal(err)
	}
	return got[k]
}

// flakyStore fails the first failures writes.
type flakyStore struct {
	*MemStore
	mu       sync.Mutex
	failures int
}

func (f *flakyStore) ApplyDeltas(ctx context.Context, d map[Key]int64) (map[Key]int64, error) {
	f.mu.Lock()
	if f.failures > 0 {
		f.failures--
		f.mu.Unlock()
		return nil, errors.New("store down")
	}
	f.mu.Unlock()
	return f.MemStore.ApplyDeltas(ctx, d)
}

func newCounter(t *testing.T, s Store, opts Options) *Counter {
	t.Helper()
	c := NewCounter(s, opts)
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c
}

func TestManyAddsBecomeOneWrite(t *testing.T) {
	store := NewMemStore()
	c := newCounter(t, store, Options{FlushEvery: time.Hour})
	for i := 0; i < 100; i++ {
		if err := c.Add(p1Likes, 1); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 3; i++ {
		_ = c.Add(p1Comments, 1)
	}
	if err := c.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := store.Writes(); got != 1 {
		t.Fatalf("store writes = %d, want 1", got)
	}
	if got := stored(t, store, p1Likes); got != 100 {
		t.Fatalf("likes = %d, want 100", got)
	}
	if got := stored(t, store, p1Comments); got != 3 {
		t.Fatalf("comments = %d, want 3", got)
	}
}

func TestCountsIncludeUnsavedChanges(t *testing.T) {
	store := NewMemStore()
	c := newCounter(t, store, Options{FlushEvery: time.Hour})
	_ = c.Add(p1Likes, 2)
	got, err := c.Counts(context.Background(), []Key{p1Likes, p1Comments})
	if err != nil {
		t.Fatal(err)
	}
	if got[p1Likes] != 2 || got[p1Comments] != 0 {
		t.Fatalf("counts = %v, want likes 2 comments 0", got)
	}
	if store.Writes() != 0 {
		t.Fatal("Counts should not write to the store")
	}
}

func TestFlushesOnTimer(t *testing.T) {
	store := NewMemStore()
	c := newCounter(t, store, Options{FlushEvery: 10 * time.Millisecond})
	_ = c.Add(p1Likes, 1)
	eventually(t, "timer flush", func() bool { return stored(t, store, p1Likes) == 1 })
}

func TestFlushesEarlyWhenMaxPendingReached(t *testing.T) {
	store := NewMemStore()
	c := newCounter(t, store, Options{FlushEvery: time.Hour, MaxPending: 3})
	for _, post := range []string{"a", "b", "c"} {
		_ = c.Add(Key{Post: post, Kind: Likes}, 1)
	}
	eventually(t, "early flush", func() bool { return store.Writes() == 1 })
}

func TestFailedWriteKeepsChanges(t *testing.T) {
	store := &flakyStore{MemStore: NewMemStore(), failures: 1}
	c := newCounter(t, store, Options{FlushEvery: time.Hour})
	_ = c.Add(p1Likes, 5)
	if err := c.Flush(context.Background()); err == nil {
		t.Fatal("expected the first flush to fail")
	}
	_ = c.Add(p1Likes, 2)
	if err := c.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := stored(t, store, p1Likes); got != 7 {
		t.Fatalf("likes = %d, want 7 (nothing lost after the failed write)", got)
	}
	st := c.Stats()
	if st.Failed != 1 || st.Flushes != 1 || st.Adds != 2 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestBackgroundFailureCallsOnError(t *testing.T) {
	store := &flakyStore{MemStore: NewMemStore(), failures: 1}
	errs := make(chan error, 10)
	c := newCounter(t, store, Options{FlushEvery: 10 * time.Millisecond, OnError: func(err error) { errs <- err }})
	_ = c.Add(p1Likes, 1)
	select {
	case <-errs:
	case <-time.After(2 * time.Second):
		t.Fatal("OnError was not called")
	}
	eventually(t, "retry succeeds", func() bool { return stored(t, store, p1Likes) == 1 })
}

func TestNetZeroChangeSkipsWrite(t *testing.T) {
	store := NewMemStore()
	c := newCounter(t, store, Options{FlushEvery: time.Hour})
	_ = c.Add(p1Likes, 1)
	_ = c.Add(p1Likes, -1)
	if err := c.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.Writes() != 0 {
		t.Fatalf("store writes = %d, want 0", store.Writes())
	}
}

func TestCloseWritesWhatIsLeft(t *testing.T) {
	store := NewMemStore()
	c := NewCounter(store, Options{FlushEvery: time.Hour})
	_ = c.Add(p1Likes, 4)
	if err := c.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := stored(t, store, p1Likes); got != 4 {
		t.Fatalf("likes = %d, want 4", got)
	}
	if err := c.Add(p1Likes, 1); !errors.Is(err, ErrClosed) {
		t.Fatalf("Add after Close = %v, want ErrClosed", err)
	}
	if err := c.Close(context.Background()); err != nil {
		t.Fatalf("second Close = %v", err)
	}
}

func TestConcurrentAddsAreAllCounted(t *testing.T) {
	store := NewMemStore()
	c := NewCounter(store, Options{FlushEvery: time.Millisecond})
	var wg sync.WaitGroup
	for g := 0; g < 50; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				_ = c.Add(p1Likes, 1)
			}
		}()
	}
	wg.Wait()
	if err := c.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := stored(t, store, p1Likes); got != 10000 {
		t.Fatalf("likes = %d, want 10000", got)
	}
}

func TestOnFlushGetsNewTotals(t *testing.T) {
	store := NewMemStore()
	var got map[Key]int64
	c := newCounter(t, store, Options{FlushEvery: time.Hour, OnFlush: func(m map[Key]int64) { got = m }})
	_ = c.Add(p1Likes, 3)
	_ = c.Flush(context.Background())
	_ = c.Add(p1Likes, 1)
	_ = c.Flush(context.Background())
	if got[p1Likes] != 4 {
		t.Fatalf("OnFlush totals = %v, want likes 4", got)
	}
}

func TestSlowWatcherGetsOnlyNewestTotals(t *testing.T) {
	h := NewHub()
	s := h.Subscribe("p1")
	defer s.Close()
	for i := int64(1); i <= 3; i++ {
		h.Publish(Update{Post: "p1", Kind: Likes, Total: i})
	}
	h.Publish(Update{Post: "p1", Kind: Comments, Total: 1})

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	got, err := s.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := []Update{{Post: "p1", Kind: Comments, Total: 1}, {Post: "p1", Kind: Likes, Total: 3}}
	if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("Next = %v, want %v", got, want)
	}
}

func TestWatchersOnlyGetTheirPost(t *testing.T) {
	h := NewHub()
	s := h.Subscribe("p1")
	defer s.Close()
	h.Publish(Update{Post: "p2", Kind: Likes, Total: 9})

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, err := s.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Next = %v, want DeadlineExceeded", err)
	}
}

func TestSubCloseUnsubscribes(t *testing.T) {
	h := NewHub()
	s := h.Subscribe("p1")
	if h.Watchers("p1") != 1 {
		t.Fatal("expected 1 watcher")
	}
	done := make(chan error, 1)
	go func() {
		_, err := s.Next(context.Background())
		done <- err
	}()
	s.Close()
	s.Close() // twice is fine
	if err := <-done; !errors.Is(err, ErrClosed) {
		t.Fatalf("Next after Close = %v, want ErrClosed", err)
	}
	if h.Watchers("p1") != 0 {
		t.Fatal("expected 0 watchers")
	}
	h.Publish(Update{Post: "p1", Kind: Likes, Total: 1}) // must not panic or block
}

func newTestServer(t *testing.T, opts Options) (*Server, *httptest.Server) {
	t.Helper()
	srv := NewServer(NewMemStore(), opts)
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.Close()
		_ = srv.Close(context.Background())
	})
	return srv, ts
}

func post(t *testing.T, url string) (*http.Response, Counts) {
	t.Helper()
	resp, err := http.Post(url, "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var c Counts
	if resp.StatusCode < 300 {
		if err := json.NewDecoder(resp.Body).Decode(&c); err != nil {
			t.Fatal(err)
		}
	}
	return resp, c
}

func TestHTTPAPI(t *testing.T) {
	_, ts := newTestServer(t, Options{FlushEvery: time.Hour})

	post(t, ts.URL+"/posts/p1/likes")
	resp, c := post(t, ts.URL+"/posts/p1/likes")
	if resp.StatusCode != http.StatusAccepted || c.Likes != 2 {
		t.Fatalf("POST likes: status %d, counts %+v", resp.StatusCode, c)
	}
	post(t, ts.URL+"/posts/p1/comments")

	r, err := http.Get(ts.URL + "/posts/p1")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	var got Counts
	if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if got != (Counts{Post: "p1", Likes: 2, Comments: 1}) {
		t.Fatalf("GET = %+v", got)
	}

	for _, path := range []string{"/posts/p1/shares", "/posts/bad.id/likes"} {
		if resp, _ := post(t, ts.URL+path); resp.StatusCode != http.StatusNotFound {
			t.Fatalf("POST %s: status %d, want 404", path, resp.StatusCode)
		}
	}
}

func TestWebSocketGetsSnapshotThenLiveTotals(t *testing.T) {
	srv, ts := newTestServer(t, Options{FlushEvery: 10 * time.Millisecond})

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/posts/p1/live"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))

	var snap []Update
	if err := conn.ReadJSON(&snap); err != nil {
		t.Fatal(err)
	}
	if len(snap) != 2 || snap[0].Total != 0 || snap[1].Total != 0 {
		t.Fatalf("snapshot = %v, want two zero totals", snap)
	}
	eventually(t, "watcher registered", func() bool { return srv.Hub().Watchers("p1") == 1 })

	for i := 0; i < 3; i++ {
		post(t, ts.URL+"/posts/p1/likes")
	}
	likes := int64(0)
	for likes < 3 {
		var us []Update
		if err := conn.ReadJSON(&us); err != nil {
			t.Fatalf("waiting for likes=3, last seen %d: %v", likes, err)
		}
		for _, u := range us {
			if u.Kind == Likes {
				likes = u.Total
			}
		}
	}

	conn.Close()
	eventually(t, "watcher removed", func() bool { return srv.Hub().Watchers("p1") == 0 })
}

func TestAllowOrigins(t *testing.T) {
	const page = "http://localhost:3000"

	dial := func(ts *httptest.Server, origin string) bool {
		wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/posts/p1/live"
		conn, _, err := websocket.DefaultDialer.Dial(wsURL, http.Header{"Origin": {origin}})
		if err != nil {
			return false
		}
		conn.Close()
		return true
	}
	allowHeader := func(ts *httptest.Server, origin string) string {
		req, err := http.NewRequest(http.MethodPost, ts.URL+"/posts/p1/likes", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Origin", origin)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.Header.Get("Access-Control-Allow-Origin")
	}

	_, closed := newTestServer(t, Options{FlushEvery: time.Hour})
	if dial(closed, page) || allowHeader(closed, page) != "" {
		t.Fatal("another origin was allowed by default")
	}

	srv, open := newTestServer(t, Options{FlushEvery: time.Hour})
	srv.AllowOrigins(page) // before the first request
	if !dial(open, page) || allowHeader(open, page) != page {
		t.Fatal("the listed origin was refused")
	}
	if !dial(open, open.URL) {
		t.Fatal("same-origin WebSocket was refused")
	}
	if dial(open, "http://evil.example") || allowHeader(open, "http://evil.example") != "" {
		t.Fatal("an unlisted origin was allowed")
	}
}

func BenchmarkAdd(b *testing.B) {
	c := NewCounter(NewMemStore(), Options{})
	defer c.Close(context.Background())
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = c.Add(p1Likes, 1)
		}
	})
}
