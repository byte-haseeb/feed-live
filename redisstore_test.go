package feed

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// newRedisStore connects to the Redis named by FEED_REDIS_ADDR. Without it the
// test is skipped; with it set but unreachable the test fails, so CI can't pass
// by quietly skipping. Each test gets its own key prefix, removed afterwards.
func newRedisStore(t *testing.T) (*RedisStore, *redis.Client) {
	t.Helper()
	addr := os.Getenv("FEED_REDIS_ADDR")
	if addr == "" {
		t.Skip("FEED_REDIS_ADDR not set; skipping Redis test")
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("redis at %s: %v", addr, err)
	}
	prefix := fmt.Sprintf("test:%s:%d:", t.Name(), time.Now().UnixNano())
	t.Cleanup(func() {
		ctx := context.Background()
		iter := rdb.Scan(ctx, 0, prefix+"*", 100).Iterator()
		for iter.Next(ctx) {
			rdb.Del(ctx, iter.Val())
		}
		_ = rdb.Close()
	})
	return NewRedisStore(rdb, prefix), rdb
}

func TestRedisApplyAndGet(t *testing.T) {
	s, _ := newRedisStore(t)
	ctx := context.Background()
	p2Likes := Key{Post: "p2", Kind: Likes}

	totals, err := s.ApplyDeltas(ctx, map[Key]int64{p1Likes: 3, p1Comments: 1})
	if err != nil {
		t.Fatal(err)
	}
	if totals[p1Likes] != 3 || totals[p1Comments] != 1 {
		t.Fatalf("totals after first batch = %v", totals)
	}
	totals, err = s.ApplyDeltas(ctx, map[Key]int64{p1Likes: -1, p2Likes: 5})
	if err != nil {
		t.Fatal(err)
	}
	if totals[p1Likes] != 2 || totals[p2Likes] != 5 {
		t.Fatalf("totals after second batch = %v", totals)
	}
	if _, touched := totals[p1Comments]; touched {
		t.Fatalf("second batch returned a key it didn't touch: %v", totals)
	}

	never := Key{Post: "never-written", Kind: Comments}
	got, err := s.Get(ctx, []Key{p1Likes, p1Comments, p2Likes, never})
	if err != nil {
		t.Fatal(err)
	}
	want := map[Key]int64{p1Likes: 2, p1Comments: 1, p2Likes: 5, never: 0}
	for k, w := range want {
		if got[k] != w {
			t.Errorf("Get %v = %d, want %d", k, got[k], w)
		}
	}
}

func TestRedisLayoutIsOneHashPerPost(t *testing.T) {
	s, rdb := newRedisStore(t)
	ctx := context.Background()
	if _, err := s.ApplyDeltas(ctx, map[Key]int64{p1Likes: 4, p1Comments: 2}); err != nil {
		t.Fatal(err)
	}
	h, err := rdb.HGetAll(ctx, s.key("p1")).Result()
	if err != nil {
		t.Fatal(err)
	}
	if len(h) != 2 || h["likes"] != "4" || h["comments"] != "2" {
		t.Fatalf("hash %s = %v", s.key("p1"), h)
	}
}

func TestRedisEmptyCalls(t *testing.T) {
	s, _ := newRedisStore(t)
	ctx := context.Background()
	if got, err := s.ApplyDeltas(ctx, nil); err != nil || len(got) != 0 {
		t.Fatalf("ApplyDeltas(nil) = %v, %v", got, err)
	}
	if got, err := s.Get(ctx, nil); err != nil || len(got) != 0 {
		t.Fatalf("Get(nil) = %v, %v", got, err)
	}
}

func TestRedisCancelledWriteIsKeptByCounter(t *testing.T) {
	s, _ := newRedisStore(t)
	c := newCounter(t, s, Options{FlushEvery: time.Hour})
	_ = c.Add(p1Likes, 2)

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := c.Flush(cancelled); err == nil {
		t.Fatal("flush with a cancelled context should fail")
	}
	if n := stored(t, s, p1Likes); n != 0 {
		t.Fatalf("stored after failed flush = %d, want 0", n)
	}
	if err := c.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := stored(t, s, p1Likes); n != 2 {
		t.Fatalf("stored after retry = %d, want 2", n)
	}
}

// Two app instances, each with its own Counter, share one Redis. This is the
// case the in-memory store can't cover.
func TestRedisTwoInstancesAddUp(t *testing.T) {
	s, _ := newRedisStore(t)
	a := NewCounter(s, Options{FlushEvery: 10 * time.Millisecond})
	b := NewCounter(s, Options{FlushEvery: 10 * time.Millisecond})

	var wg sync.WaitGroup
	for _, c := range []*Counter{a, b} {
		for g := 0; g < 10; g++ {
			wg.Add(1)
			go func(c *Counter) {
				defer wg.Done()
				for i := 0; i < 100; i++ {
					_ = c.Add(p1Likes, 1)
				}
			}(c)
		}
	}
	wg.Wait()

	ctx := context.Background()
	if err := a.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if n := stored(t, s, p1Likes); n != 2000 {
		t.Fatalf("stored = %d, want 2000", n)
	}
	if w := a.Stats().Flushes + b.Stats().Flushes; w >= 2000 {
		t.Fatalf("%d store writes for 2000 adds; batching isn't working", w)
	}
}

func TestRedisServerEndToEnd(t *testing.T) {
	s, _ := newRedisStore(t)
	srv := NewServer(s, Options{FlushEvery: 10 * time.Millisecond})
	defer srv.Close(context.Background())
	ts := httptest.NewServer(srv)
	defer ts.Close()

	for i := 0; i < 7; i++ {
		resp, err := http.Post(ts.URL+"/posts/p1/likes", "", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("POST likes = %d", resp.StatusCode)
		}
	}
	eventually(t, "7 likes in redis", func() bool { return stored(t, s, p1Likes) == 7 })

	resp, err := http.Get(ts.URL + "/posts/p1")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var got Counts
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if got.Likes != 7 || got.Comments != 0 {
		t.Fatalf("GET /posts/p1 = %+v", got)
	}
}
