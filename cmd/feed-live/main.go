// Command feed-live runs the counter API. With -redis it keeps the totals in
// Redis; without it they live in memory and are gone on restart.
//
//	go run ./cmd/feed-live -addr :8080 -redis localhost:6379
//	curl -X POST localhost:8080/posts/p1/likes
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	feed "github.com/byte-haseeb/feed-live"
)

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	every := flag.Duration("flush", 200*time.Millisecond, "how often counts are written to the store")
	redisAddr := flag.String("redis", "", "Redis address, e.g. localhost:6379 (empty = in-memory store)")
	prefix := flag.String("redis-prefix", "feed:", "prefix for Redis keys")
	origins := flag.String("allow-origin", "", "comma-separated origins of pages that may call the API, e.g. http://localhost:3000")
	flag.Parse()

	var store feed.Store = feed.NewMemStore()
	if *redisAddr != "" {
		rdb := redis.NewClient(&redis.Options{Addr: *redisAddr})
		defer rdb.Close()
		pingCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		err := rdb.Ping(pingCtx).Err()
		cancel()
		if err != nil {
			log.Fatalf("redis %s: %v", *redisAddr, err)
		}
		store = feed.NewRedisStore(rdb, *prefix)
		log.Printf("using redis at %s", *redisAddr)
	} else {
		log.Printf("using the in-memory store; counts are lost on restart")
	}

	srv := feed.NewServer(store, feed.Options{
		FlushEvery: *every,
		OnError:    func(err error) { log.Printf("flush failed, will retry: %v", err) },
	})
	if *origins != "" {
		srv.AllowOrigins(strings.Split(*origins, ",")...)
	}
	httpSrv :=&http.Server{Addr: *addr, Handler: srv, ReadHeaderTimeout: 5 * time.Second}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("feed-live listening on %s", *addr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	}()
	<-ctx.Done()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdownCtx)
	if err := srv.Close(shutdownCtx); err != nil {
		log.Printf("final flush failed: %v", err)
	}
}
