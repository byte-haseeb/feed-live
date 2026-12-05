// Command feed-live runs the counter API with the in-memory store.
//
//	go run ./cmd/feed-live -addr :8080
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
	"syscall"
	"time"

	feed "github.com/byte-haseeb/feed-live"
)

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	every := flag.Duration("flush", 200*time.Millisecond, "how often counts are written to the store")
	flag.Parse()

	srv := feed.NewServer(feed.NewMemStore(), feed.Options{
		FlushEvery: *every,
		OnError:    func(err error) { log.Printf("flush failed, will retry: %v", err) },
	})
	httpSrv := &http.Server{Addr: *addr, Handler: srv, ReadHeaderTimeout: 5 * time.Second}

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
