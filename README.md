# feed-live

[![ci](https://github.com/byte-haseeb/feed-live/actions/workflows/ci.yml/badge.svg)](https://github.com/byte-haseeb/feed-live/actions/workflows/ci.yml)

Live like and comment counters for a feed, in Go. Changes are added up in memory and written to the store in batches every 200ms (write-behind), and the new totals go out over WebSocket to everyone looking at the post.

I wrote this from scratch as a public example of the feed counter work I've done in production. That code belongs to a client and is under NDA, so this repo shares the approach and none of the code.

This is part 1. It has the batching counter, the fan-out hub, the HTTP and WebSocket API and an in-memory store. A Redis store and a small Next.js page come next.

## How a like travels

1. `POST /posts/p1/likes` adds +1 to a map in memory and replies `202` with the counts, including the new like.
2. Every 200ms, or sooner once 1000 counters have unsaved changes, the whole map goes to the store in one write. A post that gets 500 likes in a second costs one store write.
3. The store returns the new totals, and the hub sends them to every WebSocket watching that post.

If the store write fails, the batch goes back into memory, merged with anything added since, and the next flush tries again.

## API

```
POST /posts/{id}/likes      add a like; 202 + {"post","likes","comments"}
POST /posts/{id}/comments   count a comment; same reply
GET  /posts/{id}            current counts
GET  /posts/{id}/live       WebSocket: a snapshot first, then [{"post","kind","total"}] on each change
```

```
go run ./cmd/feed-live -addr :8080 -flush 200ms
curl -X POST localhost:8080/posts/p1/likes
```

## Behaviour worth knowing

| Case | What happens |
|---|---|
| A user reads right after liking | `GET` adds unsaved changes to the stored totals, so they see their own like straight away. |
| A WebSocket client is slow | `Publish` never waits for it. Each watcher keeps only the newest total per counter, so a slow client skips straight to the current number and memory stays flat. |
| Like then unlike before a flush | The +1 and -1 cancel out and nothing is written. |
| Store is down | Changes stay in memory and are retried on each flush; `OnError` is called and `Stats().Failed` goes up. |
| Shutdown | `Close` stops the flusher and writes what is left. Later adds get `ErrClosed`. |
| Process crashes | Up to one flush interval of changes is lost. That is the cost of write-behind, and why the interval is short. |

Known gaps I plan to close: a store write that times out after it actually succeeded would be applied twice on retry (a batch ID would fix that), there is no per-user like state, so unlike isn't exposed over HTTP, and the WebSocket has no ping or reconnect handling yet.

## Tests

```
go test -race ./...
go test -run='^$' -bench=. ./...
```

The tests cover batching, early flush, failed writes that keep their changes, 10,000 adds from 50 goroutines, slow watchers, unsubscribe, the HTTP API and a real WebSocket client that watches likes arrive. CI runs them with the race detector on every push.

## License

MIT
