# feed-live

[![ci](https://github.com/byte-haseeb/feed-live/actions/workflows/ci.yml/badge.svg)](https://github.com/byte-haseeb/feed-live/actions/workflows/ci.yml)

Live like and comment counters for a feed, in Go. Changes are added up in memory and written to the store in batches every 200ms (write-behind), and the new totals go out over WebSocket to everyone looking at the post.

I wrote this from scratch as a public example of the feed counter work I've done in production. That code belongs to a client and is under NDA, so this repo shares the approach and none of the code.

It has the batching counter, the fan-out hub, the HTTP and WebSocket API, an in-memory store, a Redis store, and a small Next.js page in `web/` that shows the counters moving.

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

## Web page

Start the server and let the page's origin call it, then start the page (Node 20.9 or newer):

```
go run ./cmd/feed-live -allow-origin http://localhost:3000
cd web && npm install && npm run dev
```

Open http://localhost:3000 in two windows and like a post in one of them. If the API runs somewhere else, set `NEXT_PUBLIC_FEED_API` before starting or building the page.

When the connection drops, the page retries after about half a second and doubles the wait up to 10 seconds, with some randomness so open pages don't all return at once after a restart. The server sends a snapshot on every new connection, so the numbers are right again without a reload. Between snapshots the page keeps the higher of two totals, because a like you just made is in the POST reply before it is saved and a slightly older live total could otherwise pull the number back.

Pages on other origins are refused unless you list them in `-allow-origin`.

## Redis store

Without `-redis` the totals live in memory and are lost on restart. With it they go to Redis:

```
docker run -d -p 6379:6379 redis:7-alpine
go run ./cmd/feed-live -redis localhost:6379
```

Each post is one hash, so `HGETALL feed:post:p1` shows `likes` and `comments`. A flush sends one `HINCRBY` per changed counter inside `MULTI`/`EXEC`, which means one round trip for the whole batch, and other clients never see half of it. Reads use one `HMGET` per post in a single pipeline.

Because every write is an increment, you can run several instances against the same Redis, each with its own counter, and the totals still add up. A test runs two counters with 2,000 likes between them and checks the stored total.

Redis doesn't roll back a transaction when one command in it fails (for example a key that holds a different type), so keep the key prefix to this service. The store takes a plain `*redis.Client`; Redis Cluster isn't supported because one batch can touch posts on different slots.

## Behaviour worth knowing

| Case | What happens |
|---|---|
| A user reads right after liking | `GET` adds unsaved changes to the stored totals, so they see their own like straight away. |
| A WebSocket client is slow | `Publish` never waits for it. Each watcher keeps only the newest total per counter, so a slow client skips straight to the current number and memory stays flat. |
| Like then unlike before a flush | The +1 and -1 cancel out and nothing is written. |
| Store is down | Changes stay in memory and are retried on each flush; `OnError` is called and `Stats().Failed` goes up. |
| Shutdown | `Close` stops the flusher and writes what is left. Later adds get `ErrClosed`. |
| Process crashes | Up to one flush interval of changes is lost. That is the cost of write-behind, and why the interval is short. |

Known gaps I plan to close: a store write that times out after it actually succeeded would be applied twice on retry (a batch ID would fix that), there is no per-user like state, so unlike isn't exposed over HTTP, and the server sends no WebSocket pings, so a connection that dies silently is only noticed at the next write.

## Tests

```
go test -race ./...
FEED_REDIS_ADDR=localhost:6379 go test -race ./...   # Redis tests too
go test -run='^$' -bench=. ./...
cd web && npm test
```

The tests cover batching, early flush, failed writes that keep their changes, 10,000 adds from 50 goroutines, slow watchers, unsubscribe, the HTTP API and a real WebSocket client that watches likes arrive. The Redis tests check the hash layout, totals across batches, a cancelled write that the counter keeps and retries, two instances sharing one Redis, and the HTTP API on top of Redis. They are skipped when `FEED_REDIS_ADDR` is unset and fail if it is set but Redis can't be reached. CI starts a Redis 7 service container and runs everything with the race detector on every push.

The web tests cover reconnecting, snapshots, stopping and out-of-order totals with a fake socket. CI also runs the page's client code against the real Go server and builds the page.

## License

MIT
