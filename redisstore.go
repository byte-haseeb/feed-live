package feed

import (
	"context"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"
)

// RedisStore keeps the totals in Redis, one hash per post:
//
//	HGETALL feed:post:p1  ->  likes 120, comments 7
//
// Several app instances can share it, each with its own Counter, and the
// totals still add up because every write is an HINCRBY.
type RedisStore struct {
	rdb    *redis.Client
	prefix string
}

// NewRedisStore returns a store that uses rdb. Keys start with prefix
// ("feed:" if empty), so tests and apps can share one Redis without clashing.
func NewRedisStore(rdb *redis.Client, prefix string) *RedisStore {
	if prefix == "" {
		prefix = "feed:"
	}
	return &RedisStore{rdb: rdb, prefix: prefix}
}

func (s *RedisStore) key(post string) string { return s.prefix + "post:" + post }

// ApplyDeltas sends one HINCRBY per counter inside MULTI/EXEC, so the whole
// batch costs one round trip and other clients never see half of it.
func (s *RedisStore) ApplyDeltas(ctx context.Context, deltas map[Key]int64) (map[Key]int64, error) {
	if len(deltas) == 0 {
		return map[Key]int64{}, nil
	}
	cmds := make(map[Key]*redis.IntCmd, len(deltas))
	_, err := s.rdb.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		for k, d := range deltas {
			cmds[k] = pipe.HIncrBy(ctx, s.key(k.Post), string(k.Kind), d)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("feed: redis apply: %w", err)
	}
	out := make(map[Key]int64, len(cmds))
	for k, cmd := range cmds {
		out[k] = cmd.Val()
	}
	return out, nil
}

// Get reads the totals with one HMGET per post, all in one pipeline.
// Counters that were never written are 0.
func (s *RedisStore) Get(ctx context.Context, keys []Key) (map[Key]int64, error) {
	out := make(map[Key]int64, len(keys))
	if len(keys) == 0 {
		return out, nil
	}
	byPost := make(map[string][]Key)
	var posts []string
	for _, k := range keys {
		if _, seen := byPost[k.Post]; !seen {
			posts = append(posts, k.Post)
		}
		byPost[k.Post] = append(byPost[k.Post], k)
	}

	cmds := make([]*redis.SliceCmd, len(posts))
	_, err := s.rdb.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		for i, post := range posts {
			fields := make([]string, len(byPost[post]))
			for j, k := range byPost[post] {
				fields[j] = string(k.Kind)
			}
			cmds[i] = pipe.HMGet(ctx, s.key(post), fields...)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("feed: redis get: %w", err)
	}

	for i, post := range posts {
		vals := cmds[i].Val()
		for j, k := range byPost[post] {
			if j >= len(vals) || vals[j] == nil {
				out[k] = 0
				continue
			}
			str, ok := vals[j].(string)
			if !ok {
				return nil, fmt.Errorf("feed: redis get %s: unexpected %T", s.key(post), vals[j])
			}
			n, err := strconv.ParseInt(str, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("feed: redis get %s %s: %w", s.key(post), k.Kind, err)
			}
			out[k] = n
		}
	}
	return out, nil
}
