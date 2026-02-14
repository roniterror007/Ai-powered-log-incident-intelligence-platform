package cache

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

// EmbeddingCache caches embedding vectors keyed by normalized message hash.
// This avoids redundant embedding API calls for repeated log messages —
// in practice, 60-80% of log messages are duplicates across services.
type EmbeddingCache struct {
	client *redis.Client
	ttl    time.Duration
	logger *zap.Logger
	prefix string
}

type CachedEmbedding struct {
	Vector    []float32 `json:"vector"`
	CreatedAt time.Time `json:"created_at"`
}

func NewEmbeddingCache(addr, password string, db int, ttl time.Duration, logger *zap.Logger) *EmbeddingCache {
	client := redis.NewClient(&redis.Options{
		Addr:         addr,
		Password:     password,
		DB:           db,
		PoolSize:     50,
		MinIdleConns: 10,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
	})

	return &EmbeddingCache{
		client: client,
		ttl:    ttl,
		logger: logger,
		prefix: "emb:",
	}
}

// Get retrieves a cached embedding vector for the given message.
func (c *EmbeddingCache) Get(ctx context.Context, normalizedMessage string) ([]float32, bool) {
	key := c.hashKey(normalizedMessage)
	data, err := c.client.Get(ctx, key).Bytes()
	if err != nil {
		if err != redis.Nil {
			c.logger.Warn("cache get error", zap.Error(err))
		}
		return nil, false
	}

	var cached CachedEmbedding
	if err := json.Unmarshal(data, &cached); err != nil {
		c.logger.Warn("cache unmarshal error", zap.Error(err))
		return nil, false
	}

	return cached.Vector, true
}

// Set stores an embedding vector with TTL.
func (c *EmbeddingCache) Set(ctx context.Context, normalizedMessage string, vector []float32) error {
	key := c.hashKey(normalizedMessage)
	cached := CachedEmbedding{
		Vector:    vector,
		CreatedAt: time.Now().UTC(),
	}

	data, err := json.Marshal(cached)
	if err != nil {
		return fmt.Errorf("marshal embedding: %w", err)
	}

	return c.client.Set(ctx, key, data, c.ttl).Err()
}

// GetMulti batch-retrieves embeddings. Returns a map of message→vector
// for cache hits; callers only need to compute embeddings for misses.
func (c *EmbeddingCache) GetMulti(ctx context.Context, messages []string) map[string][]float32 {
	results := make(map[string][]float32)

	pipe := c.client.Pipeline()
	cmds := make(map[string]*redis.StringCmd, len(messages))
	for _, msg := range messages {
		key := c.hashKey(msg)
		cmds[msg] = pipe.Get(ctx, key)
	}
	pipe.Exec(ctx)

	for msg, cmd := range cmds {
		data, err := cmd.Bytes()
		if err != nil {
			continue
		}
		var cached CachedEmbedding
		if err := json.Unmarshal(data, &cached); err != nil {
			continue
		}
		results[msg] = cached.Vector
	}

	return results
}

func (c *EmbeddingCache) hashKey(message string) string {
	h := sha256.Sum256([]byte(message))
	return c.prefix + hex.EncodeToString(h[:16]) // 128-bit key
}

func (c *EmbeddingCache) Ping(ctx context.Context) error {
	return c.client.Ping(ctx).Err()
}

func (c *EmbeddingCache) Close() error {
	return c.client.Close()
}
