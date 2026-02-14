package config

import (
	"os"
	"strconv"
	"time"
)

type Config struct {
	Kafka      KafkaConfig
	OpenSearch OpenSearchConfig
	Qdrant     QdrantConfig
	Redis      RedisConfig
	Embedding  EmbeddingServiceConfig
	Anomaly    AnomalyServiceConfig
	Server     ServerConfig
}

type KafkaConfig struct {
	Brokers         string
	RawTopic        string
	NormalizedTopic string
	EnrichedTopic   string
	ConsumerGroup   string
	MaxPollRecords  int
}

type OpenSearchConfig struct {
	Addresses []string
	Index     string
	Username  string
	Password  string
}

type QdrantConfig struct {
	Host           string
	Port           int
	CollectionName string
	VectorSize     int
}

type RedisConfig struct {
	Addr     string
	Password string
	DB       int
	TTL      time.Duration
}

type EmbeddingServiceConfig struct {
	URL     string
	Timeout time.Duration
}

type AnomalyServiceConfig struct {
	URL     string
	Timeout time.Duration
}

type ServerConfig struct {
	Port            string
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
	MaxBatchSize    int
	BackpressureMax int
}

func Load() *Config {
	return &Config{
		Kafka: KafkaConfig{
			Brokers:         envOrDefault("KAFKA_BROKERS", "localhost:9092"),
			RawTopic:        envOrDefault("KAFKA_RAW_TOPIC", "logs.raw"),
			NormalizedTopic: envOrDefault("KAFKA_NORMALIZED_TOPIC", "logs.normalized"),
			EnrichedTopic:   envOrDefault("KAFKA_ENRICHED_TOPIC", "logs.enriched"),
			ConsumerGroup:   envOrDefault("KAFKA_CONSUMER_GROUP", "log-intel"),
			MaxPollRecords:  envOrDefaultInt("KAFKA_MAX_POLL", 500),
		},
		OpenSearch: OpenSearchConfig{
			Addresses: []string{envOrDefault("OPENSEARCH_URL", "http://localhost:9200")},
			Index:     envOrDefault("OPENSEARCH_INDEX", "logs"),
			Username:  envOrDefault("OPENSEARCH_USER", "admin"),
			Password:  envOrDefault("OPENSEARCH_PASS", "admin"),
		},
		Qdrant: QdrantConfig{
			Host:           envOrDefault("QDRANT_HOST", "localhost"),
			Port:           envOrDefaultInt("QDRANT_PORT", 6334),
			CollectionName: envOrDefault("QDRANT_COLLECTION", "log_embeddings"),
			VectorSize:     envOrDefaultInt("QDRANT_VECTOR_SIZE", 384),
		},
		Redis: RedisConfig{
			Addr:     envOrDefault("REDIS_ADDR", "localhost:6379"),
			Password: envOrDefault("REDIS_PASSWORD", ""),
			DB:       envOrDefaultInt("REDIS_DB", 0),
			TTL:      time.Duration(envOrDefaultInt("REDIS_TTL_MINUTES", 60)) * time.Minute,
		},
		Embedding: EmbeddingServiceConfig{
			URL:     envOrDefault("EMBEDDING_SERVICE_URL", "http://localhost:8081"),
			Timeout: time.Duration(envOrDefaultInt("EMBEDDING_TIMEOUT_MS", 5000)) * time.Millisecond,
		},
		Anomaly: AnomalyServiceConfig{
			URL:     envOrDefault("ANOMALY_SERVICE_URL", "http://localhost:8082"),
			Timeout: time.Duration(envOrDefaultInt("ANOMALY_TIMEOUT_MS", 5000)) * time.Millisecond,
		},
		Server: ServerConfig{
			Port:            envOrDefault("SERVER_PORT", "8080"),
			ReadTimeout:     10 * time.Second,
			WriteTimeout:    30 * time.Second,
			MaxBatchSize:    envOrDefaultInt("MAX_BATCH_SIZE", 1000),
			BackpressureMax: envOrDefaultInt("BACKPRESSURE_MAX_PENDING", 50000),
		},
	}
}

func envOrDefault(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

func envOrDefaultInt(key string, fallback int) int {
	if val := os.Getenv(key); val != "" {
		if n, err := strconv.Atoi(val); err == nil {
			return n
		}
	}
	return fallback
}
