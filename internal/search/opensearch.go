package search

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/opensearch-project/opensearch-go/v2"
	"github.com/opensearch-project/opensearch-go/v2/opensearchapi"
	"go.uber.org/zap"

	"github.com/ronit/log-intel/internal/models"
)

// Client wraps OpenSearch for full-text log search.
// This is the fallback search path when vector DB is unavailable —
// ensures the system always supports log querying.
type Client struct {
	os     *opensearch.Client
	index  string
	logger *zap.Logger
}

func NewClient(addresses []string, username, password, index string, logger *zap.Logger) (*Client, error) {
	cfg := opensearch.Config{
		Addresses: addresses,
		Username:  username,
		Password:  password,
	}

	client, err := opensearch.NewClient(cfg)
	if err != nil {
		return nil, fmt.Errorf("create opensearch client: %w", err)
	}

	return &Client{
		os:     client,
		index:  index,
		logger: logger,
	}, nil
}

// IndexLog stores a single log entry for full-text search.
func (c *Client) IndexLog(ctx context.Context, log models.EnrichedLog) error {
	data, err := json.Marshal(log)
	if err != nil {
		return fmt.Errorf("marshal log: %w", err)
	}

	resp, err := c.os.Index(c.index, bytes.NewReader(data), func(r *opensearchapi.IndexRequest) {
		r.DocumentID = log.ID
	})
	if err != nil {
		return fmt.Errorf("index log: %w", err)
	}
	defer resp.Body.Close()

	if resp.IsError() {
		return fmt.Errorf("index response error: %s", resp.String())
	}
	return nil
}

// BulkIndex indexes multiple logs in a single request for throughput.
func (c *Client) BulkIndex(ctx context.Context, logs []models.EnrichedLog) error {
	if len(logs) == 0 {
		return nil
	}

	var buf bytes.Buffer
	for _, log := range logs {
		meta := fmt.Sprintf(`{"index":{"_index":"%s","_id":"%s"}}`, c.index, log.ID)
		buf.WriteString(meta)
		buf.WriteByte('\n')

		data, err := json.Marshal(log)
		if err != nil {
			return fmt.Errorf("marshal log %s: %w", log.ID, err)
		}
		buf.Write(data)
		buf.WriteByte('\n')
	}

	resp, err := c.os.Bulk(bytes.NewReader(buf.Bytes()))
	if err != nil {
		return fmt.Errorf("bulk index: %w", err)
	}
	defer resp.Body.Close()

	if resp.IsError() {
		return fmt.Errorf("bulk response error: %s", resp.String())
	}

	c.logger.Debug("bulk indexed logs", zap.Int("count", len(logs)))
	return nil
}

// Search performs a full-text query with optional filters.
func (c *Client) Search(ctx context.Context, req models.QueryRequest) ([]models.EnrichedLog, error) {
	limit := req.Limit
	if limit == 0 || limit > 100 {
		limit = 50
	}

	query := buildQuery(req)
	data, err := json.Marshal(query)
	if err != nil {
		return nil, fmt.Errorf("marshal query: %w", err)
	}

	resp, err := c.os.Search(
		func(r *opensearchapi.SearchRequest) {
			r.Index = []string{c.index}
			r.Body = bytes.NewReader(data)
		},
	)
	if err != nil {
		return nil, fmt.Errorf("search: %w", err)
	}
	defer resp.Body.Close()

	if resp.IsError() {
		return nil, fmt.Errorf("search error: %s", resp.String())
	}

	var result searchResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("decode response: %w", err)
	}

	logs := make([]models.EnrichedLog, 0, len(result.Hits.Hits))
	for _, hit := range result.Hits.Hits {
		var log models.EnrichedLog
		if err := json.Unmarshal(hit.Source, &log); err != nil {
			c.logger.Warn("unmarshal hit", zap.Error(err))
			continue
		}
		logs = append(logs, log)
	}

	_ = limit
	return logs, nil
}

func buildQuery(req models.QueryRequest) map[string]interface{} {
	must := []map[string]interface{}{}

	if req.Query != "" {
		must = append(must, map[string]interface{}{
			"multi_match": map[string]interface{}{
				"query":  req.Query,
				"fields": []string{"raw_message", "normalized_message", "service"},
			},
		})
	}

	if req.Severity != "" {
		must = append(must, map[string]interface{}{
			"term": map[string]interface{}{"severity": req.Severity},
		})
	}

	if len(req.Services) > 0 {
		must = append(must, map[string]interface{}{
			"terms": map[string]interface{}{"service": req.Services},
		})
	}

	filter := []map[string]interface{}{}
	if req.From != "" || req.To != "" {
		rangeQ := map[string]interface{}{}
		if req.From != "" {
			rangeQ["gte"] = req.From
		}
		if req.To != "" {
			rangeQ["lte"] = req.To
		}
		filter = append(filter, map[string]interface{}{
			"range": map[string]interface{}{"timestamp": rangeQ},
		})
	}

	if len(must) == 0 {
		must = append(must, map[string]interface{}{"match_all": map[string]interface{}{}})
	}

	limit := req.Limit
	if limit == 0 {
		limit = 50
	}

	return map[string]interface{}{
		"size": limit,
		"sort": []map[string]interface{}{
			{"timestamp": map[string]interface{}{"order": "desc"}},
		},
		"query": map[string]interface{}{
			"bool": map[string]interface{}{
				"must":   must,
				"filter": filter,
			},
		},
	}
}

// EnsureIndex creates the log index with optimized mappings if it doesn't exist.
func (c *Client) EnsureIndex(ctx context.Context) error {
	mapping := `{
		"settings": {
			"number_of_shards": 3,
			"number_of_replicas": 1,
			"refresh_interval": "5s"
		},
		"mappings": {
			"properties": {
				"id":                  {"type": "keyword"},
				"timestamp":           {"type": "date"},
				"service":             {"type": "keyword"},
				"severity":            {"type": "keyword"},
				"raw_message":         {"type": "text", "analyzer": "standard"},
				"normalized_message":  {"type": "text", "analyzer": "standard"},
				"host":                {"type": "keyword"},
				"trace_id":            {"type": "keyword"},
				"span_id":             {"type": "keyword"},
				"anomaly_score":       {"type": "float"},
				"cluster_id":          {"type": "keyword"}
			}
		}
	}`

	resp, err := c.os.Indices.Create(c.index, func(r *opensearchapi.IndicesCreateRequest) {
		r.Body = bytes.NewReader([]byte(mapping))
	})
	if err != nil {
		return fmt.Errorf("create index: %w", err)
	}
	defer resp.Body.Close()

	c.logger.Info("ensured opensearch index", zap.String("index", c.index))
	return nil
}

func (c *Client) Ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_ = ctx
	resp, err := c.os.Ping()
	if err != nil {
		return err
	}
	resp.Body.Close()
	return nil
}

type searchResponse struct {
	Hits struct {
		Hits []struct {
			Source json.RawMessage `json:"_source"`
		} `json:"hits"`
	} `json:"hits"`
}
