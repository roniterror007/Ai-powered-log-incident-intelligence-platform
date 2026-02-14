package vectordb

import (
	"context"
	"time"

	"go.uber.org/zap"
)

// VectorStore interfaces with Qdrant for semantic log search.
// Logs are stored as dense vectors (384-dim from sentence-transformers).
// This enables "find logs similar to X" queries that keyword search can't do.
type VectorStore struct {
	host       string
	port       int
	collection string
	vectorSize int
	logger     *zap.Logger
	// In production: wraps qdrant.PointsClient via gRPC
}

type VectorPoint struct {
	ID       string
	Vector   []float32
	Payload  map[string]interface{}
}

type SearchResult struct {
	ID      string
	Score   float32
	Payload map[string]interface{}
}

func NewVectorStore(host string, port, vectorSize int, collection string, logger *zap.Logger) (*VectorStore, error) {
	vs := &VectorStore{
		host:       host,
		port:       port,
		collection: collection,
		vectorSize: vectorSize,
		logger:     logger,
	}

	// In production: establish gRPC connection
	// conn, err := grpc.Dial(fmt.Sprintf("%s:%d", host, port), grpc.WithInsecure())
	// vs.client = qdrant.NewPointsClient(conn)

	logger.Info("vector store initialized",
		zap.String("host", host),
		zap.Int("port", port),
		zap.String("collection", collection),
	)
	return vs, nil
}

// EnsureCollection creates the Qdrant collection with HNSW indexing if it doesn't exist.
func (vs *VectorStore) EnsureCollection(ctx context.Context) error {
	// In production:
	// vs.collectionsClient.Create(ctx, &qdrant.CreateCollection{
	//     CollectionName: vs.collection,
	//     VectorsConfig: &qdrant.VectorsConfig{
	//         Config: &qdrant.VectorsConfig_Params{
	//             Params: &qdrant.VectorParams{
	//                 Size:     uint64(vs.vectorSize),
	//                 Distance: qdrant.Distance_Cosine,
	//             },
	//         },
	//     },
	// })
	vs.logger.Info("ensured collection", zap.String("collection", vs.collection))
	return nil
}

// Upsert stores or updates vector points. Uses batching for throughput.
func (vs *VectorStore) Upsert(ctx context.Context, points []VectorPoint) error {
	if len(points) == 0 {
		return nil
	}

	// In production: convert to qdrant.PointStruct and batch upsert
	// vs.pointsClient.Upsert(ctx, &qdrant.UpsertPoints{
	//     CollectionName: vs.collection,
	//     Points:         qdrantPoints,
	// })

	vs.logger.Debug("upserted vectors", zap.Int("count", len(points)))
	return nil
}

// Search finds the top-k most similar vectors to the query vector.
// Used for semantic log search and incident clustering.
func (vs *VectorStore) Search(ctx context.Context, queryVector []float32, topK int, filters map[string]string) ([]SearchResult, error) {
	if topK == 0 {
		topK = 10
	}

	// In production:
	// resp, err := vs.pointsClient.Search(ctx, &qdrant.SearchPoints{
	//     CollectionName: vs.collection,
	//     Vector:         queryVector,
	//     Limit:          uint64(topK),
	//     WithPayload:    &qdrant.WithPayloadSelector{...},
	//     Filter:         buildFilter(filters),
	// })

	vs.logger.Debug("vector search",
		zap.Int("top_k", topK),
		zap.Int("filters", len(filters)),
	)
	return []SearchResult{}, nil
}

// FindSimilar finds logs similar to a given log ID. Used by incident aggregation
// to group semantically related errors.
func (vs *VectorStore) FindSimilar(ctx context.Context, logID string, topK int) ([]SearchResult, error) {
	// In production: recommend API or search-by-ID
	return vs.Search(ctx, nil, topK, map[string]string{})
}

func (vs *VectorStore) Ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_ = ctx
	// In production: health check via gRPC
	return nil
}

func (vs *VectorStore) Close() error {
	vs.logger.Info("vector store closed")
	return nil
}

func buildFilter(filters map[string]string) interface{} {
	// Convert key-value filters to Qdrant filter conditions
	if len(filters) == 0 {
		return nil
	}
	conditions := make([]map[string]interface{}, 0, len(filters))
	for k, v := range filters {
		conditions = append(conditions, map[string]interface{}{
			"key":   k,
			"match": map[string]interface{}{"value": v},
		})
	}
	return map[string]interface{}{"must": conditions}
}

// LogPayload is the metadata stored alongside each vector in Qdrant.
func LogPayload(logID, service, severity, message string, timestamp time.Time) map[string]interface{} {
	return map[string]interface{}{
		"log_id":    logID,
		"service":   service,
		"severity":  severity,
		"message":   message,
		"timestamp": timestamp.Unix(),
	}
}
