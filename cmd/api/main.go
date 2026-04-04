package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"

	"github.com/ronit/log-intel/config"
	"github.com/ronit/log-intel/internal/aggregation"
	"github.com/ronit/log-intel/internal/health"
	"github.com/ronit/log-intel/internal/models"
	"github.com/ronit/log-intel/internal/search"
	"github.com/ronit/log-intel/internal/vectordb"
	"github.com/ronit/log-intel/pkg/circuitbreaker"
)

// API server: provides query endpoints for searching logs, viewing incidents,
// and performing semantic search. Separate from ingestion for independent scaling.
func main() {
	logger, err := zap.NewProduction()
	if err != nil {
		panic(err)
	}
	defer logger.Sync()

	cfg := config.Load()

	// --- OpenSearch ---
	osClient, err := search.NewClient(
		cfg.OpenSearch.Addresses, cfg.OpenSearch.Username,
		cfg.OpenSearch.Password, cfg.OpenSearch.Index, logger,
	)
	if err != nil {
		logger.Fatal("failed to create opensearch client", zap.Error(err))
	}

	idxCtx, idxCancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := osClient.EnsureIndex(idxCtx); err != nil {
		logger.Warn("failed to ensure opensearch index", zap.Error(err))
	}
	idxCancel()

	// --- Vector Store ---
	vs, err := vectordb.NewVectorStore(
		cfg.Qdrant.Host, cfg.Qdrant.Port, cfg.Qdrant.VectorSize,
		cfg.Qdrant.CollectionName, logger,
	)
	if err != nil {
		logger.Fatal("failed to create vector store", zap.Error(err))
	}
	defer vs.Close()

	// --- Clusterer (read-only for API) ---
	clusterer := aggregation.NewClusterer(vs, aggregation.DefaultClustererConfig(), logger)

	// --- Circuit breaker for embedding service ---
	embeddingCB := circuitbreaker.New(5, 3, 30*time.Second)

	// --- Health checker ---
	checker := health.NewChecker()

	// --- Router ---
	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	router.Use(gin.Recovery())

	api := router.Group("/api/v1")
	{
		// Full-text search
		api.POST("/search", func(c *gin.Context) {
			var req models.QueryRequest
			if err := c.ShouldBindJSON(&req); err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			results, err := osClient.Search(c.Request.Context(), req)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": "search failed"})
				logger.Error("search failed", zap.Error(err))
				return
			}
			c.JSON(http.StatusOK, gin.H{"results": results, "count": len(results)})
		})

		// Semantic search — uses embedding service to vectorize the query,
		// then searches Qdrant for similar log vectors.
		api.POST("/search/semantic", func(c *gin.Context) {
			var req models.SemanticSearchRequest
			if err := c.ShouldBindJSON(&req); err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}

			topK := req.TopK
			if topK == 0 {
				topK = 10
			}

			// Get embedding for query text
			var queryVector []float32
			err := embeddingCB.Execute(func() error {
				vec, err := getQueryEmbedding(cfg.Embedding.URL, req.Text, cfg.Embedding.Timeout)
				if err != nil {
					return err
				}
				queryVector = vec
				return nil
			})

			if err != nil {
				// Fallback to keyword search when embedding service is unavailable
				logger.Warn("embedding service unavailable, falling back to keyword search", zap.Error(err))
				results, err := osClient.Search(c.Request.Context(), models.QueryRequest{
					Query:    req.Text,
					Services: req.Services,
					Limit:    topK,
				})
				if err != nil {
					c.JSON(http.StatusInternalServerError, gin.H{"error": "search failed"})
					return
				}
				c.JSON(http.StatusOK, gin.H{
					"results":  results,
					"count":    len(results),
					"fallback": "keyword_search",
				})
				return
			}

			// Vector similarity search
			filters := map[string]string{}
			if len(req.Services) > 0 {
				filters["service"] = req.Services[0]
			}
			results, err := vs.Search(c.Request.Context(), queryVector, topK, filters)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": "vector search failed"})
				return
			}
			if len(results) == 0 {
				fallback, err := osClient.Search(c.Request.Context(), models.QueryRequest{
					Query:    req.Text,
					Services: req.Services,
					Limit:    topK,
				})
				if err != nil {
					c.JSON(http.StatusInternalServerError, gin.H{"error": "search failed"})
					return
				}
				c.JSON(http.StatusOK, gin.H{
					"results":  fallback,
					"count":    len(fallback),
					"fallback": "keyword_search",
				})
				return
			}
			c.JSON(http.StatusOK, gin.H{"results": results, "count": len(results)})
		})

		// Incidents
		api.GET("/incidents", func(c *gin.Context) {
			logs, err := osClient.Search(c.Request.Context(), models.QueryRequest{
				Query: "",
				Limit: 500,
			})
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to fetch logs for incidents"})
				return
			}

			tempClusterer := aggregation.NewClusterer(vs, aggregation.DefaultClustererConfig(), logger)
			tempClusterer.ClusterLogs(c.Request.Context(), logs)
			incidents := tempClusterer.GetActiveIncidents()
			c.JSON(http.StatusOK, gin.H{"incidents": incidents, "count": len(incidents)})
		})

		api.GET("/incidents/:id", func(c *gin.Context) {
			id := c.Param("id")
			for _, inc := range clusterer.GetActiveIncidents() {
				if inc.ID == id {
					c.JSON(http.StatusOK, inc)
					return
				}
			}
			c.JSON(http.StatusNotFound, gin.H{"error": "incident not found"})
		})
	}

	// Health endpoint
	router.GET("/health", func(c *gin.Context) {
		report := checker.RunChecks(c.Request.Context(), map[string]health.Pingable{
			"opensearch": osClient,
			"qdrant":     vs,
		})
		status := http.StatusOK
		if report.Status == "unhealthy" {
			status = http.StatusServiceUnavailable
		}
		c.JSON(status, report)
	})

	// --- Server ---
	port := os.Getenv("API_PORT")
	if port == "" {
		port = "8090"
	}

	srv := &http.Server{
		Addr:         ":" + port,
		Handler:      router,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 30 * time.Second,
	}

	go func() {
		logger.Info("API server starting", zap.String("port", port))
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Fatal("server failed", zap.Error(err))
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	srv.Shutdown(ctx)
	logger.Info("API server stopped")
}

// getQueryEmbedding calls the Python embedding service to vectorize a query string.
func getQueryEmbedding(baseURL, text string, timeout time.Duration) ([]float32, error) {
	client := &http.Client{Timeout: timeout}

	body, _ := json.Marshal(map[string]interface{}{
		"texts": []string{text},
	})

	resp, err := client.Post(baseURL+"/embed", "application/json", bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("embedding request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("embedding service returned %d", resp.StatusCode)
	}

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}

	var result struct {
		Embeddings [][]float32 `json:"embeddings"`
	}
	if err := json.Unmarshal(respBody, &result); err != nil {
		return nil, fmt.Errorf("unmarshal response: %w", err)
	}

	if len(result.Embeddings) == 0 {
		return nil, fmt.Errorf("empty embedding response")
	}

	return result.Embeddings[0], nil
}
