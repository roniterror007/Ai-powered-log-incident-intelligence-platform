package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"

	"github.com/ronit/log-intel/config"
	"github.com/ronit/log-intel/internal/ingestion"
	"github.com/ronit/log-intel/internal/kafka"
	"github.com/ronit/log-intel/internal/search"
	"github.com/ronit/log-intel/pkg/backpressure"
)

func main() {
	logger, err := zap.NewProduction()
	if err != nil {
		panic(err)
	}
	defer logger.Sync()

	cfg := config.Load()

	// --- Kafka Producer ---
	producerCfg := kafka.DefaultProducerConfig(cfg.Kafka.Brokers)
	producer, err := kafka.NewProducer(producerCfg, logger)
	if err != nil {
		logger.Fatal("failed to create kafka producer", zap.Error(err))
	}
	defer producer.Close()

	// --- Backpressure Controller ---
	bp := backpressure.New(cfg.Server.BackpressureMax, 100*time.Millisecond)

	// --- OpenSearch (best-effort local indexing fallback) ---
	var osClient *search.Client
	osClient, err = search.NewClient(
		cfg.OpenSearch.Addresses,
		cfg.OpenSearch.Username,
		cfg.OpenSearch.Password,
		cfg.OpenSearch.Index,
		logger,
	)
	if err != nil {
		logger.Warn("failed to create opensearch client; continuing without direct indexing", zap.Error(err))
		osClient = nil
	} else {
		idxCtx, idxCancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := osClient.EnsureIndex(idxCtx); err != nil {
			logger.Warn("failed to ensure opensearch index", zap.Error(err))
		}
		idxCancel()
	}

	// --- HTTP Handler ---
	handler := ingestion.NewHandler(producer, bp, cfg.Kafka.RawTopic, cfg.Kafka.EnrichedTopic, cfg.Server.MaxBatchSize, osClient, logger)

	// --- Router ---
	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	router.Use(gin.Recovery())
	router.Use(requestLogger(logger))

	v1 := router.Group("/api/v1")
	{
		v1.POST("/logs", handler.IngestLogs)
		v1.POST("/log", handler.IngestSingle)
		v1.GET("/pressure", handler.BackpressureStatus)
	}

	router.GET("/health", func(c *gin.Context) {
		bpStatus := bp.Status()
		status := "healthy"
		code := http.StatusOK
		if bpStatus.ShouldBlock {
			status = "unhealthy"
			code = http.StatusServiceUnavailable
		}
		c.JSON(code, gin.H{
			"status":      status,
			"service":     "ingest",
			"utilization": bpStatus.Utilization,
		})
	})

	// --- Server with graceful shutdown ---
	srv := &http.Server{
		Addr:         ":" + cfg.Server.Port,
		Handler:      router,
		ReadTimeout:  cfg.Server.ReadTimeout,
		WriteTimeout: cfg.Server.WriteTimeout,
	}

	go func() {
		logger.Info("ingestion server starting", zap.String("port", cfg.Server.Port))
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Fatal("server failed", zap.Error(err))
		}
	}()

	// Wait for interrupt signal
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("shutting down ingestion server...")

	// Flush Kafka producer before shutting down
	producer.Flush(5000)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		logger.Error("server shutdown error", zap.Error(err))
	}

	logger.Info("ingestion server stopped")
}

func requestLogger(logger *zap.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		latency := time.Since(start)
		status := c.Writer.Status()
		// Only log errors or slow requests to avoid flooding at high ingestion rates
		if status >= 500 || latency > 500*time.Millisecond {
			logger.Warn("slow_or_failed_request",
				zap.String("method", c.Request.Method),
				zap.String("path", c.Request.URL.Path),
				zap.Int("status", status),
				zap.Duration("latency", latency),
			)
		}
	}
}
