package metrics

import (
    "net/http"
    "time"

    "github.com/prometheus/client_golang/prometheus"
    "github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
    messagesProcessed = prometheus.NewCounter(
        prometheus.CounterOpts{
            Name: "logintel_messages_processed_total",
            Help: "Total number of log messages processed by this service",
        },
    )

    processingLatency = prometheus.NewHistogram(
        prometheus.HistogramOpts{
            Name:    "logintel_processing_latency_seconds",
            Help:    "Processing latency in seconds",
            Buckets: prometheus.DefBuckets,
        },
    )
)

// Register registers metrics with the Prometheus default registry.
func Register() {
    prometheus.MustRegister(messagesProcessed)
    prometheus.MustRegister(processingLatency)
}

// IncProcessed increments the processed messages counter by n.
func IncProcessed(n int) {
    if n <= 0 {
        return
    }
    messagesProcessed.Add(float64(n))
}

// ObserveLatency records processing latency in seconds.
func ObserveLatency(d time.Duration) {
    processingLatency.Observe(d.Seconds())
}

// StartServer starts an HTTP server exposing /metrics on the given address (e.g. ":9100").
// This call blocks; start it in a goroutine from main.
func StartServer(addr string) error {
    mux := http.NewServeMux()
    mux.Handle("/metrics", promhttp.Handler())
    srv := &http.Server{
        Addr:    addr,
        Handler: mux,
    }
    return srv.ListenAndServe()
}
