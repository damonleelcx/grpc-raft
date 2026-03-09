// Package metrics 暴露 Prometheus 指标：KV 请求、Raft 状态、Apply 延迟等。
package metrics

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const namespace = "raft_kv"

var (
	// KV 请求
	KVRequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{Namespace: namespace, Name: "kv_requests_total", Help: "Total KV API requests by method and status"},
		[]string{"method", "status"},
	)
	KVRequestDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "kv_request_duration_seconds",
			Help:      "KV request duration in seconds",
			Buckets:   prometheus.DefBuckets,
		},
		[]string{"method"},
	)
	// Raft 状态（由调用方 Set）
	RaftIsLeader = promauto.NewGauge(
		prometheus.GaugeOpts{Namespace: namespace, Name: "raft_leader", Help: "1 if this node is Raft leader, 0 otherwise"},
	)
	RaftApplyDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "raft_apply_duration_seconds",
			Help:      "Raft apply duration in seconds",
			Buckets:   prometheus.DefBuckets,
		},
	)
	// Watch 订阅数
	WatchSubscribers = promauto.NewGauge(
		prometheus.GaugeOpts{Namespace: namespace, Name: "watch_subscribers", Help: "Current number of Watch stream subscribers"},
	)
)

// RecordKVRequest 记录一次 KV 请求（method: Put/Get/Delete/Watch，status: ok 或 error）。
func RecordKVRequest(method, status string, duration time.Duration) {
	KVRequestsTotal.WithLabelValues(method, status).Inc()
	KVRequestDuration.WithLabelValues(method).Observe(duration.Seconds())
}

// SetRaftLeader 设置当前节点是否为 Leader（1/0）。
func SetRaftLeader(isLeader bool) {
	if isLeader {
		RaftIsLeader.Set(1)
	} else {
		RaftIsLeader.Set(0)
	}
}

// ObserveRaftApply 记录一次 Raft Apply 耗时。
func ObserveRaftApply(d time.Duration) {
	RaftApplyDuration.Observe(d.Seconds())
}

// Handler 返回 Prometheus HTTP handler，用于 GET /metrics。
func Handler() http.Handler {
	return promhttp.Handler()
}

// MustRegister 将默认的 Prometheus 注册表用于自动注册；若需自定义注册表可在此扩展。
func MustRegister(cs ...prometheus.Collector) {
	for _, c := range cs {
		prometheus.MustRegister(c)
	}
}
