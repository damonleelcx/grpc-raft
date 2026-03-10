// Package main 启动 Raft KV 节点：gRPC API + Raft 共识 + Badger 存储 + Prometheus + OpenTelemetry。
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	kvv1 "grpc-raft/api/gen"
	"grpc-raft/pkg/metrics"
	"grpc-raft/pkg/raftnode"
	"grpc-raft/pkg/server"
	"grpc-raft/pkg/telemetry"
)

var (
	grpcAddr    = flag.String("grpc", "0.0.0.0:9000", "gRPC listen address")
	raftAddr    = flag.String("raft", "127.0.0.1:7000", "Raft transport address (gRPC)")
	metricsAddr = flag.String("metrics", "0.0.0.0:9090", "Prometheus metrics HTTP address")
	otlpEndpoint = flag.String("otlp-endpoint", "", "OTLP trace endpoint (e.g. localhost:4317). Empty = use OTEL_EXPORTER_OTLP_ENDPOINT or noop")
	nodeID      = flag.String("id", "node1", "Raft node ID")
	dataDir     = flag.String("data", "./data", "Data directory (raft log, snapshot, badger)")
	peers       = flag.String("peers", "", "Initial cluster: id1=addr1,id2=addr2 (e.g. node1=127.0.0.1:7000,node2=127.0.0.1:7001)")
)

func main() {
	flag.Parse()

	ctx := context.Background()
	shutdownTracer, err := telemetry.InitTracer(ctx, *otlpEndpoint)
	if err != nil {
		log.Fatalf("telemetry: %v", err)
	}
	defer shutdownTracer()

	lis, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		log.Fatalf("listen grpc: %v", err)
	}
	lisRaft, err := net.Listen("tcp", *raftAddr)
	if err != nil {
		log.Fatalf("listen raft: %v", err)
	}

	grpcServer := grpc.NewServer(
		telemetry.NewServerStatsHandler(),
	)
	dialOpts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		telemetry.NewClientStatsHandler(),
	}

	cfg := raftnode.Config{
		NodeID:   *nodeID,
		RaftAddr: *raftAddr,
		DataDir:  *dataDir,
	}
	peersStr := strings.Trim(*peers, `"`)
	if peersStr == "" {
		peersStr = strings.Trim(os.Getenv("PEERS"), `"`)
	}
	if peersStr != "" {
		for _, s := range strings.Split(peersStr, ",") {
			if t := strings.TrimSpace(s); t != "" {
				cfg.Peers = append(cfg.Peers, t)
			}
		}
	}

	node, err := raftnode.New(cfg, grpcServer, dialOpts)
	if err != nil {
		log.Fatalf("raft node: %v", err)
	}
	defer node.Shutdown()

	kvv1.RegisterKVServer(grpcServer, server.NewKVServer(node))

	// Prometheus /metrics
	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler())
	metricsSrv := &http.Server{Addr: *metricsAddr, Handler: mux}
	go func() {
		if err := metricsSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("metrics serve: %v", err)
		}
	}()

	go grpcServer.Serve(lis)
	go grpcServer.Serve(lisRaft)

	// 定期更新 Raft leader 指标
	go func() {
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			metrics.SetRaftLeader(node.IsLeader())
		}
	}()

	fmt.Printf("KV node %s: gRPC %s, Raft %s, metrics %s\n", *nodeID, *grpcAddr, *raftAddr, *metricsAddr)
	fmt.Printf("  Leader: %v\n", node.IsLeader())

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	grpcServer.GracefulStop()
	_ = metricsSrv.Shutdown(ctx)
}
