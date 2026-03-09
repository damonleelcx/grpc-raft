// Package transport 表示 Raft 节点间通信。
//
// 使用 github.com/Jille/raft-grpc-transport 通过 gRPC 传输 Raft RPC，
// 与 KV gRPC 服务复用同一端口，在 pkg/raftnode 中注册到 gRPC server。
package transport
