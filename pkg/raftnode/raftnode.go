// Package raftnode 组装 Raft 节点：LogStore(BoltDB)、SnapshotStore、gRPC Transport、FSM。
package raftnode

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	transport "github.com/Jille/raft-grpc-transport"
	"google.golang.org/grpc"

	"grpc-raft/pkg/fsm"
	"grpc-raft/pkg/storage"
)

// Config 为 Raft 节点配置。
type Config struct {
	// NodeID 本节点 ID（如 "node1"）
	NodeID string
	// RaftAddr 本节点 Raft 通信地址（如 "127.0.0.1:7001"），用于 gRPC transport
	RaftAddr string
	// DataDir 数据目录（raft log、snapshot、badger 均在其下）
	DataDir string
	// Peers 初始集群节点地址，格式 "nodeId=addr"，如 "node1=127.0.0.1:7001,node2=127.0.0.1:7002"
	Peers []string
}

// Node 封装 Raft 与 FSM/Storage，对外提供 Apply 与只读 Get。
type Node struct {
	raft   *raft.Raft
	store  *storage.Store
	fsm    *fsm.FSM
	config Config
}

// New 创建并启动 Raft 节点。需在调用前将 gRPC transport 注册到 grpcServer。
func New(cfg Config, grpcServer *grpc.Server, dialOpts []grpc.DialOption) (*Node, error) {
	dataDir := cfg.DataDir
	if dataDir == "" {
		dataDir = "./data"
	}

	store, err := storage.Open(dataDir)
	if err != nil {
		return nil, fmt.Errorf("storage: %w", err)
	}

	fsmInst := fsm.New(store)

	logPath := filepath.Join(dataDir, "raft.db")
	logStore, err := raftboltdb.NewBoltStore(logPath)
	if err != nil {
		store.Close()
		return nil, fmt.Errorf("raft log store: %w", err)
	}

	snapDir := filepath.Join(dataDir, "snapshots")
	snapStore, err := raft.NewFileSnapshotStore(snapDir, 2, nil)
	if err != nil {
		logStore.Close()
		store.Close()
		return nil, fmt.Errorf("snapshot store: %w", err)
	}

	tm := transport.New(raft.ServerAddress(cfg.RaftAddr), dialOpts)
	tm.Register(grpcServer)

	raftCfg := raft.DefaultConfig()
	raftCfg.LocalID = raft.ServerID(cfg.NodeID)
	raftCfg.SnapshotInterval = 30 * time.Second
	raftCfg.SnapshotThreshold = 1024

	r, err := raft.NewRaft(raftCfg, fsmInst, logStore, logStore, snapStore, tm.Transport())
	if err != nil {
		store.Close()
		return nil, fmt.Errorf("raft.NewRaft: %w", err)
	}

	if len(cfg.Peers) > 0 {
		var cfguration raft.Configuration
		for _, p := range cfg.Peers {
			p = strings.TrimSpace(p)
			idx := strings.Index(p, "=")
			if idx <= 0 || idx == len(p)-1 {
				continue
			}
			id, addr := p[:idx], strings.TrimSpace(p[idx+1:])
			if id == "" || addr == "" {
				continue
			}
			cfguration.Servers = append(cfguration.Servers, raft.Server{
				ID:      raft.ServerID(id),
				Address: raft.ServerAddress(addr),
			})
		}
		if len(cfguration.Servers) > 0 {
			f := r.BootstrapCluster(cfguration)
			if err := f.Error(); err != nil && err != raft.ErrCantBootstrap {
				r.Shutdown()
				store.Close()
				return nil, fmt.Errorf("bootstrap: %w", err)
			}
		}
	}

	return &Node{raft: r, store: store, fsm: fsmInst, config: cfg}, nil
}

// Apply 将命令提交到 Raft，多数派确认后由 FSM 应用。
func (n *Node) Apply(cmd []byte, timeout time.Duration) (interface{}, error) {
	f := n.raft.Apply(cmd, timeout)
	if err := f.Error(); err != nil {
		return nil, err
	}
	return f.Response(), nil
}

// Get 从本地状态机（Badger）读 key，不经过 Raft。仅适用于读已提交数据。
func (n *Node) Get(ctx context.Context, key []byte) ([]byte, error) {
	return n.store.Get(ctx, key)
}

// IsLeader 返回当前节点是否为 Leader。
func (n *Node) IsLeader() bool {
	return n.raft.State() == raft.Leader
}

// Leader 返回当前 Leader 地址（若已知）。
func (n *Node) Leader() string {
	return string(n.raft.Leader())
}

// Shutdown 关闭 Raft 与存储。
func (n *Node) Shutdown() error {
	n.raft.Shutdown()
	return n.store.Close()
}

// Store 返回底层 Store，供 Watch 等迭代使用。
func (n *Node) Store() *storage.Store {
	return n.store
}

// Raft 返回 *raft.Raft，供高级用法。
func (n *Node) Raft() *raft.Raft {
	return n.raft
}
