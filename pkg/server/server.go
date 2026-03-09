// Package server 实现 KV gRPC 服务，将写请求通过 Raft Apply，读请求走本地 FSM，Watch 通过本地事件广播。
package server

import (
	"context"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	kvv1 "grpc-raft/api/gen"
	"grpc-raft/pkg/fsm"
	"grpc-raft/pkg/metrics"
	"grpc-raft/pkg/raftnode"
)

// KVServer 实现 kv.v1.KV gRPC 服务。
type KVServer struct {
	kvv1.UnimplementedKVServer
	node *raftnode.Node
	// watch 按 key 的 string 形式分发事件
	watchMu sync.RWMutex
	watchCh map[string][]chan *kvv1.WatchEvent
}

// NewKVServer 返回绑定到给定 Raft 节点的 KV 服务实现。
func NewKVServer(node *raftnode.Node) *KVServer {
	return &KVServer{node: node, watchCh: make(map[string][]chan *kvv1.WatchEvent)}
}

// Put 通过 Raft Apply 写入 key-value；仅 Leader 可写。
func (s *KVServer) Put(ctx context.Context, req *kvv1.PutRequest) (*kvv1.PutResponse, error) {
	start := time.Now()
	defer func() {
		metrics.SetRaftLeader(s.node.IsLeader())
	}()
	if !s.node.IsLeader() {
		metrics.RecordKVRequest("Put", "error", time.Since(start))
		return &kvv1.PutResponse{Ok: false, Error: "not leader"}, status.Error(codes.FailedPrecondition, "not leader")
	}
	cmd := fsm.EncodePut(req.Key, req.Value)
	applyStart := time.Now()
	_, err := s.node.Apply(cmd, 5*time.Second)
	metrics.ObserveRaftApply(time.Since(applyStart))
	if err != nil {
		metrics.RecordKVRequest("Put", "error", time.Since(start))
		return &kvv1.PutResponse{Ok: false, Error: err.Error()}, err
	}
	s.broadcastWatch(req.Key, &kvv1.WatchEvent{Key: req.Key, Event: &kvv1.WatchEvent_Value{Value: req.Value}})
	metrics.RecordKVRequest("Put", "ok", time.Since(start))
	return &kvv1.PutResponse{Ok: true}, nil
}

// Get 从本地状态机读取，不经过 Raft。
func (s *KVServer) Get(ctx context.Context, req *kvv1.GetRequest) (*kvv1.GetResponse, error) {
	start := time.Now()
	defer func() { metrics.SetRaftLeader(s.node.IsLeader()) }()
	val, err := s.node.Get(ctx, req.Key)
	if err != nil {
		metrics.RecordKVRequest("Get", "error", time.Since(start))
		return &kvv1.GetResponse{Error: err.Error()}, err
	}
	metrics.RecordKVRequest("Get", "ok", time.Since(start))
	return &kvv1.GetResponse{Value: val, Found: len(val) > 0}, nil
}

// Delete 通过 Raft Apply 删除 key。
func (s *KVServer) Delete(ctx context.Context, req *kvv1.DeleteRequest) (*kvv1.DeleteResponse, error) {
	start := time.Now()
	defer func() { metrics.SetRaftLeader(s.node.IsLeader()) }()
	if !s.node.IsLeader() {
		metrics.RecordKVRequest("Delete", "error", time.Since(start))
		return &kvv1.DeleteResponse{Error: "not leader"}, status.Error(codes.FailedPrecondition, "not leader")
	}
	cmd := fsm.EncodeDelete(req.Key)
	applyStart := time.Now()
	_, err := s.node.Apply(cmd, 5*time.Second)
	metrics.ObserveRaftApply(time.Since(applyStart))
	if err != nil {
		metrics.RecordKVRequest("Delete", "error", time.Since(start))
		return &kvv1.DeleteResponse{Ok: false, Error: err.Error()}, err
	}
	s.broadcastWatch(req.Key, &kvv1.WatchEvent{Key: req.Key, Event: &kvv1.WatchEvent_Deleted{Deleted: true}})
	metrics.RecordKVRequest("Delete", "ok", time.Since(start))
	return &kvv1.DeleteResponse{Ok: true, Existed: true}, nil
}

// Watch 订阅 key 的变更并流式返回事件。
func (s *KVServer) Watch(req *kvv1.WatchRequest, stream grpc.ServerStreamingServer[kvv1.WatchEvent]) error {
	metrics.WatchSubscribers.Inc()
	defer metrics.WatchSubscribers.Dec()
	defer func() { metrics.SetRaftLeader(s.node.IsLeader()) }()
	keyStr := string(req.Key)
	ch := make(chan *kvv1.WatchEvent, 8)
	s.watchMu.Lock()
	s.watchCh[keyStr] = append(s.watchCh[keyStr], ch)
	s.watchMu.Unlock()
	defer func() {
		s.watchMu.Lock()
		defer s.watchMu.Unlock()
		sl := s.watchCh[keyStr]
		for i, c := range sl {
			if c == ch {
				s.watchCh[keyStr] = append(sl[:i], sl[i+1:]...)
				break
			}
		}
		close(ch)
	}()
	for ev := range ch {
		if err := stream.Send(ev); err != nil {
			return err
		}
	}
	return nil
}

func (s *KVServer) broadcastWatch(key []byte, ev *kvv1.WatchEvent) {
	keyStr := string(key)
	s.watchMu.RLock()
	subs := s.watchCh[keyStr]
	if len(subs) == 0 {
		s.watchMu.RUnlock()
		return
	}
	// 复制一份，避免在 Send 时持锁
	copies := make([]chan *kvv1.WatchEvent, len(subs))
	copy(copies, subs)
	s.watchMu.RUnlock()
	for _, ch := range copies {
		select {
		case ch <- ev:
		default:
			// 非阻塞，避免慢消费者拖死
		}
	}
}
