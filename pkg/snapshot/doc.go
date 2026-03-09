// Package snapshot 表示 Raft 快照组件。
//
// 快照用于：1) 压缩 log；2) 新节点加入时快速同步状态。
// 实现位于 pkg/raftnode（raft.NewFileSnapshotStore）与 pkg/fsm（FSMSnapshot.Persist / Restore）。
package snapshot
