// Package wal 表示 Raft 的写前日志（WAL）。
//
// 在本项目中，WAL 由 Raft 的 LogStore 实现（见 pkg/raftnode），
// 使用 hashicorp/raft-boltdb 持久化 Raft log 到 raft.db，
// 保证在重启或恢复时能重放已提交的 log 到 FSM。
package wal
