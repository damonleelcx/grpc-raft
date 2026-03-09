// Package storage 提供基于 Badger 的持久化 KV 存储，供 FSM 使用。
package storage

import (
	"context"
	"fmt"
	"path/filepath"

	"github.com/dgraph-io/badger/v4"
)

// Store 封装 Badger，提供 Get/Put/Delete 与迭代接口。
type Store struct {
	db *badger.DB
}

// Open 打开或创建 Badger 数据库，目录为 dir。
func Open(dir string) (*Store, error) {
	path := filepath.Join(dir, "data")
	opts := badger.DefaultOptions(path).
		WithLoggingLevel(badger.WARNING).
		WithSyncWrites(false)
	db, err := badger.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("open badger at %s: %w", path, err)
	}
	return &Store{db: db}, nil
}

// Get 返回 key 对应的 value；不存在则返回 nil, nil。
func (s *Store) Get(ctx context.Context, key []byte) ([]byte, error) {
	var val []byte
	err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(key)
		if err != nil {
			if err == badger.ErrKeyNotFound {
				return nil
			}
			return err
		}
		val, err = item.ValueCopy(nil)
		return err
	})
	return val, err
}

// Put 写入 key-value。
func (s *Store) Put(ctx context.Context, key, value []byte) error {
	return s.db.Update(func(txn *badger.Txn) error {
		return txn.Set(key, value)
	})
}

// Delete 删除 key。
func (s *Store) Delete(ctx context.Context, key []byte) error {
	return s.db.Update(func(txn *badger.Txn) error {
		return txn.Delete(key)
	})
}

// Snapshot 返回当前状态的可迭代快照，供 Raft 生成 snapshot 使用。
func (s *Store) Snapshot(fn func(key, value []byte) error) error {
	return s.db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			item := it.Item()
			k := item.KeyCopy(nil)
			v, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			if err := fn(k, v); err != nil {
				return err
			}
		}
		return nil
	})
}

// RestoreFromSnapshot 用快照数据覆盖当前存储（用于从 snapshot 恢复）。
func (s *Store) RestoreFromSnapshot(fn func(yield func(key, value []byte) bool)) error {
	return s.db.Update(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		for it.Rewind(); it.Valid(); it.Next() {
			if err := txn.Delete(it.Item().KeyCopy(nil)); err != nil {
				return err
			}
		}
		it.Close()
		fn(func(key, value []byte) bool {
			if err := txn.Set(key, value); err != nil {
				return false
			}
			return true
		})
		return nil
	})
}

// Close 关闭数据库。
func (s *Store) Close() error {
	return s.db.Close()
}

// Clear 删除所有 key，用于 Restore 前清空状态。
func (s *Store) Clear(ctx context.Context) error {
	return s.db.Update(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			if err := txn.Delete(it.Item().KeyCopy(nil)); err != nil {
				return err
			}
		}
		return nil
	})
}
