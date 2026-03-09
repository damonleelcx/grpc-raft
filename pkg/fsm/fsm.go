// Package fsm 实现 Raft 的有限状态机：将已提交的 log 应用到 storage（Badger）。
package fsm

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/gob"
	"io"

	"github.com/hashicorp/raft"

	"grpc-raft/pkg/storage"
)

const (
	cmdPut    byte = 1
	cmdDelete byte = 2
)

// FSM 实现 hashicorp/raft.FSM，将 Put/Delete 命令应用到 storage。
type FSM struct {
	store *storage.Store
}

// New 返回使用给定 store 的 FSM。
func New(store *storage.Store) *FSM {
	return &FSM{store: store}
}

// Apply 应用一条 Raft log entry 到状态机。
// data 格式: [1 byte type][key len 4 bytes][key][value len 4 bytes][value]（Put）或 [1 byte type][key len 4 bytes][key]（Delete）
func (f *FSM) Apply(log *raft.Log) interface{} {
	if len(log.Data) < 5 {
		return nil
	}
	cmd := log.Data[0]
	br := bytes.NewReader(log.Data[1:])
	var keyLen uint32
	if err := binary.Read(br, binary.BigEndian, &keyLen); err != nil {
		return nil
	}
	key := make([]byte, keyLen)
	if _, err := br.Read(key); err != nil {
		return nil
	}
	ctx := context.Background()
	switch cmd {
	case cmdPut:
		var valLen uint32
		if err := binary.Read(br, binary.BigEndian, &valLen); err != nil {
			return nil
		}
		val := make([]byte, valLen)
		if _, err := br.Read(val); err != nil {
			return nil
		}
		if err := f.store.Put(ctx, key, val); err != nil {
			return err
		}
	case cmdDelete:
		if err := f.store.Delete(ctx, key); err != nil {
			return err
		}
	}
	return nil
}

// Snapshot 返回当前状态机的快照接口，供 Raft 持久化与传输。
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	return &snapshot{store: f.store}, nil
}

// Restore 从快照恢复状态机（例如新节点加入或重放 snapshot）。
func (f *FSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	if err := f.store.Clear(context.Background()); err != nil {
		return err
	}
	dec := gob.NewDecoder(rc)
	for {
		var k, v []byte
		if err := dec.Decode(&k); err != nil {
			if err == io.EOF {
				break
			}
			return err
		}
		if err := dec.Decode(&v); err != nil {
			return err
		}
		if err := f.store.Put(context.Background(), k, v); err != nil {
			return err
		}
	}
	return nil
}

// snapshot 实现 raft.FSMSnapshot。
type snapshot struct {
	store *storage.Store
}

func (s *snapshot) Persist(sink raft.SnapshotSink) error {
	enc := gob.NewEncoder(sink)
	err := s.store.Snapshot(func(key, value []byte) error {
		if err := enc.Encode(key); err != nil {
			return err
		}
		return enc.Encode(value)
	})
	if err != nil {
		sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *snapshot) Release() {}

// EncodePut 将 Put 命令编码为 FSM.Apply 使用的 []byte。
func EncodePut(key, value []byte) []byte {
	buf := make([]byte, 0, 1+4+len(key)+4+len(value))
	buf = append(buf, cmdPut)
	var tmp [4]byte
	binary.BigEndian.PutUint32(tmp[:], uint32(len(key)))
	buf = append(buf, tmp[:]...)
	buf = append(buf, key...)
	binary.BigEndian.PutUint32(tmp[:], uint32(len(value)))
	buf = append(buf, tmp[:]...)
	buf = append(buf, value...)
	return buf
}

// EncodeDelete 将 Delete 命令编码为 FSM.Apply 使用的 []byte。
func EncodeDelete(key []byte) []byte {
	buf := make([]byte, 0, 1+4+len(key))
	buf = append(buf, cmdDelete)
	var tmp [4]byte
	binary.BigEndian.PutUint32(tmp[:], uint32(len(key)))
	buf = append(buf, tmp[:]...)
	buf = append(buf, key...)
	return buf
}
