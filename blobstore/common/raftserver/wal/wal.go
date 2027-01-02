// Copyright 2022 The CubeFS Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
// implied. See the License for the specific language governing
// permissions and limitations under the License.

package wal

import (
	"path"
	"runtime"
	"sync"

	"go.etcd.io/etcd/raft/v3"
	pb "go.etcd.io/etcd/raft/v3/raftpb"

	"github.com/cubefs/cubefs/blobstore/util/log"
)

type Snapshot struct {
	Index uint64
	Term  uint64
}

type Wal interface {
	InitialState() pb.HardState
	Entries(lo, hi uint64, maxSize uint64) (entries []pb.Entry, err error)
	Term(index uint64) (term uint64, err error)
	FirstIndex() uint64
	LastIndex() uint64
	Save(hs pb.HardState, entries []pb.Entry) error
	SaveWithSync(hs pb.HardState, entries []pb.Entry, mustSync bool) error
	Truncate(index uint64) error
	ApplySnapshot(st Snapshot) error
	Close()
}

// Storage the storage
type fileWal struct {
	// Log Entry
	sync        bool
	dir         string
	logfiles    []logName // all logs name
	last        *logFile
	nextFileSeq uint64
	cache       *logFileCache
	hs          pb.HardState
	st          Snapshot
	mt          *meta
	once        sync.Once
	closeCh     chan struct{}

	trashLogReserveNum int
}

// OpenWal
func OpenWal(dir string, sync bool, trashLogReserveNum int) (Wal, error) {
	dir = path.Clean(dir)
	if err := InitPath(dir, true); err != nil {
		return nil, err
	}
	mt, st, hs, err := NewMeta(dir)
	if err != nil {
		return nil, err
	}
	w := &fileWal{
		sync:        sync,
		dir:         dir,
		nextFileSeq: 1,
		cache: newLogFileCache(logfileCacheNum,
			func(name logName) (*logFile, error) {
				lf, err := openLogFile(dir, name, false)
				if err != nil {
					return nil, err
				}
				runtime.SetFinalizer(lf, func(lf *logFile) {
					lf.Close()
				})
				return lf, nil
			}),
		hs: hs,
		st: st,
		mt: mt,

		closeCh:            make(chan struct{}),
		trashLogReserveNum: trashLogReserveNum,
	}

	err = w.reload(st.Index + 1)
	if err != nil {
		w.mt.Close()
		return nil, err
	}
	if w.st.Index > 0 && w.lastIndex() != 0 && w.lastIndex() < w.st.Index {
		log.Warnf("clean stale pre-snapshot log files, snapIndex: %d, recovered lastIndex: %d", w.st.Index, w.lastIndex())
		if err = w.truncateAll(w.st.Index + 1); err != nil {
			w.Close()
			return nil, err
		}
	}
	// fix abnormal hardState commit and persist repaired metadata before serving
	if w.hs.Commit > w.LastIndex() {
		log.Warnf("fix abnormal hardState commit, firstIndex: %d, lastIndex: %d, hardState: %v", w.FirstIndex(), w.LastIndex(), w.hs)
		hs = w.hs
		hs.Commit = w.LastIndex()
		if err = w.saveHardState(hs, true); err != nil {
			w.Close()
			return nil, err
		}
	} else if !raft.IsEmptyHardState(w.hs) && w.hs.Commit < w.st.Index {
		log.Warnf("fix stale hardState commit below snapshot index, snapIndex: %d, hardState: %v", w.st.Index, w.hs)
		hs = w.hs
		hs.Commit = w.st.Index
		if err = w.saveHardState(hs, true); err != nil {
			w.Close()
			return nil, err
		}
	}

	go w.run()

	return w, nil
}

func (w *fileWal) InitialState() pb.HardState {
	return w.hs
}

func (w *fileWal) Entries(lo, hi uint64, maxSize uint64) (entries []pb.Entry, err error) {
	if lo >= hi {
		return nil, raft.ErrUnavailable
	} else if lo <= w.st.Index {
		return nil, raft.ErrCompacted
	}
	return w.entries(lo, hi, maxSize)
}

func (w *fileWal) Term(index uint64) (term uint64, err error) {
	if index < w.st.Index {
		return 0, raft.ErrCompacted
	} else if index == w.st.Index {
		return w.st.Term, nil
	}
	return w.term(index)
}

func (w *fileWal) FirstIndex() uint64 {
	return w.st.Index + 1
}

func (w *fileWal) LastIndex() uint64 {
	index := w.lastIndex()
	if index < w.st.Index {
		index = w.st.Index
	}
	return index
}

func (w *fileWal) Save(hs pb.HardState, entries []pb.Entry) error {
	return w.SaveWithSync(hs, entries, false)
}

func (w *fileWal) SaveWithSync(hs pb.HardState, entries []pb.Entry, mustSync bool) error {
	shouldSync := w.sync || mustSync

	// Persist and sync log entries before updating HardState so Commit/Term/Vote never outrun durable logs.
	if len(entries) > 0 {
		if err := w.saveEntries(entries); err != nil {
			return err
		}
		if shouldSync {
			if err := w.Sync(); err != nil {
				return err
			}
		}
	}

	if !raft.IsEmptyHardState(hs) {
		if err := w.saveHardState(hs, shouldSync); err != nil {
			return err
		}
	}
	return nil
}

func (w *fileWal) saveHardState(hs pb.HardState, sync bool) error {
	w.mt.SaveHardState(hs)
	if sync {
		if err := w.mt.Sync(); err != nil {
			return err
		}
	}
	w.hs = hs
	return nil
}

func (w *fileWal) Truncate(index uint64) error {
	if index <= w.st.Index {
		return raft.ErrCompacted
	}

	term, err := w.term(index)
	if err != nil {
		return err
	}

	// set st
	w.st = Snapshot{
		Index: index,
		Term:  term,
	}

	w.mt.SaveSnapshot(w.st)
	if err = w.mt.Sync(); err != nil {
		return err
	}

	if err = w.truncateFront(index); err != nil {
		return err
	}

	return nil
}

func (w *fileWal) ApplySnapshot(st Snapshot) error {
	hs := w.hs
	hs.Commit = st.Index
	if st.Term > hs.Term {
		hs.Term = st.Term
		hs.Vote = 0
	}
	w.mt.SaveAll(st, hs)
	if err := w.mt.Sync(); err != nil {
		return err
	}
	w.st = st
	w.hs = hs

	if err := w.truncateAll(w.st.Index + 1); err != nil {
		return err
	}
	return nil
}

func (w *fileWal) Close() {
	w.once.Do(func() {
		w.cache.Close()
		w.last.Close()
		w.mt.Close()
		close(w.closeCh)
	})
}
