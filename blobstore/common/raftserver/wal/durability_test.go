// Copyright 2026 The CubeFS Authors.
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
	"encoding/binary"
	"math"
	"os"
	"path"
	"testing"

	"github.com/stretchr/testify/require"
	pb "go.etcd.io/etcd/raft/v3/raftpb"
)

func readDurableMetaFromDisk(t *testing.T, dir string) metaData {
	t.Helper()
	var (
		best  metaData
		found bool
	)
	for _, name := range metaFiles {
		raw, err := os.ReadFile(path.Join(dir, name))
		if err != nil || len(raw) != metaSize {
			continue
		}
		var m metaData
		if err := m.decode(raw); err == nil {
			if !found || m.ver > best.ver {
				best = m
				found = true
			}
		}
	}
	require.True(t, found)
	return best
}

func makeTestEntries(start, count, term uint64) []pb.Entry {
	entries := make([]pb.Entry, count)
	for i := uint64(0); i < count; i++ {
		entries[i] = pb.Entry{
			Term:  term,
			Index: start + i,
			Type:  pb.EntryNormal,
			Data:  []byte("wal-durability-payload"),
		}
	}
	return entries
}

func TestFileWalSaveOrderingHardStateNotPersistedOnEntryError(t *testing.T) {
	dir := t.TempDir()
	w, err := OpenWal(dir, false, 10)
	require.NoError(t, err)

	baseHS := pb.HardState{Term: 1, Vote: 1, Commit: 3}
	require.NoError(t, w.SaveWithSync(baseHS, makeTestEntries(1, 3, 1), true))

	badEntries := makeTestEntries(10, 1, 2) // discontinuous after index 3
	nextHS := pb.HardState{Term: 2, Vote: 2, Commit: 10}
	require.Error(t, w.SaveWithSync(nextHS, badEntries, true))

	require.Equal(t, baseHS, w.InitialState())
	require.Equal(t, uint64(3), w.LastIndex())
	diskMeta := readDurableMetaFromDisk(t, dir)
	require.Equal(t, baseHS.Term, diskMeta.term)
	require.Equal(t, baseHS.Vote, diskMeta.vote)
	require.Equal(t, baseHS.Commit, diskMeta.commit)
	w.Close()

	reopened, err := OpenWal(dir, false, 10)
	require.NoError(t, err)
	defer reopened.Close()
	require.Equal(t, baseHS, reopened.InitialState())
	require.Equal(t, uint64(3), reopened.LastIndex())
}

func TestFileWalSaveWithSyncPersistsWithoutClose(t *testing.T) {
	dir := t.TempDir()
	w, err := OpenWal(dir, false, 10)
	require.NoError(t, err)
	defer w.Close()

	voteHS := pb.HardState{Term: 2, Vote: 3, Commit: 0}
	require.NoError(t, w.SaveWithSync(voteHS, nil, true))

	diskMeta := readDurableMetaFromDisk(t, dir)
	require.Equal(t, voteHS.Term, diskMeta.term)
	require.Equal(t, voteHS.Vote, diskMeta.vote)
	require.Equal(t, voteHS.Commit, diskMeta.commit)

	commitHS := pb.HardState{Term: 2, Vote: 3, Commit: 5}
	require.NoError(t, w.SaveWithSync(commitHS, makeTestEntries(1, 5, 2), true))

	diskMeta = readDurableMetaFromDisk(t, dir)
	require.Equal(t, commitHS.Term, diskMeta.term)
	require.Equal(t, commitHS.Vote, diskMeta.vote)
	require.Equal(t, commitHS.Commit, diskMeta.commit)

	// Reopening the log file independently verifies entries reached backing storage before HardState.
	names, err := listLogFiles(dir)
	require.NoError(t, err)
	require.Len(t, names, 1)
	lf, err := openLogFile(dir, names[0], true)
	require.NoError(t, err)
	require.Equal(t, uint64(5), lf.LastIndex())
	lf.Close()
}

func TestFileWalOpenPersistsRepairedAbnormalHardState(t *testing.T) {
	dir := t.TempDir()
	w, err := OpenWal(dir, false, 10)
	require.NoError(t, err)
	require.NoError(t, w.SaveWithSync(pb.HardState{Term: 1, Vote: 1, Commit: 5}, makeTestEntries(1, 5, 1), true))
	w.Close()

	// Inject an inconsistent HardState whose Commit exceeds recoverable LastIndex (simulating N+7 gap).
	mt, _, _, err := NewMeta(dir)
	require.NoError(t, err)
	mt.SaveHardState(pb.HardState{Term: 2, Vote: 1, Commit: 12})
	require.NoError(t, mt.Sync())
	mt.Close()

	reopened, err := OpenWal(dir, false, 10)
	require.NoError(t, err)
	require.Equal(t, pb.HardState{Term: 2, Vote: 1, Commit: 5}, reopened.InitialState())
	require.Equal(t, uint64(5), reopened.LastIndex())

	diskMeta := readDurableMetaFromDisk(t, dir)
	require.Equal(t, uint64(2), diskMeta.term)
	require.Equal(t, uint64(1), diskMeta.vote)
	require.Equal(t, uint64(5), diskMeta.commit)
	reopened.Close()
}

func TestFileWalOpenTruncatesCorruptAndOversizedTailRecords(t *testing.T) {
	cases := []struct {
		name     string
		corrupt  func(t *testing.T, f *os.File)
		hsCommit uint64
	}{
		{
			name: "truncated-payload",
			corrupt: func(t *testing.T, f *os.File) {
				hdr := make([]byte, 8)
				binary.BigEndian.PutUint64(hdr, 128)
				_, err := f.Write(hdr)
				require.NoError(t, err)
				_, err = f.Write(make([]byte, 16))
				require.NoError(t, err)
			},
			hsCommit: 7,
		},
		{
			name: "oversized-length",
			corrupt: func(t *testing.T, f *os.File) {
				hdr := make([]byte, 8)
				binary.BigEndian.PutUint64(hdr, math.MaxUint64)
				_, err := f.Write(hdr)
				require.NoError(t, err)
				_, err = f.Write(make([]byte, 16))
				require.NoError(t, err)
			},
			hsCommit: 5,
		},
		{
			name: "bad-crc",
			corrupt: func(t *testing.T, f *os.File) {
				hdr := make([]byte, 8)
				binary.BigEndian.PutUint64(hdr, 20)
				_, err := f.Write(hdr)
				require.NoError(t, err)
				payload := make([]byte, 24)
				payload[0] = byte(EntryType)
				binary.BigEndian.PutUint32(payload[20:], 0xdeadbeef)
				_, err = f.Write(payload)
				require.NoError(t, err)
			},
			hsCommit: 6,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			w, err := OpenWal(dir, false, 10)
			require.NoError(t, err)
			require.NoError(t, w.SaveWithSync(pb.HardState{Term: 1, Vote: 1, Commit: 5}, makeTestEntries(1, 5, 1), true))
			w.Close()

			names, err := listLogFiles(dir)
			require.NoError(t, err)
			require.Len(t, names, 1)

			f, err := os.OpenFile(path.Join(dir, names[0].String()), os.O_WRONLY|os.O_APPEND, 0o644)
			require.NoError(t, err)
			tc.corrupt(t, f)
			require.NoError(t, f.Sync())
			require.NoError(t, f.Close())

			mt, _, _, err := NewMeta(dir)
			require.NoError(t, err)
			mt.SaveHardState(pb.HardState{Term: 1, Vote: 1, Commit: tc.hsCommit})
			require.NoError(t, mt.Sync())
			mt.Close()

			recovered, err := OpenWal(dir, false, 10)
			require.NoError(t, err)
			require.Equal(t, uint64(5), recovered.LastIndex())
			require.Equal(t, uint64(5), recovered.InitialState().Commit)

			require.NoError(t, recovered.SaveWithSync(pb.HardState{Term: 1, Vote: 1, Commit: 6}, makeTestEntries(6, 1, 1), true))
			recovered.Close()

			reopened, err := OpenWal(dir, false, 10)
			require.NoError(t, err)
			defer reopened.Close()
			require.Equal(t, uint64(6), reopened.LastIndex())
			ents, err := reopened.Entries(1, 7, math.MaxUint64)
			require.NoError(t, err)
			require.Len(t, ents, 6)
		})
	}
}

func TestFileWalApplySnapshotPreservesTermAndCleansStaleLogs(t *testing.T) {
	dir := t.TempDir()
	w, err := OpenWal(dir, true, 10)
	require.NoError(t, err)
	require.NoError(t, w.SaveWithSync(pb.HardState{Term: 5, Vote: 2, Commit: 5}, makeTestEntries(1, 5, 2), true))

	require.NoError(t, w.ApplySnapshot(Snapshot{Index: 10, Term: 4}))
	require.Equal(t, uint64(11), w.FirstIndex())
	require.Equal(t, uint64(10), w.LastIndex())
	require.Equal(t, pb.HardState{Term: 5, Vote: 2, Commit: 10}, w.InitialState())
	w.Close()

	reopened, err := OpenWal(dir, true, 10)
	require.NoError(t, err)
	require.Equal(t, pb.HardState{Term: 5, Vote: 2, Commit: 10}, reopened.InitialState())
	require.Equal(t, uint64(11), reopened.FirstIndex())
	require.Equal(t, uint64(10), reopened.LastIndex())
	reopened.Close()

	// Simulate crash after ApplySnapshot persisted meta(st.Index=100) before old log(1..5) was truncated.
	crashDir := t.TempDir()
	cw, err := OpenWal(crashDir, true, 10)
	require.NoError(t, err)
	require.NoError(t, cw.SaveWithSync(pb.HardState{Term: 2, Vote: 1, Commit: 5}, makeTestEntries(1, 5, 2), true))
	cw.Close()

	mt, _, _, err := NewMeta(crashDir)
	require.NoError(t, err)
	mt.SaveAll(Snapshot{Index: 100, Term: 4}, pb.HardState{Term: 4, Commit: 100})
	require.NoError(t, mt.Sync())
	mt.Close()

	recovered, err := OpenWal(crashDir, true, 10)
	require.NoError(t, err)
	defer recovered.Close()
	require.Equal(t, uint64(101), recovered.FirstIndex())
	require.Equal(t, uint64(100), recovered.LastIndex())
	require.NoError(t, recovered.SaveWithSync(pb.HardState{Term: 4, Commit: 101}, makeTestEntries(101, 1, 4), true))
	require.Equal(t, uint64(101), recovered.LastIndex())
}

func TestFileWalOpenFixesHardStateCommitBelowSnapshotIndex(t *testing.T) {
	dir := t.TempDir()
	w, err := OpenWal(dir, true, 10)
	require.NoError(t, err)
	require.NoError(t, w.SaveWithSync(pb.HardState{Term: 2, Vote: 1, Commit: 8}, makeTestEntries(1, 8, 2), true))
	require.NoError(t, w.Truncate(5))
	w.Close()

	mt, _, _, err := NewMeta(dir)
	require.NoError(t, err)
	mt.SaveHardState(pb.HardState{Term: 2, Vote: 1, Commit: 3})
	require.NoError(t, mt.Sync())
	mt.Close()

	reopened, err := OpenWal(dir, true, 10)
	require.NoError(t, err)
	defer reopened.Close()
	require.Equal(t, pb.HardState{Term: 2, Vote: 1, Commit: 5}, reopened.InitialState())

	diskMeta := readDurableMetaFromDisk(t, dir)
	require.Equal(t, uint64(5), diskMeta.commit)
}
