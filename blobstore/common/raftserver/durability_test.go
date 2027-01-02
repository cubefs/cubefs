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

package raftserver

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/raft/v3"
	pb "go.etcd.io/etcd/raft/v3/raftpb"

	"github.com/cubefs/cubefs/blobstore/common/raftserver/wal"
	_ "github.com/cubefs/cubefs/blobstore/testing/nolog"
	"github.com/cubefs/cubefs/blobstore/util/log"
)

type testStateMachine struct {
	mu      sync.Mutex
	applied []applyEntry
	applyCh chan applyEntry
	leadCh  chan uint64
}

func newTestStateMachine() *testStateMachine {
	return &testStateMachine{
		applyCh: make(chan applyEntry, 64),
		leadCh:  make(chan uint64, 16),
	}
}

func (sm *testStateMachine) Apply(datas [][]byte, index uint64) error {
	sm.mu.Lock()
	sm.applied = append(sm.applied, applyEntry{datas: datas, index: index})
	sm.mu.Unlock()
	select {
	case sm.applyCh <- applyEntry{datas: datas, index: index}:
	default:
	}
	return nil
}

func (sm *testStateMachine) ApplyMemberChange(cc ConfChange, index uint64) error {
	return nil
}

func (sm *testStateMachine) Snapshot() (Snapshot, error) {
	return &storeSnapshot{name: "snap-test", index: 0}, nil
}

func (sm *testStateMachine) ApplySnapshot(meta SnapshotMeta, st Snapshot) error {
	return nil
}

func (sm *testStateMachine) LeaderChange(leader uint64, host string) {
	if leader == 0 {
		return
	}
	select {
	case sm.leadCh <- leader:
	default:
	}
}

func allocFreePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := ln.Addr().(*net.TCPAddr).Port
	require.NoError(t, ln.Close())
	return port
}

func waitLeader(t *testing.T, sms []*testStateMachine) uint64 {
	t.Helper()
	deadline := time.After(10 * time.Second)
	var lead uint64
	for _, sm := range sms {
		for {
			select {
			case l := <-sm.leadCh:
				lead = l
				goto nextNode
			case <-deadline:
				t.Fatal("timed out waiting for leader election")
			}
		}
	nextNode:
	}
	return lead
}

func waitAppliedValue(t *testing.T, sm *testStateMachine, expected string) {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		sm.mu.Lock()
		for _, entry := range sm.applied {
			for _, data := range entry.datas {
				if string(data) == expected {
					sm.mu.Unlock()
					return
				}
			}
		}
		sm.mu.Unlock()

		select {
		case <-sm.applyCh:
		case <-deadline:
			t.Fatalf("timed out waiting for applied payload %q", expected)
		}
	}
}

func TestRaftStorageSaveWithSyncAndCloseGuard(t *testing.T) {
	dir := t.TempDir()
	sm := newTestStateMachine()
	store, err := NewRaftStorage(dir, false, false, 1, 10, sm, newSnapshotter(5, time.Second*10))
	require.NoError(t, err)

	voteHS := pb.HardState{Term: 2, Vote: 3, Commit: 0}
	require.NoError(t, store.SaveWithSync(voteHS, nil, true))

	entries := []pb.Entry{
		{Term: 2, Index: 1, Type: pb.EntryNormal, Data: []byte("e1")},
		{Term: 2, Index: 2, Type: pb.EntryNormal, Data: []byte("e2")},
		{Term: 2, Index: 3, Type: pb.EntryNormal, Data: []byte("e3")},
	}
	commitHS := pb.HardState{Term: 2, Vote: 3, Commit: 3}
	require.NoError(t, store.SaveWithSync(commitHS, entries, true))
	store.Close()

	// Closed storage refuses further mutations cleanly rather than touching closed handles.
	require.ErrorIs(t, store.SaveWithSync(commitHS, nil, true), ErrStopped)
	require.ErrorIs(t, store.Truncate(1), ErrStopped)
	require.ErrorIs(t, store.ApplySnapshot(wal.Snapshot{Index: 1, Term: 2}), ErrStopped)

	reopened, err := NewRaftStorage(dir, false, false, 1, 10, sm, newSnapshotter(5, time.Second*10))
	require.NoError(t, err)
	defer reopened.Close()

	hs, _, err := reopened.InitialState()
	require.NoError(t, err)
	require.Equal(t, commitHS, hs)
	lastIdx, err := reopened.LastIndex()
	require.NoError(t, err)
	require.Equal(t, uint64(3), lastIdx)
}

func TestRaftServerReadyMustSyncAndRestartWithWalSyncDisabled(t *testing.T) {
	ports := [3]int{allocFreePort(t), allocFreePort(t), allocFreePort(t)}
	mbs := make([]Member, 3)
	for i := 0; i < 3; i++ {
		mbs[i] = Member{
			NodeID: uint64(i + 1),
			Host:   fmt.Sprintf("127.0.0.1:%d", ports[i]),
		}
	}

	sms := make([]*testStateMachine, 3)
	cfgs := make([]*Config, 3)
	rss := make([]RaftServer, 3)
	for i := 0; i < 3; i++ {
		sms[i] = newTestStateMachine()
		cfgs[i] = &Config{
			NodeId:         uint64(i + 1),
			ListenPort:     ports[i],
			WalDir:         t.TempDir(),
			WalSync:        false,
			UseRocksdb:     false,
			TickIntervalMs: 50,
			HeartbeatTick:  1,
			ElectionTick:   3,
			Members:        mbs,
			SM:             sms[i],
		}
		rs, err := NewRaftServer(cfgs[i])
		require.NoError(t, err)
		rss[i] = rs
	}
	defer func() {
		for _, rs := range rss {
			if rs != nil {
				rs.Stop()
			}
		}
	}()

	waitLeader(t, sms)

	for _, payload := range []string{"entry-1", "entry-2", "entry-3"} {
		require.NoError(t, rss[0].Propose(context.TODO(), []byte(payload)))
		for i := 0; i < 3; i++ {
			waitAppliedValue(t, sms[i], payload)
		}
	}

	followerIdx := -1
	for i := 0; i < 3; i++ {
		if !rss[i].IsLeader() {
			followerIdx = i
			break
		}
	}
	require.True(t, followerIdx >= 0)

	// Truncate and verify restart clamps out-of-bounds Applied safely without etcd/raft panic.
	appliedBeforeStop := rss[followerIdx].Status().Applied
	require.True(t, appliedBeforeStop >= 3)
	require.NoError(t, rss[followerIdx].Truncate(2))
	rss[followerIdx].Stop()

	sms[followerIdx] = newTestStateMachine()
	cfgs[followerIdx].SM = sms[followerIdx]
	cfgs[followerIdx].Applied = 1 // below compacted index 2
	var err error
	rss[followerIdx], err = NewRaftServer(cfgs[followerIdx])
	require.NoError(t, err)
	waitAppliedValue(t, sms[followerIdx], "entry-3")

	require.NoError(t, rss[0].Propose(context.TODO(), []byte("entry-4-after-restart")))
	for i := 0; i < 3; i++ {
		waitAppliedValue(t, sms[i], "entry-4-after-restart")
	}
}

func TestFollowerShorterWALThanLeaderMatchCrashLoopRepro(t *testing.T) {
	mbs := []*Member{
		{NodeID: 1, Host: "127.0.0.1:0"},
		{NodeID: 2, Host: "127.0.0.1:0"},
	}

	makeNode := func(id uint64, store *raftStorage, applied uint64) *raft.RawNode {
		store.SetMembers(mbs)
		rn, err := raft.NewRawNode(&raft.Config{
			ID:              id,
			ElectionTick:    5,
			HeartbeatTick:   1,
			Storage:         store,
			Applied:         applied,
			MaxSizePerMsg:   1024 * 1024,
			MaxInflightMsgs: 256,
			Logger:          log.DefaultLogger,
		})
		require.NoError(t, err)
		return rn
	}

	leaderStore, err := NewRaftStorage(t.TempDir(), false, false, 1, 10, newTestStateMachine(), nil)
	require.NoError(t, err)
	defer leaderStore.Close()

	followerDir := t.TempDir()
	followerStore, err := NewRaftStorage(followerDir, false, false, 2, 10, newTestStateMachine(), nil)
	require.NoError(t, err)

	leader := makeNode(1, leaderStore, 0)
	follower := makeNode(2, followerStore, 0)

	// Step leader to term 2 and replicate entries to follower until Commit reaches at least 6.
	require.NoError(t, leader.Campaign())
	stepPair := func() {
		for progress := true; progress; {
			progress = false
			if leader.HasReady() {
				rd := leader.Ready()
				require.NoError(t, leaderStore.SaveWithSync(rd.HardState, rd.Entries, rd.MustSync))
				for _, m := range rd.Messages {
					if m.To == 2 {
						require.NoError(t, follower.Step(m))
						progress = true
					}
				}
				leader.Advance(rd)
			}
			if follower.HasReady() {
				rd := follower.Ready()
				require.NoError(t, followerStore.SaveWithSync(rd.HardState, rd.Entries, rd.MustSync))
				for _, m := range rd.Messages {
					if m.To == 1 {
						require.NoError(t, leader.Step(m))
						progress = true
					}
				}
				follower.Advance(rd)
			}
		}
	}

	stepPair()
	for i := 0; i < 6; i++ {
		require.NoError(t, leader.Propose([]byte(fmt.Sprintf("p-%d", i))))
		stepPair()
	}

	leaderStatus := leader.Status()
	leaderCommitted := leaderStatus.Commit
	followerMatch := leaderStatus.Progress[2].Match
	require.True(t, followerMatch >= 6)
	followerHS, _, err := followerStore.InitialState()
	require.NoError(t, err)
	followerStore.Close()

	// Simulate lost tail entries on follower (shorter WAL ending at index 4) and stale high HardState.Commit.
	shortenedLastIndex := uint64(4)
	keptEntries, err := leaderStore.Entries(1, shortenedLastIndex+1, 1024*1024)
	require.NoError(t, err)
	shortDir := t.TempDir()
	w, err := wal.OpenWal(shortDir, false, 10)
	require.NoError(t, err)
	require.NoError(t, w.SaveWithSync(pb.HardState{
		Term:   followerHS.Term,
		Vote:   followerHS.Vote,
		Commit: followerMatch, // > LastIndex (4)
	}, keptEntries, true))
	w.Close()

	// OpenWal repairs and persists Commit down to LastIndex (4), keeping local storage consistent.
	restartedStore, err := NewRaftStorage(shortDir, false, false, 2, 10, newTestStateMachine(), nil)
	require.NoError(t, err)
	defer restartedStore.Close()

	repairedHS, _, err := restartedStore.InitialState()
	require.NoError(t, err)
	require.Equal(t, shortenedLastIndex, repairedHS.Commit)

	restartedFollower := makeNode(2, restartedStore, shortenedLastIndex)

	// Leader retains Match >= 6 and sends MsgHeartbeat carrying Commit = min(Match, leaderCommitted).
	leader.Tick() // triggers heartbeat timeout (HeartbeatTick=1)
	rd := leader.Ready()
	var hb *pb.Message
	for i := range rd.Messages {
		if rd.Messages[i].Type == pb.MsgHeartbeat && rd.Messages[i].To == 2 {
			msg := rd.Messages[i]
			hb = &msg
			break
		}
	}
	leader.Advance(rd)
	require.NotNil(t, hb)
	require.Equal(t, followerMatch, hb.Commit)

	var recoveredPanic interface{}
	func() {
		defer func() {
			recoveredPanic = recover()
		}()
		_ = restartedFollower.Step(*hb)
	}()
	require.NotNil(t, recoveredPanic)
	require.Contains(t, fmt.Sprint(recoveredPanic),
		fmt.Sprintf("tocommit(%d) is out of range [lastIndex(%d)]", hb.Commit, shortenedLastIndex))
	require.True(t, leaderCommitted >= followerMatch)
}
