// Copyright 2019 The CubeFS Authors.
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

package objectnode

import (
	"fmt"
	"os"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/cubefs/cubefs/proto"
	"github.com/stretchr/testify/require"
)

type memListMeta struct {
	nextInode uint64
	dentries  map[uint64][]proto.Dentry
	inodes    map[uint64]*proto.InodeInfo
	xattrs    map[uint64]map[string]string
}

func newMemListMeta() *memListMeta {
	now := time.Now().UTC()
	m := &memListMeta{
		nextInode: proto.RootIno + 1,
		dentries:  make(map[uint64][]proto.Dentry),
		inodes:    make(map[uint64]*proto.InodeInfo),
		xattrs:    make(map[uint64]map[string]string),
	}
	m.inodes[proto.RootIno] = &proto.InodeInfo{
		Inode:      proto.RootIno,
		Mode:       uint32(DefaultDirMode),
		ModifyTime: now,
		CreateTime: now,
	}
	return m
}

func (m *memListMeta) addFile(key string) {
	parts := strings.Split(strings.TrimSuffix(key, "/"), "/")
	isDir := strings.HasSuffix(key, "/")
	parentID := proto.RootIno
	now := time.Now().UTC()

	for i, part := range parts {
		isLast := i == len(parts)-1
		if isLast && !isDir {
			ino := m.nextInode
			m.nextInode++
			m.insertDentry(parentID, proto.Dentry{
				Name:  part,
				Inode: ino,
				Type:  uint32(DefaultFileMode),
			})
			m.inodes[ino] = &proto.InodeInfo{
				Inode:      ino,
				Mode:       uint32(DefaultFileMode),
				Size:       1,
				ModifyTime: now,
				CreateTime: now,
			}
			etag := ETagValue{Value: EmptyContentMD5String, PartNum: 0, TS: now}.Encode()
			m.xattrs[ino] = map[string]string{XAttrKeyOSSETag: etag}
			return
		}

		childID, mode, err := m.Lookup_ll(parentID, part)
		if err == syscall.ENOENT {
			childID = m.nextInode
			m.nextInode++
			m.insertDentry(parentID, proto.Dentry{
				Name:  part,
				Inode: childID,
				Type:  uint32(DefaultDirMode),
			})
			m.inodes[childID] = &proto.InodeInfo{
				Inode:      childID,
				Mode:       uint32(DefaultDirMode),
				ModifyTime: now,
				CreateTime: now,
			}
		} else if !os.FileMode(mode).IsDir() {
			panic(fmt.Sprintf("path conflict at %q for %q", part, key))
		}
		parentID = childID
	}
}

func (m *memListMeta) insertDentry(parentID uint64, dentry proto.Dentry) {
	children := m.dentries[parentID]
	for _, existing := range children {
		if existing.Name == dentry.Name {
			return
		}
	}
	children = append(children, dentry)
	sort.Slice(children, func(i, j int) bool {
		return children[i].Name < children[j].Name
	})
	m.dentries[parentID] = children
}

func (m *memListMeta) Lookup_ll(parentID uint64, name string) (uint64, uint32, error) {
	if _, ok := m.inodes[parentID]; !ok {
		return 0, 0, syscall.ENOENT
	}
	for _, d := range m.dentries[parentID] {
		if d.Name == name {
			return d.Inode, d.Type, nil
		}
	}
	return 0, 0, syscall.ENOENT
}

// ReadDirLimit_ll mirrors metanode's readDirLimit: entries sorted by Name, inclusive of from.
func (m *memListMeta) ReadDirLimit_ll(parentID uint64, from string, limit uint64) ([]proto.Dentry, error) {
	if _, ok := m.inodes[parentID]; !ok {
		return nil, syscall.ENOENT
	}
	children := m.dentries[parentID]
	idx := sort.Search(len(children), func(i int) bool {
		return children[i].Name >= from
	})
	if idx >= len(children) {
		return nil, nil
	}
	end := len(children)
	if limit > 0 && uint64(end-idx) > limit {
		end = idx + int(limit)
	}
	res := make([]proto.Dentry, end-idx)
	copy(res, children[idx:end])
	return res, nil
}

func (m *memListMeta) BatchInodeGet(inodes []uint64) []*proto.InodeInfo {
	res := make([]*proto.InodeInfo, 0, len(inodes))
	for _, ino := range inodes {
		if info, ok := m.inodes[ino]; ok {
			cp := *info
			res = append(res, &cp)
		}
	}
	return res
}

func (m *memListMeta) BatchGetXAttr(inodes []uint64, keys []string) ([]*proto.XAttrInfo, error) {
	res := make([]*proto.XAttrInfo, 0, len(inodes))
	for _, ino := range inodes {
		attrs := make(map[string]string)
		for _, k := range keys {
			if v, ok := m.xattrs[ino][k]; ok {
				attrs[k] = v
			}
		}
		res = append(res, &proto.XAttrInfo{Inode: ino, XAttrs: attrs})
	}
	return res, nil
}

func (m *memListMeta) XAttrSet_ll(inode uint64, name, value []byte) error {
	if m.xattrs[inode] == nil {
		m.xattrs[inode] = make(map[string]string)
	}
	m.xattrs[inode][string(name)] = string(value)
	return nil
}

func newTestVolume(meta *memListMeta) *Volume {
	return &Volume{
		name:     "test-bucket",
		listMeta: meta,
	}
}

// collectListV2HandlerPages mirrors getBucketV2Handler's last-key NextToken logic.
func collectListV2HandlerPages(t *testing.T, vol *Volume, prefix string, maxKeys uint64) (keys []string, pages []*ListFilesV2Result) {
	t.Helper()
	token := ""
	seenTokens := make(map[string]struct{})
	for {
		res, err := vol.ListFilesV2(&ListFilesV2Option{
			Prefix:    prefix,
			MaxKeys:   maxKeys,
			ContToken: token,
		})
		require.NoError(t, err)
		pages = append(pages, res)
		for _, f := range res.Files {
			keys = append(keys, f.Path)
		}
		if !res.Truncated {
			return keys, pages
		}
		nextToken := res.NextToken
		if len(res.Files) > 0 {
			nextToken = res.Files[len(res.Files)-1].Path
		}
		require.NotEmpty(t, nextToken)
		_, dup := seenTokens[nextToken]
		require.False(t, dup, "duplicate continuation token %q", nextToken)
		seenTokens[nextToken] = struct{}{}
		token = nextToken
	}
}

func TestListFilesV2SiblingFileAfterDirectory(t *testing.T) {
	// Exact fixture from issue #4154.
	meta := newMemListMeta()
	keys := []string{
		"p/backup/f0001",
		"p/backup/f0002",
		"p/backup.json",
		"p/z",
	}
	for _, k := range keys {
		meta.addFile(k)
	}
	vol := newTestVolume(meta)

	control, ctrlPages := collectListV2HandlerPages(t, vol, "p/", 1000)
	require.Equal(t, keys, control)
	require.Len(t, ctrlPages, 1)

	exact, _ := collectListV2HandlerPages(t, vol, "p/backup.json", 2)
	require.Equal(t, []string{"p/backup.json"}, exact)

	actual, pages := collectListV2HandlerPages(t, vol, "p/", 2)
	require.Equal(t, keys, actual)
	require.Len(t, pages, 2)
	require.True(t, pages[0].Truncated)
	require.False(t, pages[1].Truncated)

	// Sibling files with ASCII characters before '/' (e.g. '-', '.') and after '/' (e.g. '0').
	meta2 := newMemListMeta()
	expected2 := []string{
		"backup/a",
		"backup/b",
		"backup/c",
		"backup-0",
		"backup.json",
		"backup0",
	}
	for _, k := range expected2 {
		meta2.addFile(k)
	}
	vol2 := newTestVolume(meta2)
	actual2, pages2 := collectListV2HandlerPages(t, vol2, "", 2)
	require.Equal(t, expected2, actual2)
	require.Len(t, pages2, 3)

	// Regular file with same basename as marker sub-path is skipped; sibling files after it are kept.
	meta3 := newMemListMeta()
	for _, k := range []string{"backup", "backup-0", "backup.json"} {
		meta3.addFile(k)
	}
	vol3 := newTestVolume(meta3)
	res, err := vol3.ListFilesV2(&ListFilesV2Option{
		StartAfter: "backup/f0002",
		MaxKeys:    10,
	})
	require.NoError(t, err)
	require.Len(t, res.Files, 2)
	require.Equal(t, []string{"backup-0", "backup.json"}, []string{res.Files[0].Path, res.Files[1].Path})
}

func TestListFilesV1SiblingFileAfterDirectory(t *testing.T) {
	meta := newMemListMeta()
	keys := []string{
		"p/backup/f0001",
		"p/backup/f0002",
		"p/backup.json",
		"p/z",
	}
	for _, k := range keys {
		meta.addFile(k)
	}
	vol := newTestVolume(meta)

	marker := ""
	var actual []string
	for {
		res, err := vol.ListFilesV1(&ListFilesV1Option{
			Prefix:     "p/",
			Marker:     marker,
			MaxKeys:    2,
			OnlyObject: true,
		})
		require.NoError(t, err)
		for _, f := range res.Files {
			actual = append(actual, f.Path)
		}
		if !res.Truncated {
			break
		}
		marker = res.Files[len(res.Files)-1].Path
	}
	require.Equal(t, keys, actual)
}
