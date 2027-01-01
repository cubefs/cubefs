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
	readCalls int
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
	m.readCalls++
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

func collectListV2Pages(t *testing.T, vol *Volume, prefix, delimiter string, maxKeys uint64, useHandlerLastKey bool) (keys []string, prefixes []string, pages []*ListFilesV2Result) {
	t.Helper()
	token := ""
	seenTokens := make(map[string]struct{})
	for {
		res, err := vol.ListFilesV2(&ListFilesV2Option{
			Prefix:    prefix,
			Delimiter: delimiter,
			MaxKeys:   maxKeys,
			ContToken: token,
		})
		require.NoError(t, err)
		pages = append(pages, res)
		for _, f := range res.Files {
			keys = append(keys, f.Path)
		}
		prefixes = append(prefixes, res.CommonPrefixes...)
		if !res.Truncated {
			require.Empty(t, res.NextToken)
			return keys, prefixes, pages
		}
		nextToken := res.NextToken
		if useHandlerLastKey && len(res.Files) > 0 {
			nextToken = res.Files[len(res.Files)-1].Path
		}
		require.NotEmpty(t, nextToken)
		_, dup := seenTokens[nextToken]
		require.False(t, dup, "duplicate continuation token %q", nextToken)
		seenTokens[nextToken] = struct{}{}
		token = nextToken
	}
}

func TestListFilesV2NestedDirectoryPagination(t *testing.T) {
	meta := newMemListMeta()
	expected := make([]string, 0, 5)
	for i := 1; i <= 5; i++ {
		key := fmt.Sprintf("logs/a/b/f%04d", i)
		meta.addFile(key)
		expected = append(expected, key)
	}
	vol := newTestVolume(meta)

	for _, useHandlerToken := range []bool{true, false} {
		actual, _, pages := collectListV2Pages(t, vol, "logs/", "", 2, useHandlerToken)
		require.Equal(t, expected, actual)
		require.Len(t, pages, 3)
		require.True(t, pages[0].Truncated)
		require.True(t, pages[1].Truncated)
		require.False(t, pages[2].Truncated)
		require.Equal(t, uint64(2), pages[0].KeyCount)
		require.Equal(t, uint64(2), pages[1].KeyCount)
		require.Equal(t, uint64(1), pages[2].KeyCount)

		control, _, _ := collectListV2Pages(t, vol, "logs/a/b/", "", 2, useHandlerToken)
		require.Equal(t, expected, control)
	}
}

func TestListFilesV2NestedDirectoryLargeScale(t *testing.T) {
	meta := newMemListMeta()
	expected := make([]string, 0, 2001)
	for i := 1; i <= 2001; i++ {
		key := fmt.Sprintf("logs/a/b/f%04d", i)
		meta.addFile(key)
		expected = append(expected, key)
	}
	vol := newTestVolume(meta)

	actual, _, pages := collectListV2Pages(t, vol, "logs/", "", 1000, true)
	require.Equal(t, expected, actual)
	require.Len(t, pages, 3)
	require.True(t, pages[0].Truncated)
	require.True(t, pages[1].Truncated)
	require.False(t, pages[2].Truncated)

	control, _, _ := collectListV2Pages(t, vol, "logs/a/b/", "", 1000, true)
	require.Equal(t, expected, control)
}

func TestListFilesV2NestedExactPageBoundary(t *testing.T) {
	t.Run("exact end of directory", func(t *testing.T) {
		meta := newMemListMeta()
		expected := make([]string, 0, 4)
		for i := 1; i <= 4; i++ {
			key := fmt.Sprintf("logs/a/b/f%04d", i)
			meta.addFile(key)
			expected = append(expected, key)
		}
		vol := newTestVolume(meta)

		actual, _, pages := collectListV2Pages(t, vol, "logs/", "", 2, true)
		require.Equal(t, expected, actual)
		require.Len(t, pages, 2)
		require.True(t, pages[0].Truncated)
		require.False(t, pages[1].Truncated)
	})

	t.Run("exact end followed by sibling directory", func(t *testing.T) {
		meta := newMemListMeta()
		expected := []string{
			"logs/a/b/f0001",
			"logs/a/b/f0002",
			"logs/a/b/f0003",
			"logs/a/b/f0004",
			"logs/a/c/f0001",
		}
		for _, k := range expected {
			meta.addFile(k)
		}
		vol := newTestVolume(meta)

		actual, _, pages := collectListV2Pages(t, vol, "logs/", "", 2, true)
		require.Equal(t, expected, actual)
		require.Len(t, pages, 3)
		require.True(t, pages[0].Truncated)
		require.True(t, pages[1].Truncated)
		require.False(t, pages[2].Truncated)
	})
}

func TestListFilesV2NestedEmptySubdirsAndEdgeMaxKeys(t *testing.T) {
	meta := newMemListMeta()
	for i := 1; i <= 5; i++ {
		meta.addFile(fmt.Sprintf("logs/a/d%02d/", i))
	}
	expected := []string{
		"logs/a/e0001",
		"logs/a/e0002",
		"logs/a/e0003",
		"logs/a/z0001",
	}
	meta.addFile("logs/a/e0001")
	meta.addFile("logs/a/e0002")
	meta.addFile("logs/a/e0003")
	for i := 1; i <= 5; i++ {
		meta.addFile(fmt.Sprintf("logs/a/g%02d/", i))
	}
	meta.addFile("logs/a/z0001")
	vol := newTestVolume(meta)

	actual, _, pages := collectListV2Pages(t, vol, "logs/", "", 2, true)
	require.Equal(t, expected, actual)
	require.Len(t, pages, 2)
	require.True(t, pages[0].Truncated)
	require.False(t, pages[1].Truncated)

	// MaxKeys = 1 across deep nesting.
	actualOne, _, pagesOne := collectListV2Pages(t, vol, "logs/", "", 1, true)
	require.Equal(t, expected, actualOne)
	require.Len(t, pagesOne, 4)

	// MaxKeys = 0 returns empty and IsTruncated = false.
	zeroRes, err := vol.ListFilesV2(&ListFilesV2Option{Prefix: "logs/", MaxKeys: 0})
	require.NoError(t, err)
	require.Empty(t, zeroRes.Files)
	require.False(t, zeroRes.Truncated)
}

func TestListFilesV2DelimiterPrefixAndListFilesV1(t *testing.T) {
	meta := newMemListMeta()
	for i := 1; i <= 50; i++ {
		meta.addFile(fmt.Sprintf("logs/bigdir/f%04d", i))
	}
	meta.addFile("logs/a/f0001")
	meta.addFile("logs/a/f0002")
	meta.addFile("logs/b.txt")
	meta.addFile("logs/c/f0001")
	vol := newTestVolume(meta)

	// Delimiter with StartAfter inside bigdir should short-circuit after collapsing logs/bigdir/.
	meta.readCalls = 0
	res, err := vol.ListFilesV2(&ListFilesV2Option{
		Prefix:     "logs/",
		Delimiter:  "/",
		StartAfter: "logs/bigdir/f0010",
		MaxKeys:    10,
	})
	require.NoError(t, err)
	require.Equal(t, []string{"logs/bigdir/", "logs/c/"}, res.CommonPrefixes)
	require.Empty(t, res.Files)
	require.False(t, res.Truncated)
	require.Less(t, meta.readCalls, 6)

	// Delimiter pagination across multiple pages without duplicates.
	_, prefixesPaged, delPages := collectListV2Pages(t, vol, "logs/", "/", 2, false)
	require.Equal(t, []string{"logs/a/", "logs/bigdir/", "logs/c/"}, prefixesPaged)
	require.Len(t, delPages, 2)
	require.True(t, delPages[0].Truncated)
	require.False(t, delPages[1].Truncated)

	// Prefix without trailing slash.
	noSlashKeys, _, noSlashPages := collectListV2Pages(t, vol, "logs/a", "", 1, true)
	require.Equal(t, []string{"logs/a/f0001", "logs/a/f0002"}, noSlashKeys)
	require.Len(t, noSlashPages, 2)

	// ListFilesV1 pagination with OnlyObject=true.
	marker := ""
	var v1Keys []string
	for {
		v1Res, err := vol.ListFilesV1(&ListFilesV1Option{
			Prefix:     "logs/a/",
			Marker:     marker,
			MaxKeys:    1,
			OnlyObject: true,
		})
		require.NoError(t, err)
		for _, f := range v1Res.Files {
			v1Keys = append(v1Keys, f.Path)
		}
		if !v1Res.Truncated {
			break
		}
		marker = v1Res.NextMarker
	}
	require.Equal(t, []string{"logs/a/f0001", "logs/a/f0002"}, v1Keys)

	// ListFilesV1 pagination with OnlyObject=false (includes nested directories).
	metaV1 := newMemListMeta()
	for _, k := range []string{"logs/a/f0001", "logs/a/sub/f0002", "logs/a/sub/f0003"} {
		metaV1.addFile(k)
	}
	volV1 := newTestVolume(metaV1)
	marker = ""
	var v1All []string
	for {
		v1Res, err := volV1.ListFilesV1(&ListFilesV1Option{
			Prefix:     "logs/",
			Marker:     marker,
			MaxKeys:    2,
			OnlyObject: false,
		})
		require.NoError(t, err)
		for _, f := range v1Res.Files {
			v1All = append(v1All, f.Path)
		}
		if !v1Res.Truncated {
			break
		}
		marker = v1Res.NextMarker
	}
	require.Equal(t, []string{
		"logs/a/",
		"logs/a/f0001",
		"logs/a/sub/",
		"logs/a/sub/f0002",
		"logs/a/sub/f0003",
	}, v1All)
}

func TestListFilesV2PaginationMatrix(t *testing.T) {
	meta := newMemListMeta()
	allFiles := []string{
		"00-head",
		"dir1/f1",
		"dir1/f2",
		"dir1/f3",
		"dir1/f4",
		"dir1-2/f1",
		"dir1-2/f2",
		"dir1-2/f3",
		"dir2/f1",
		"dir2/f2",
		"logs/a/b/c/f01",
		"logs/a/b/c/f02",
		"logs/a/b/c/f03",
		"logs/a/b/c/f04",
		"logs/a/b/c/f05",
		"logs/a/b/c/f06",
		"logs/a/b/c/f07",
		"logs/a/b/c/f08",
		"logs/a/b/c/f09",
		"logs/a/b/tail",
		"logs/a/sibling",
		"zz-tail",
	}
	for _, k := range allFiles {
		meta.addFile(k)
	}
	for _, emptyDir := range []string{
		"logs/empty1/",
		"logs/a/empty2/",
		"logs/a/b/empty3/",
		"logs/z_empty/",
	} {
		meta.addFile(emptyDir)
	}
	vol := newTestVolume(meta)

	prefixes := []string{"", "logs/", "logs/a/", "logs/a/b/", "dir1", "dir1/", "nonexistent/", "dir1/f1/"}
	pageSizes := []uint64{1, 2, 3, 4, 5, 7, 15, 100}

	for _, prefix := range prefixes {
		var expected []string
		for _, k := range allFiles {
			if strings.HasPrefix(k, prefix) {
				expected = append(expected, k)
			}
		}
		for _, maxKeys := range pageSizes {
			for _, useHandlerToken := range []bool{true, false} {
				actual, _, pages := collectListV2Pages(t, vol, prefix, "", maxKeys, useHandlerToken)
				require.Equal(t, expected, actual, "prefix=%q maxKeys=%d handlerToken=%v", prefix, maxKeys, useHandlerToken)
				for idx, page := range pages {
					require.Equal(t, uint64(len(page.Files)), page.KeyCount)
					require.LessOrEqual(t, uint64(len(page.Files)), maxKeys)
					if idx < len(pages)-1 {
						require.True(t, page.Truncated)
						require.Len(t, page.Files, int(maxKeys))
					} else {
						require.False(t, page.Truncated)
					}
				}
			}
		}
	}
}

func TestListFilesV2StartAfter(t *testing.T) {
	meta := newMemListMeta()
	for i := 1; i <= 5; i++ {
		meta.addFile(fmt.Sprintf("logs/a/b/f%04d", i))
	}
	meta.addFile("logs/a/c/f0001")
	vol := newTestVolume(meta)

	// StartAfter matching an existing nested file.
	res, err := vol.ListFilesV2(&ListFilesV2Option{
		Prefix:     "logs/",
		StartAfter: "logs/a/b/f0002",
		MaxKeys:    2,
	})
	require.NoError(t, err)
	require.Equal(t, []string{"logs/a/b/f0003", "logs/a/b/f0004"}, []string{res.Files[0].Path, res.Files[1].Path})
	require.True(t, res.Truncated)
	require.Equal(t, "logs/a/b/f0004", res.NextToken)

	// StartAfter between keys.
	res2, err := vol.ListFilesV2(&ListFilesV2Option{
		Prefix:     "logs/",
		StartAfter: "logs/a/b/f0004a",
		MaxKeys:    2,
	})
	require.NoError(t, err)
	require.Equal(t, []string{"logs/a/b/f0005", "logs/a/c/f0001"}, []string{res2.Files[0].Path, res2.Files[1].Path})
	require.False(t, res2.Truncated)
}
