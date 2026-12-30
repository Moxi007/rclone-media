package combine

import (
	"fmt"
	"testing"

	"github.com/rclone/rclone/fs"
	"github.com/stretchr/testify/assert"
)

func TestAdjustmentDo(t *testing.T) {
	for _, test := range []struct {
		root       string
		mountpoint string
		in         string
		want       string
		wantErr    error
	}{
		{
			root:       "",
			mountpoint: "mountpoint",
			in:         "path/to/file.txt",
			want:       "mountpoint/path/to/file.txt",
		},
		{
			root:       "mountpoint",
			mountpoint: "mountpoint",
			in:         "path/to/file.txt",
			want:       "path/to/file.txt",
		},
		{
			root:       "mountpoint/path",
			mountpoint: "mountpoint",
			in:         "path/to/file.txt",
			want:       "to/file.txt",
		},
		{
			root:       "mountpoint/path",
			mountpoint: "mountpoint",
			in:         "wrongpath/to/file.txt",
			want:       "",
			wantErr:    errNotUnderRoot,
		},
	} {
		what := fmt.Sprintf("%+v", test)
		a := newAdjustment(test.root, test.mountpoint)
		got, gotErr := a.do(test.in)
		assert.Equal(t, test.wantErr, gotErr)
		assert.Equal(t, test.want, got, what)
	}

}

func TestAdjustmentUndo(t *testing.T) {
	for _, test := range []struct {
		root       string
		mountpoint string
		in         string
		want       string
		wantErr    error
	}{
		{
			root:       "",
			mountpoint: "mountpoint",
			in:         "mountpoint/path/to/file.txt",
			want:       "path/to/file.txt",
		},
		{
			root:       "mountpoint",
			mountpoint: "mountpoint",
			in:         "path/to/file.txt",
			want:       "path/to/file.txt",
		},
		{
			root:       "mountpoint/path",
			mountpoint: "mountpoint",
			in:         "to/file.txt",
			want:       "path/to/file.txt",
		},
		{
			root:       "wrongmountpoint/path",
			mountpoint: "mountpoint",
			in:         "to/file.txt",
			want:       "",
			wantErr:    errNotUnderRoot,
		},
	} {
		what := fmt.Sprintf("%+v", test)
		a := newAdjustment(test.root, test.mountpoint)
		got, gotErr := a.undo(test.in)
		assert.Equal(t, test.wantErr, gotErr)
		assert.Equal(t, test.want, got, what)
	}

}

type combineFlushCall struct {
	dir       string
	entryType fs.EntryType
}

type combineFlushMockFs struct {
	fs.Fs
	features  *fs.Features
	fullFlush int
	pathFlush []combineFlushCall
}

func newCombineFlushMockFs() *combineFlushMockFs {
	m := &combineFlushMockFs{}
	m.features = &fs.Features{
		DirCacheFlush: func() {
			m.fullFlush++
		},
	}
	return m
}

func (m *combineFlushMockFs) Features() *fs.Features {
	return m.features
}

func (m *combineFlushMockFs) FlushDirCachePath(dir string, entryType fs.EntryType) {
	m.pathFlush = append(m.pathFlush, combineFlushCall{dir: dir, entryType: entryType})
}

func (m *combineFlushMockFs) reset() {
	m.fullFlush = 0
	m.pathFlush = nil
}

func TestCombineFlushDirCachePath(t *testing.T) {
	makeCombine := func(root string, specs map[string]*combineFlushMockFs) *Fs {
		upstreams := make(map[string]*upstream, len(specs))
		for dir, mock := range specs {
			upstreams[dir] = &upstream{
				f:              mock,
				dir:            dir,
				pathAdjustment: newAdjustment(root, dir),
			}
		}
		return &Fs{
			root:      root,
			upstreams: upstreams,
		}
	}

	u1 := newCombineFlushMockFs()
	u2 := newCombineFlushMockFs()
	cf := makeCombine("", map[string]*combineFlushMockFs{
		"cat": u1,
		"dog": u2,
	})

	// Root file forget on combine root is a no-op (no objects at combine root).
	cf.FlushDirCachePath("", fs.EntryObject)
	assert.Zero(t, u1.fullFlush)
	assert.Empty(t, u1.pathFlush)
	assert.Zero(t, u2.fullFlush)
	assert.Empty(t, u2.pathFlush)

	// Root dir forget flushes all upstreams.
	cf.FlushDirCachePath("", fs.EntryDirectory)
	assert.Equal(t, 1, u1.fullFlush)
	assert.Equal(t, 1, u2.fullFlush)
	u1.reset()
	u2.reset()

	// File directly under upstream mountpoint ("cat/top.mkv" -> parent "cat").
	cf.FlushDirCachePath("cat", fs.EntryObject)
	assert.Equal(t, []combineFlushCall{{dir: "", entryType: fs.EntryObject}}, u1.pathFlush)
	assert.Empty(t, u2.pathFlush)
	u1.reset()

	// Nested directory under one upstream forwards only to that upstream.
	cf.FlushDirCachePath("/cat/Media-A/Movies/", fs.EntryDirectory)
	assert.Equal(t, []combineFlushCall{{dir: "Media-A/Movies", entryType: fs.EntryDirectory}}, u1.pathFlush)
	assert.Empty(t, u2.pathFlush)
	u1.reset()

	// Sub-root combine ("merged:cat/Media-A"): root file forget normalizes "" to "Media-A".
	subCf := makeCombine("cat/Media-A", map[string]*combineFlushMockFs{
		"cat": u1,
		"dog": u2,
	})
	subCf.FlushDirCachePath("", fs.EntryObject)
	assert.Equal(t, []combineFlushCall{{dir: "Media-A", entryType: fs.EntryObject}}, u1.pathFlush)
	assert.Empty(t, u2.pathFlush)
	u1.reset()

	// Virtual intermediate parent dir above nested mountpoints flushes matching upstreams.
	nestedCf := makeCombine("", map[string]*combineFlushMockFs{
		"media/a": u1,
		"media/b": u2,
	})
	nestedCf.FlushDirCachePath("media", fs.EntryDirectory)
	assert.Equal(t, 1, u1.fullFlush)
	assert.Equal(t, 1, u2.fullFlush)
}
