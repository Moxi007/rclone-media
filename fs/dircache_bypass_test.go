package fs

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestDirCacheBypassContext(t *testing.T) {
	assert.False(t, IsDirCacheBypass(nil)) //nolint:staticcheck // intentional nil context test
	assert.False(t, IsDirCacheBypass(context.Background()))

	ctx := WithDirCacheBypass(context.Background())
	assert.True(t, IsDirCacheBypass(ctx))

	child, cancel := context.WithCancel(ctx)
	defer cancel()
	assert.True(t, IsDirCacheBypass(child))

	assert.True(t, IsDirCacheBypass(WithDirCacheBypass(nil))) //nolint:staticcheck // intentional nil context test
}

func TestNormalizeDirCachePath(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"", ""},
		{"/", ""},
		{"///", ""},
		{".", ""},
		{"./", ""},
		{"/.", ""},
		{"a", "a"},
		{"/a/", "a"},
		{"a/b/", "a/b"},
		{"/a//b/./c/", "a/b/c"},
		{"./a/b", "a/b"},
	}
	for _, tc := range cases {
		assert.Equal(t, tc.want, NormalizeDirCachePath(tc.in), "input=%q", tc.in)
	}
}
