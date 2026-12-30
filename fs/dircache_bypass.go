package fs

import (
	"context"
	"path"
	"strings"
)

type dirCacheBypassKey struct{}

// WithDirCacheBypass returns a derived context signaling backends with
// persistent or auxiliary directory caches to bypass cached directory entries
// and query the remote live.
func WithDirCacheBypass(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, dirCacheBypassKey{}, true)
}

// IsDirCacheBypass reports whether ctx requests bypassing auxiliary backend
// directory caches.
func IsDirCacheBypass(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	bypass, _ := ctx.Value(dirCacheBypassKey{}).(bool)
	return bypass
}

// NormalizeDirCachePath normalizes a relative directory path so root markers
// ("", ".", "/") all map to the empty string.
func NormalizeDirCachePath(p string) string {
	p = strings.TrimSpace(p)
	p = strings.Trim(p, "/")
	if p == "" || p == "." {
		return ""
	}
	cleaned := path.Clean(p)
	if cleaned == "." || cleaned == "/" {
		return ""
	}
	return strings.Trim(cleaned, "/")
}

// DirCachePathFlusher is an optional interface implemented by backends (and
// wrapper backends such as combine) to invalidate a specific path in auxiliary
// or persistent directory caches without flushing the entire filesystem.
//
// When entryType is EntryObject, dir is the object's parent directory and only
// that directory listing needs invalidation. When entryType is EntryDirectory,
// dir and its cached subtree should be invalidated.
type DirCachePathFlusher interface {
	FlushDirCachePath(dir string, entryType EntryType)
}
