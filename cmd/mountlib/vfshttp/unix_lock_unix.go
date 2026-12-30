//go:build unix

package vfshttp

import (
	"fmt"
	"os"
	"sync"

	"golang.org/x/sys/unix"
)

// inProcessUnixLock serializes concurrent Start calls in the same process even
// across platforms where flock semantics differ per-open-file-description.
var inProcessUnixLock sync.Mutex

// lockUnixSocketDir acquires an exclusive lock on parentDir (both in-process
// and cross-process via flock) and returns an unlock function.
func lockUnixSocketDir(parentDir string) (func(), error) {
	inProcessUnixLock.Lock()
	dirFile, err := os.Open(parentDir)
	if err != nil {
		inProcessUnixLock.Unlock()
		return nil, fmt.Errorf("vfs http: open unix socket directory %q: %w", parentDir, err)
	}
	if err := unix.Flock(int(dirFile.Fd()), unix.LOCK_EX); err != nil {
		_ = dirFile.Close()
		inProcessUnixLock.Unlock()
		return nil, fmt.Errorf("vfs http: lock unix socket directory %q: %w", parentDir, err)
	}
	return func() {
		_ = unix.Flock(int(dirFile.Fd()), unix.LOCK_UN)
		_ = dirFile.Close()
		inProcessUnixLock.Unlock()
	}, nil
}
