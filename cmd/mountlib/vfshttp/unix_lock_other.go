//go:build !unix

package vfshttp

import "sync"

var inProcessUnixLock sync.Mutex

func lockUnixSocketDir(_ string) (func(), error) {
	inProcessUnixLock.Lock()
	return inProcessUnixLock.Unlock, nil
}
