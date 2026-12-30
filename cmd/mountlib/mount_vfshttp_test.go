package mountlib_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	_ "github.com/rclone/rclone/backend/local"
	"github.com/rclone/rclone/cmd/mountlib"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/vfs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var initMountlibConfigOnce sync.Once

func initMountlibTestConfig() {
	initMountlibConfigOnce.Do(func() {
		fstest.Initialise()
	})
}

func newTestLocalFs(t *testing.T) (fs.Fs, string) {
	t.Helper()
	initMountlibTestConfig()
	dir := t.TempDir()
	f, err := fs.NewFs(context.Background(), dir)
	require.NoError(t, err)
	return f, dir
}

func testVFSHTTPMountOptions(addr string) mountlib.Options {
	opt := mountlib.Opt
	opt.VFSHTTPAddr = addr
	opt.VFSHTTPBaseURL = ""
	opt.VFSHTTPToken = ""
	opt.VFSHTTPUser = ""
	opt.VFSHTTPPass = ""
	opt.VFSHTTPAllowInsecureRemote = false
	opt.VFSHTTPUnixSocketMode = "0660"
	opt.VFSHTTPReadHeaderTimeout = fs.Duration(10 * time.Second)
	opt.VFSHTTPIdleTimeout = fs.Duration(60 * time.Second)
	opt.VFSHTTPShutdownTimeout = fs.Duration(5 * time.Second)
	return opt
}

func testVFSHTTPVFSOptions() vfscommon.Options {
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeOff
	return opt
}

func TestMountVFSHTTP(t *testing.T) {
	f, dir := newTestLocalFs(t)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "hello.txt"), []byte("hello from shared vfs"), 0666))

	mountOpt := testVFSHTTPMountOptions("127.0.0.1:0")
	vfsOpt := testVFSHTTPVFSOptions()

	var mu sync.Mutex
	unmountCalls := 0
	errChan := make(chan error)
	mountFn := func(VFS *vfs.VFS, mountpoint string, opt *mountlib.Options) (<-chan error, func() error, string, error) {
		return errChan, func() error {
			mu.Lock()
			unmountCalls++
			mu.Unlock()
			return nil
		}, mountpoint, nil
	}

	initialActive := vfs.ActiveCount()
	mnt := mountlib.NewMountPoint(mountFn, t.TempDir(), f, &mountOpt, &vfsOpt)
	_, err := mnt.Mount()
	require.NoError(t, err)
	unmounted := false
	t.Cleanup(func() {
		if !unmounted {
			_ = mnt.Unmount()
		}
	})

	require.NotNil(t, mnt.VFSHTTP)
	assert.Equal(t, initialActive+1, vfs.ActiveCount())

	resp, err := http.Get(mnt.VFSHTTP.URL() + "/hello.txt")
	require.NoError(t, err)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "hello from shared vfs", string(body))

	require.NoError(t, mnt.Unmount())
	unmounted = true
	mu.Lock()
	assert.Equal(t, 1, unmountCalls)
	mu.Unlock()
	assert.Equal(t, initialActive, vfs.ActiveCount())
}

func TestMountVFSHTTPStartFailureUnmounts(t *testing.T) {
	t.Run("listen failure", func(t *testing.T) {
		f, _ := newTestLocalFs(t)
		// Non-loopback without authentication is rejected by vfshttp.Start.
		mountOpt := testVFSHTTPMountOptions("0.0.0.0:0")
		vfsOpt := testVFSHTTPVFSOptions()

		unmountCalls := 0
		errChan := make(chan error)
		mountFn := func(VFS *vfs.VFS, mountpoint string, opt *mountlib.Options) (<-chan error, func() error, string, error) {
			return errChan, func() error {
				unmountCalls++
				return nil
			}, mountpoint, nil
		}

		initialActive := vfs.ActiveCount()
		mnt := mountlib.NewMountPoint(mountFn, t.TempDir(), f, &mountOpt, &vfsOpt)
		_, err := mnt.Mount()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "VFS HTTP server")
		assert.Equal(t, 1, unmountCalls, "UnmountFn must be called when VFS HTTP start fails")
		assert.Equal(t, initialActive, vfs.ActiveCount(), "VFS must be released when VFS HTTP start fails")
		assert.Nil(t, mnt.VFSHTTP)
	})

	t.Run("invalid socket mode", func(t *testing.T) {
		for _, badMode := range []string{"not-octal", "0000", "1777"} {
			f, _ := newTestLocalFs(t)
			mountOpt := testVFSHTTPMountOptions("127.0.0.1:0")
			mountOpt.VFSHTTPUnixSocketMode = badMode
			vfsOpt := testVFSHTTPVFSOptions()

			unmountCalls := 0
			errChan := make(chan error)
			mountFn := func(VFS *vfs.VFS, mountpoint string, opt *mountlib.Options) (<-chan error, func() error, string, error) {
				return errChan, func() error {
					unmountCalls++
					return nil
				}, mountpoint, nil
			}

			initialActive := vfs.ActiveCount()
			mnt := mountlib.NewMountPoint(mountFn, t.TempDir(), f, &mountOpt, &vfsOpt)
			_, err := mnt.Mount()
			require.Error(t, err, badMode)
			assert.Contains(t, err.Error(), "vfs_http_unix_socket_mode", badMode)
			assert.Equal(t, 1, unmountCalls, badMode)
			assert.Equal(t, initialActive, vfs.ActiveCount(), badMode)
		}
	})
}

func TestMountVFSHTTPUnmountOrdering(t *testing.T) {
	f, dir := newTestLocalFs(t)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "hello.txt"), []byte("ordering"), 0666))

	mountOpt := testVFSHTTPMountOptions("127.0.0.1:0")
	vfsOpt := testVFSHTTPVFSOptions()

	initialActive := vfs.ActiveCount()
	var mu sync.Mutex
	var events []string
	record := func(event string) {
		mu.Lock()
		events = append(events, event)
		mu.Unlock()
	}

	var serverURL string
	var vfsActiveDuringUnmount int
	errChan := make(chan error)
	unmountFn := func() error {
		record("unmountFn")
		// The HTTP server must already be stopped when UnmountFn runs.
		client := &http.Client{Timeout: 500 * time.Millisecond}
		resp, err := client.Get(serverURL + "/hello.txt")
		if resp != nil {
			_ = resp.Body.Close()
		}
		assert.Error(t, err, "HTTP server should be stopped before UnmountFn runs")
		vfsActiveDuringUnmount = vfs.ActiveCount()
		return nil
	}
	mountFn := func(VFS *vfs.VFS, mountpoint string, opt *mountlib.Options) (<-chan error, func() error, string, error) {
		return errChan, unmountFn, mountpoint, nil
	}

	mnt := mountlib.NewMountPoint(mountFn, t.TempDir(), f, &mountOpt, &vfsOpt)
	_, err := mnt.Mount()
	require.NoError(t, err)
	require.NotNil(t, mnt.VFSHTTP)
	serverURL = mnt.VFSHTTP.URL()
	assert.Equal(t, initialActive+1, vfs.ActiveCount())

	resp, err := http.Get(serverURL + "/hello.txt")
	require.NoError(t, err)
	_, _ = io.Copy(io.Discard, resp.Body)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusOK, resp.StatusCode)

	require.NoError(t, mnt.Unmount())
	mu.Lock()
	assert.Equal(t, []string{"unmountFn"}, events)
	mu.Unlock()
	assert.Equal(t, initialActive+1, vfsActiveDuringUnmount, "VFS must still be active while UnmountFn runs")
	assert.Equal(t, initialActive, vfs.ActiveCount(), "VFS must be released after UnmountFn")

	// The HTTP server is no longer reachable after unmount.
	client := &http.Client{Timeout: 500 * time.Millisecond}
	resp, err = client.Get(serverURL + "/hello.txt")
	if resp != nil {
		_ = resp.Body.Close()
	}
	assert.Error(t, err)
}

func TestMountVFSHTTPWaitStopsServer(t *testing.T) {
	f, dir := newTestLocalFs(t)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "hello.txt"), []byte("wait"), 0666))

	mountOpt := testVFSHTTPMountOptions("127.0.0.1:0")
	vfsOpt := testVFSHTTPVFSOptions()

	initialActive := vfs.ActiveCount()
	errChan := make(chan error, 1)
	errChan <- nil
	mountFn := func(VFS *vfs.VFS, mountpoint string, opt *mountlib.Options) (<-chan error, func() error, string, error) {
		return errChan, func() error {
			return nil
		}, mountpoint, nil
	}

	mnt := mountlib.NewMountPoint(mountFn, t.TempDir(), f, &mountOpt, &vfsOpt)
	_, err := mnt.Mount()
	require.NoError(t, err)
	require.NotNil(t, mnt.VFSHTTP)
	serverURL := mnt.VFSHTTP.URL()

	require.NoError(t, mnt.Wait())
	assert.Equal(t, initialActive, vfs.ActiveCount(), "VFS must be released by Wait finalise")

	client := &http.Client{Timeout: 500 * time.Millisecond}
	resp, err := client.Get(serverURL + "/hello.txt")
	if resp != nil {
		_ = resp.Body.Close()
	}
	assert.Error(t, err, "HTTP server must be stopped when Wait returns")
}

func TestMountVFSHTTPUnmountInterruptsActiveStream(t *testing.T) {
	f, dir := newTestLocalFs(t)
	payload := make([]byte, 8<<20)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "video.mkv"), payload, 0666))

	mountOpt := testVFSHTTPMountOptions("127.0.0.1:0")
	mountOpt.VFSHTTPShutdownTimeout = fs.Duration(2 * time.Second)
	vfsOpt := testVFSHTTPVFSOptions()

	errChan := make(chan error)
	mountFn := func(VFS *vfs.VFS, mountpoint string, opt *mountlib.Options) (<-chan error, func() error, string, error) {
		return errChan, func() error { return nil }, mountpoint, nil
	}

	initialActive := vfs.ActiveCount()
	mnt := mountlib.NewMountPoint(mountFn, t.TempDir(), f, &mountOpt, &vfsOpt)
	_, err := mnt.Mount()
	require.NoError(t, err)
	require.NotNil(t, mnt.VFSHTTP)

	// Open a streaming GET and read one byte so the stream stays active while
	// Unmount triggers VFSHTTP.Shutdown.
	resp, err := http.Get(mnt.VFSHTTP.URL() + "/video.mkv")
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	one := make([]byte, 1)
	_, err = io.ReadFull(resp.Body, one)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		return mnt.VFSHTTP.Stats().ActiveStreams == 1
	}, 2*time.Second, 10*time.Millisecond)

	start := time.Now()
	require.NoError(t, mnt.Unmount())
	assert.Less(t, time.Since(start), 4*time.Second)
	assert.Zero(t, mnt.VFSHTTP.Stats().ActiveStreams)
	assert.Equal(t, initialActive, vfs.ActiveCount())
}

type shutdownTrackingFs struct {
	fs.Fs
	features *fs.Features
}

func newShutdownTrackingFs(inner fs.Fs, onShutdown func(context.Context)) *shutdownTrackingFs {
	wrapped := &shutdownTrackingFs{Fs: inner}
	feat := *inner.Features()
	origShutdown := feat.Shutdown
	feat.Shutdown = func(ctx context.Context) error {
		onShutdown(ctx)
		if origShutdown != nil {
			return origShutdown(ctx)
		}
		return nil
	}
	wrapped.features = &feat
	return wrapped
}

func (s *shutdownTrackingFs) Features() *fs.Features {
	return s.features
}

func TestMountBackendShutdownOrdering(t *testing.T) {
	t.Run("unmount runs backend shutdown once after VFS", func(t *testing.T) {
		baseFs, _ := newTestLocalFs(t)
		initialActive := vfs.ActiveCount()
		var mu sync.Mutex
		var events []string
		var vfsActiveAtBackendShutdown int
		var backendShutdownCalls int

		f := newShutdownTrackingFs(baseFs, func(ctx context.Context) {
			mu.Lock()
			events = append(events, "backend.Shutdown")
			backendShutdownCalls++
			vfsActiveAtBackendShutdown = vfs.ActiveCount()
			mu.Unlock()
		})

		mountOpt := testVFSHTTPMountOptions("127.0.0.1:0")
		vfsOpt := testVFSHTTPVFSOptions()
		errChan := make(chan error)
		mountFn := func(VFS *vfs.VFS, mountpoint string, opt *mountlib.Options) (<-chan error, func() error, string, error) {
			return errChan, func() error {
				mu.Lock()
				events = append(events, "unmountFn")
				mu.Unlock()
				return nil
			}, mountpoint, nil
		}

		mnt := mountlib.NewMountPoint(mountFn, t.TempDir(), f, &mountOpt, &vfsOpt)
		_, err := mnt.Mount()
		require.NoError(t, err)

		require.NoError(t, mnt.Unmount())
		// Second Unmount must be idempotent: neither UnmountFn nor backend Shutdown runs again.
		require.NoError(t, mnt.Unmount())

		mu.Lock()
		assert.Equal(t, []string{"unmountFn", "backend.Shutdown"}, events)
		assert.Equal(t, 1, backendShutdownCalls)
		assert.Equal(t, initialActive, vfsActiveAtBackendShutdown, "VFS must be shut down before backend.Shutdown")
		mu.Unlock()
	})

	t.Run("repeated unmount returns cached unmount error without re-running UnmountFn", func(t *testing.T) {
		baseFs, _ := newTestLocalFs(t)
		var unmountCalls int
		wantErr := errors.New("unmount failed")
		mountOpt := testVFSHTTPMountOptions("")
		vfsOpt := testVFSHTTPVFSOptions()
		errChan := make(chan error)
		mountFn := func(VFS *vfs.VFS, mountpoint string, opt *mountlib.Options) (<-chan error, func() error, string, error) {
			return errChan, func() error {
				unmountCalls++
				return wantErr
			}, mountpoint, nil
		}

		mnt := mountlib.NewMountPoint(mountFn, t.TempDir(), baseFs, &mountOpt, &vfsOpt)
		_, err := mnt.Mount()
		require.NoError(t, err)
		assert.ErrorIs(t, mnt.Unmount(), wantErr)
		assert.ErrorIs(t, mnt.Unmount(), wantErr)
		assert.Equal(t, 1, unmountCalls)
	})

	t.Run("mount failure runs backend shutdown once after VFS", func(t *testing.T) {
		baseFs, _ := newTestLocalFs(t)
		initialActive := vfs.ActiveCount()
		var mu sync.Mutex
		var backendShutdownCalls int
		var vfsActiveAtBackendShutdown int

		f := newShutdownTrackingFs(baseFs, func(ctx context.Context) {
			mu.Lock()
			backendShutdownCalls++
			vfsActiveAtBackendShutdown = vfs.ActiveCount()
			mu.Unlock()
		})

		mountOpt := testVFSHTTPMountOptions("")
		vfsOpt := testVFSHTTPVFSOptions()
		mountFn := func(VFS *vfs.VFS, mountpoint string, opt *mountlib.Options) (<-chan error, func() error, string, error) {
			return nil, nil, "", errors.New("boom")
		}

		mnt := mountlib.NewMountPoint(mountFn, t.TempDir(), f, &mountOpt, &vfsOpt)
		_, err := mnt.Mount()
		require.Error(t, err)

		mu.Lock()
		assert.Equal(t, 1, backendShutdownCalls)
		assert.Equal(t, initialActive, vfsActiveAtBackendShutdown)
		mu.Unlock()
	})

	t.Run("vfshttp failure runs backend shutdown once", func(t *testing.T) {
		baseFs, _ := newTestLocalFs(t)
		initialActive := vfs.ActiveCount()
		var mu sync.Mutex
		var backendShutdownCalls int
		var vfsActiveAtBackendShutdown int

		f := newShutdownTrackingFs(baseFs, func(ctx context.Context) {
			mu.Lock()
			backendShutdownCalls++
			vfsActiveAtBackendShutdown = vfs.ActiveCount()
			mu.Unlock()
		})

		mountOpt := testVFSHTTPMountOptions("0.0.0.0:0")
		vfsOpt := testVFSHTTPVFSOptions()
		errChan := make(chan error)
		mountFn := func(VFS *vfs.VFS, mountpoint string, opt *mountlib.Options) (<-chan error, func() error, string, error) {
			return errChan, func() error { return nil }, mountpoint, nil
		}

		mnt := mountlib.NewMountPoint(mountFn, t.TempDir(), f, &mountOpt, &vfsOpt)
		_, err := mnt.Mount()
		require.Error(t, err)

		mu.Lock()
		assert.Equal(t, 1, backendShutdownCalls)
		assert.Equal(t, initialActive, vfsActiveAtBackendShutdown)
		mu.Unlock()
	})

	t.Run("wait runs backend shutdown once after VFS", func(t *testing.T) {
		baseFs, _ := newTestLocalFs(t)
		initialActive := vfs.ActiveCount()
		var mu sync.Mutex
		var backendShutdownCalls int
		var vfsActiveAtBackendShutdown int

		f := newShutdownTrackingFs(baseFs, func(ctx context.Context) {
			mu.Lock()
			backendShutdownCalls++
			vfsActiveAtBackendShutdown = vfs.ActiveCount()
			mu.Unlock()
		})

		mountOpt := testVFSHTTPMountOptions("127.0.0.1:0")
		vfsOpt := testVFSHTTPVFSOptions()
		errChan := make(chan error, 1)
		errChan <- nil
		mountFn := func(VFS *vfs.VFS, mountpoint string, opt *mountlib.Options) (<-chan error, func() error, string, error) {
			return errChan, func() error { return nil }, mountpoint, nil
		}

		mnt := mountlib.NewMountPoint(mountFn, t.TempDir(), f, &mountOpt, &vfsOpt)
		_, err := mnt.Mount()
		require.NoError(t, err)
		require.NoError(t, mnt.Wait())

		mu.Lock()
		assert.Equal(t, 1, backendShutdownCalls)
		assert.Equal(t, initialActive, vfsActiveAtBackendShutdown)
		mu.Unlock()
	})
}
