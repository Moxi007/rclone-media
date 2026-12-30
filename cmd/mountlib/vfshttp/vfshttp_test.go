package vfshttp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/rclone/rclone/backend/local"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/fs/rc"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/vfs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) {
	fstest.Initialise()
	cacheDir, err := os.MkdirTemp("", "rclone-vfshttp-test-")
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to create temp cache dir: %v\n", err)
		os.Exit(1)
	}
	if err := config.SetCacheDir(cacheDir); err != nil {
		fmt.Fprintf(os.Stderr, "failed to set cache dir: %v\n", err)
		_ = os.RemoveAll(cacheDir)
		os.Exit(1)
	}
	code := m.Run()
	_ = os.RemoveAll(cacheDir)
	os.Exit(code)
}

func newTestVFS(t *testing.T, opt *vfscommon.Options) (*vfs.VFS, string) {
	t.Helper()
	localDir := t.TempDir()
	f, err := fs.NewFs(context.Background(), localDir)
	require.NoError(t, err)
	if opt == nil {
		o := vfscommon.Opt
		opt = &o
	}
	v := vfs.New(context.Background(), f, opt)
	t.Cleanup(func() {
		v.Shutdown()
	})
	return v, localDir
}

func startTestServer(t *testing.T, v *vfs.VFS, opt Options) *Server {
	t.Helper()
	if opt.Addr == "" {
		opt.Addr = "127.0.0.1:0"
	}
	s, err := Start(context.Background(), v, opt)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = s.Shutdown()
	})
	return s
}

func writeLocalFile(t *testing.T, dir, name string, data []byte) {
	t.Helper()
	p := filepath.Join(dir, filepath.FromSlash(name))
	require.NoError(t, os.MkdirAll(filepath.Dir(p), 0777))
	require.NoError(t, os.WriteFile(p, data, 0666))
}

func httpGet(t *testing.T, client *http.Client, method, url string, headers map[string]string) (*http.Response, []byte) {
	t.Helper()
	if client == nil {
		client = http.DefaultClient
	}
	req, err := http.NewRequest(method, url, nil)
	require.NoError(t, err)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	require.NoError(t, err)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	return resp, body
}

func rawRequestStatus(t *testing.T, network, addr, rawPath string) int {
	t.Helper()
	conn, err := net.DialTimeout(network, addr, 2*time.Second)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	_, err = fmt.Fprintf(conn, "GET %s HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n", rawPath)
	require.NoError(t, err)
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodGet})
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

func TestServeReadOnlyHTTP(t *testing.T) {
	v, dir := newTestVFS(t, nil)
	content := bytes.Repeat([]byte("0123456789"), 100)
	writeLocalFile(t, dir, "movie.mkv", content)
	writeLocalFile(t, dir, "sub.srt", []byte("1\n00:00:01,000 --> 00:00:02,000\nHello\n"))
	writeLocalFile(t, dir, "data.bin", []byte{0, 1, 2, 3, 4})
	s := startTestServer(t, v, Options{})
	base := s.URL()

	var etag, lastMod string
	t.Run("GET full", func(t *testing.T) {
		resp, body := httpGet(t, nil, http.MethodGet, base+"/movie.mkv", nil)
		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, content, body)
		assert.Equal(t, "video/x-matroska", resp.Header.Get("Content-Type"))
		assert.Equal(t, "bytes", resp.Header.Get("Accept-Ranges"))
		assert.Equal(t, fmt.Sprintf("%d", len(content)), resp.Header.Get("Content-Length"))
		etag = resp.Header.Get("ETag")
		assert.Regexp(t, regexp.MustCompile(`^W/"[0-9a-f]+-[0-9a-f]+"$`), etag)
		lastMod = resp.Header.Get("Last-Modified")
		assert.NotEmpty(t, lastMod)
	})

	t.Run("HEAD", func(t *testing.T) {
		resp, body := httpGet(t, nil, http.MethodHead, base+"/movie.mkv", nil)
		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Empty(t, body)
		assert.Equal(t, fmt.Sprintf("%d", len(content)), resp.Header.Get("Content-Length"))
		assert.Equal(t, etag, resp.Header.Get("ETag"))
		assert.Equal(t, "video/x-matroska", resp.Header.Get("Content-Type"))
	})

	t.Run("Range single", func(t *testing.T) {
		resp, body := httpGet(t, nil, http.MethodGet, base+"/movie.mkv", map[string]string{
			"Range": "bytes=10-19",
		})
		assert.Equal(t, http.StatusPartialContent, resp.StatusCode)
		assert.Equal(t, fmt.Sprintf("bytes 10-19/%d", len(content)), resp.Header.Get("Content-Range"))
		assert.Equal(t, content[10:20], body)
		assert.Equal(t, "video/x-matroska", resp.Header.Get("Content-Type"))
	})

	t.Run("Range multiple", func(t *testing.T) {
		resp, body := httpGet(t, nil, http.MethodGet, base+"/movie.mkv", map[string]string{
			"Range": "bytes=0-4,10-14",
		})
		assert.Equal(t, http.StatusPartialContent, resp.StatusCode)
		mediaType, params, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
		require.NoError(t, err)
		assert.Equal(t, "multipart/byteranges", mediaType)
		mr := multipart.NewReader(bytes.NewReader(body), params["boundary"])
		part, err := mr.NextPart()
		require.NoError(t, err)
		partBody, err := io.ReadAll(part)
		require.NoError(t, err)
		assert.Equal(t, content[0:5], partBody)
		part, err = mr.NextPart()
		require.NoError(t, err)
		partBody, err = io.ReadAll(part)
		require.NoError(t, err)
		assert.Equal(t, content[10:15], partBody)
		_, err = mr.NextPart()
		assert.Equal(t, io.EOF, err)
	})

	t.Run("If-Range weak ETag", func(t *testing.T) {
		// A weak ETag is not a strong validator, so RFC 7233 requires the
		// Range request to fall back to a full 200 response.
		resp, body := httpGet(t, nil, http.MethodGet, base+"/movie.mkv", map[string]string{
			"Range":    "bytes=0-4",
			"If-Range": etag,
		})
		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, content, body)
	})

	t.Run("If-Range Last-Modified", func(t *testing.T) {
		resp, body := httpGet(t, nil, http.MethodGet, base+"/movie.mkv", map[string]string{
			"Range":    "bytes=0-4",
			"If-Range": lastMod,
		})
		assert.Equal(t, http.StatusPartialContent, resp.StatusCode)
		assert.Equal(t, content[0:5], body)
	})

	t.Run("If-None-Match", func(t *testing.T) {
		resp, body := httpGet(t, nil, http.MethodGet, base+"/movie.mkv", map[string]string{
			"If-None-Match": etag,
		})
		assert.Equal(t, http.StatusNotModified, resp.StatusCode)
		assert.Empty(t, body)
	})

	t.Run("Content-Type fallbacks", func(t *testing.T) {
		resp, _ := httpGet(t, nil, http.MethodGet, base+"/sub.srt", nil)
		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, "application/x-subrip", resp.Header.Get("Content-Type"))
		resp, _ = httpGet(t, nil, http.MethodGet, base+"/data.bin", nil)
		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, "application/octet-stream", resp.Header.Get("Content-Type"))
	})
}

// TestServeDirtyFile is the core regression test: a file which only exists in
// the VFS write-back cache has a nil DirEntry() and must still be served.
func TestServeDirtyFile(t *testing.T) {
	localDir := t.TempDir()
	f, err := fs.NewFs(context.Background(), localDir)
	require.NoError(t, err)
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeFull
	opt.WriteBack = fs.Duration(10 * time.Minute)
	v := vfs.New(context.Background(), f, &opt)
	t.Cleanup(func() { v.Shutdown() })

	content := []byte(strings.Repeat("dirty-file-payload-0123456789\n", 8192))
	fh, err := v.Create("dirty.mkv")
	require.NoError(t, err)
	_, err = fh.Write(content)
	require.NoError(t, err)
	require.NoError(t, fh.Close())

	_, err = os.Stat(filepath.Join(localDir, "dirty.mkv"))
	require.Error(t, err)
	require.True(t, os.IsNotExist(err), "file must be purely dirty in the VFS cache")

	node, err := v.Stat("dirty.mkv")
	require.NoError(t, err)
	file, ok := node.(*vfs.File)
	require.True(t, ok)
	require.Nil(t, file.DirEntry(), "expected dirty file with nil DirEntry")
	assert.Equal(t, int64(len(content)), file.Size())

	s := startTestServer(t, v, Options{})
	base := s.URL()

	resp, body := httpGet(t, nil, http.MethodGet, base+"/dirty.mkv", nil)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, content, body)
	assert.Equal(t, "video/x-matroska", resp.Header.Get("Content-Type"))
	assert.Equal(t, fmt.Sprintf("%d", len(content)), resp.Header.Get("Content-Length"))
	assert.Regexp(t, regexp.MustCompile(`^W/"[0-9a-f]+-[0-9a-f]+"$`), resp.Header.Get("ETag"))

	resp, body = httpGet(t, nil, http.MethodGet, base+"/dirty.mkv", map[string]string{
		"Range": "bytes=100-199",
	})
	assert.Equal(t, http.StatusPartialContent, resp.StatusCode)
	assert.Equal(t, content[100:200], body)
	assert.Equal(t, fmt.Sprintf("bytes 100-199/%d", len(content)), resp.Header.Get("Content-Range"))

	resp, body = httpGet(t, nil, http.MethodHead, base+"/dirty.mkv", nil)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Empty(t, body)
	assert.Equal(t, fmt.Sprintf("%d", len(content)), resp.Header.Get("Content-Length"))
}

func TestPathAndMethodSecurity(t *testing.T) {
	v, dir := newTestVFS(t, nil)
	writeLocalFile(t, dir, "allowed.txt", []byte("ok"))
	writeLocalFile(t, dir, "subdir/inside.txt", []byte("inside"))
	s := startTestServer(t, v, Options{})
	base := s.URL()

	for _, target := range []string{"/", "/subdir", "/subdir/"} {
		resp, _ := httpGet(t, nil, http.MethodGet, base+target, nil)
		assert.Equal(t, http.StatusForbidden, resp.StatusCode, target)
	}

	resp, _ := httpGet(t, nil, http.MethodGet, base+"/missing.txt", nil)
	assert.Equal(t, http.StatusNotFound, resp.StatusCode)

	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete} {
		req, err := http.NewRequest(method, base+"/allowed.txt", strings.NewReader("body"))
		require.NoError(t, err)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		assert.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode, method)
		assert.Equal(t, "GET, HEAD", resp.Header.Get("Allow"), method)
	}

	for _, rawPath := range []string{
		"/../allowed.txt",
		"/subdir/../../allowed.txt",
		"/%2e%2e/allowed.txt",
		"/subdir/%2e%2e/%2e%2e/x",
		"/a%5c..%5cb",
		"/bad%00name",
	} {
		assert.Equal(t, http.StatusBadRequest, rawRequestStatus(t, "tcp", s.Addr().String(), rawPath), rawPath)
	}
}

func TestBaseURL(t *testing.T) {
	v, dir := newTestVFS(t, nil)
	writeLocalFile(t, dir, "allowed.txt", []byte("ok"))
	s := startTestServer(t, v, Options{BaseURL: "vfs/"})
	assert.Equal(t, "/vfs", s.baseURL)
	assert.True(t, strings.HasSuffix(s.URL(), "/vfs"))

	resp, body := httpGet(t, nil, http.MethodGet, s.URL()+"/allowed.txt", nil)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, []byte("ok"), body)

	for _, target := range []string{"/allowed.txt", "/vfs", "/vfsx/allowed.txt"} {
		resp, _ := httpGet(t, nil, http.MethodGet, "http://"+s.Addr().String()+target, nil)
		assert.Equal(t, http.StatusNotFound, resp.StatusCode, target)
	}

	resp, _ = httpGet(t, nil, http.MethodGet, s.URL()+"/", nil)
	assert.Equal(t, http.StatusForbidden, resp.StatusCode)
}

func TestAuthBearerAndBasic(t *testing.T) {
	v, dir := newTestVFS(t, nil)
	writeLocalFile(t, dir, "allowed.txt", []byte("secret file"))

	t.Run("Bearer", func(t *testing.T) {
		s := startTestServer(t, v, Options{Token: "bearer-secret-token"})
		base := s.URL()

		resp, _ := httpGet(t, nil, http.MethodGet, base+"/allowed.txt", nil)
		assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
		assert.Contains(t, resp.Header.Get("WWW-Authenticate"), "Bearer")

		resp, _ = httpGet(t, nil, http.MethodGet, base+"/allowed.txt", map[string]string{
			"Authorization": "Bearer wrong-token",
		})
		assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)

		resp, body := httpGet(t, nil, http.MethodGet, base+"/allowed.txt", map[string]string{
			"Authorization": "Bearer bearer-secret-token",
		})
		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, []byte("secret file"), body)
	})

	t.Run("Basic", func(t *testing.T) {
		s := startTestServer(t, v, Options{User: "alice", Pass: "basic-pass"})
		base := s.URL()

		resp, _ := httpGet(t, nil, http.MethodGet, base+"/allowed.txt", nil)
		assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
		assert.Contains(t, resp.Header.Get("WWW-Authenticate"), "Basic")

		for _, pair := range [][2]string{{"alice", "wrong"}, {"bob", "basic-pass"}} {
			req, err := http.NewRequest(http.MethodGet, base+"/allowed.txt", nil)
			require.NoError(t, err)
			req.SetBasicAuth(pair[0], pair[1])
			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
		}

		req, err := http.NewRequest(http.MethodGet, base+"/allowed.txt", nil)
		require.NoError(t, err)
		req.SetBasicAuth("alice", "basic-pass")
		resp, err = http.DefaultClient.Do(req)
		require.NoError(t, err)
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		_ = resp.Body.Close()
		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, []byte("secret file"), body)
	})
}

func TestStartValidationAndListenSecurity(t *testing.T) {
	v, _ := newTestVFS(t, nil)

	_, err := Start(context.Background(), nil, Options{Addr: "127.0.0.1:0"})
	require.Error(t, err)
	_, err = Start(context.Background(), v, Options{})
	require.Error(t, err)
	_, err = Start(context.Background(), v, Options{Addr: "127.0.0.1:0", User: "only-user"})
	require.Error(t, err)
	_, err = Start(context.Background(), v, Options{Addr: "127.0.0.1:0", Pass: "only-pass"})
	require.Error(t, err)
	_, err = Start(context.Background(), v, Options{Addr: "not-an-address"})
	require.Error(t, err)

	_, err = Start(context.Background(), v, Options{Addr: "0.0.0.0:0"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "non-loopback")

	s, err := Start(context.Background(), v, Options{Addr: "0.0.0.0:0", Token: "tok"})
	require.NoError(t, err)
	require.NoError(t, s.Shutdown())

	s, err = Start(context.Background(), v, Options{Addr: "0.0.0.0:0", User: "u", Pass: "p"})
	require.NoError(t, err)
	require.NoError(t, s.Shutdown())

	s, err = Start(context.Background(), v, Options{Addr: "0.0.0.0:0", AllowInsecureRemote: true})
	require.NoError(t, err)
	require.NoError(t, s.Shutdown())

	for _, addr := range []string{"localhost:0", "http://127.0.0.1:0"} {
		s, err := Start(context.Background(), v, Options{Addr: addr})
		require.NoError(t, err, addr)
		resp, _ := httpGet(t, nil, http.MethodGet, s.URL()+"/", nil)
		assert.Equal(t, http.StatusForbidden, resp.StatusCode)
		require.NoError(t, s.Shutdown())
	}
}

func shortSocketPath(t *testing.T, name string) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "vfsu")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return filepath.Join(dir, name)
}

func unixHTTPClient(t *testing.T, sockPath string) *http.Client {
	t.Helper()
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", sockPath)
		},
		DisableKeepAlives: true,
	}
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second}
	t.Cleanup(transport.CloseIdleConnections)
	return client
}

func TestUnixSocket(t *testing.T) {
	v, dir := newTestVFS(t, nil)
	writeLocalFile(t, dir, "hello.txt", []byte("hello over uds"))

	for _, tc := range []struct {
		name     string
		passMode os.FileMode
		wantMode os.FileMode
	}{
		{name: "0600", passMode: 0600, wantMode: 0600},
		{name: "default-0660", passMode: 0, wantMode: 0660},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sockPath := shortSocketPath(t, "vfs.sock")
			s, err := Start(context.Background(), v, Options{
				Addr:           "unix://" + sockPath,
				UnixSocketMode: tc.passMode,
			})
			require.NoError(t, err)
			fi, err := os.Lstat(sockPath)
			require.NoError(t, err)
			assert.NotZero(t, fi.Mode()&os.ModeSocket)
			assert.Equal(t, tc.wantMode, fi.Mode().Perm())
			assert.Equal(t, "unix", s.Stats().Network)
			assert.Equal(t, sockPath, s.Stats().Addr)
			assert.Equal(t, "unix://"+sockPath, s.URL())

			client := unixHTTPClient(t, sockPath)
			resp, err := client.Get("http://unix/hello.txt")
			require.NoError(t, err)
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			assert.Equal(t, http.StatusOK, resp.StatusCode)
			assert.Equal(t, "hello over uds", string(body))

			resp, err = client.Get("http://unix/../hello.txt")
			if err == nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
			}

			require.NoError(t, s.Shutdown())
			_, err = os.Lstat(sockPath)
			assert.Error(t, err)
			assert.True(t, os.IsNotExist(err))
		})
	}

	t.Run("absolute path", func(t *testing.T) {
		sockPath := shortSocketPath(t, "abs.sock")
		s, err := Start(context.Background(), v, Options{Addr: sockPath})
		require.NoError(t, err)
		client := unixHTTPClient(t, sockPath)
		resp, body := httpGet(t, client, http.MethodGet, "http://unix/hello.txt", nil)
		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, []byte("hello over uds"), body)
		require.NoError(t, s.Shutdown())
		_, err = os.Lstat(sockPath)
		assert.True(t, os.IsNotExist(err))
	})

	t.Run("non-socket path preserved", func(t *testing.T) {
		regular := shortSocketPath(t, "keep.txt")
		require.NoError(t, os.WriteFile(regular, []byte("keep me"), 0600))
		_, err := Start(context.Background(), v, Options{Addr: regular})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "non-socket")
		data, err := os.ReadFile(regular)
		require.NoError(t, err)
		assert.Equal(t, "keep me", string(data))

		dirPath := t.TempDir()
		_, err = Start(context.Background(), v, Options{Addr: dirPath})
		require.Error(t, err)
		fi, err := os.Stat(dirPath)
		require.NoError(t, err)
		assert.True(t, fi.IsDir())
	})

	t.Run("stale socket replaced", func(t *testing.T) {
		sockPath := shortSocketPath(t, "stale.sock")
		ln, err := net.Listen("unix", sockPath)
		require.NoError(t, err)
		if ul, ok := ln.(*net.UnixListener); ok {
			ul.SetUnlinkOnClose(false)
		}
		require.NoError(t, ln.Close())
		fi, err := os.Lstat(sockPath)
		require.NoError(t, err)
		require.NotZero(t, fi.Mode()&os.ModeSocket)

		s, err := Start(context.Background(), v, Options{Addr: sockPath})
		require.NoError(t, err)
		client := unixHTTPClient(t, sockPath)
		resp, body := httpGet(t, client, http.MethodGet, "http://unix/hello.txt", nil)
		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, []byte("hello over uds"), body)
		require.NoError(t, s.Shutdown())
		_, err = os.Lstat(sockPath)
		assert.True(t, os.IsNotExist(err))
	})
}

func TestSlowStreamForcedShutdown(t *testing.T) {
	v, dir := newTestVFS(t, nil)
	big := bytes.Repeat([]byte("0123456789abcdef"), 2<<20) // 32 MiB
	writeLocalFile(t, dir, "big.bin", big)

	s, err := Start(context.Background(), v, Options{
		Addr:            "127.0.0.1:0",
		ShutdownTimeout: 100 * time.Millisecond,
	})
	require.NoError(t, err)

	conn, err := net.DialTimeout("tcp", s.Addr().String(), 2*time.Second)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	_, err = fmt.Fprintf(conn, "GET /big.bin HTTP/1.1\r\nHost: localhost\r\n\r\n")
	require.NoError(t, err)
	reader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(reader, &http.Request{Method: http.MethodGet})
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()

	require.Eventually(t, func() bool {
		return s.Stats().ActiveStreams == 1
	}, 2*time.Second, 10*time.Millisecond)

	// Stop consuming so the stream is interrupted by Shutdown (either promptly
	// via base context cancellation or via forced socket close if blocked in
	// kernel TCP writes).
	start := time.Now()
	err = s.Shutdown()
	elapsed := time.Since(start)
	if err != nil {
		assert.ErrorIs(t, err, ErrForcedShutdown)
		assert.ErrorIs(t, err, context.DeadlineExceeded)
	}
	assert.Less(t, elapsed, 2*time.Second, "Shutdown should stop a slow stream promptly")

	snap := s.Stats()
	assert.Zero(t, snap.ActiveStreams)
	assert.Zero(t, snap.ActiveRequests)

	// Shutdown is idempotent.
	var secondErr error
	require.NotPanics(t, func() {
		secondErr = s.Shutdown()
	})
	assert.Equal(t, err, secondErr)
}

func TestRCStats(t *testing.T) {
	v, dir := newTestVFS(t, nil)
	payload := []byte("rc stats test payload")
	writeLocalFile(t, dir, "rc.txt", payload)

	const secretToken = "super-secret-rc-token"
	s := startTestServer(t, v, Options{Token: secretToken})
	resp, body := httpGet(t, nil, http.MethodGet, s.URL()+"/rc.txt", map[string]string{
		"Authorization": "Bearer " + secretToken,
	})
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, payload, body)

	call := rc.Calls.Get("vfs/http/stats")
	require.NotNil(t, call)
	out, err := call.Fn(context.Background(), nil)
	require.NoError(t, err)

	snapshot := s.Stats()
	serverList, ok := out["servers"].([]StatsSnapshot)
	require.True(t, ok)
	var found *StatsSnapshot
	for i := range serverList {
		if serverList[i].Addr == snapshot.Addr {
			found = &serverList[i]
			break
		}
	}
	require.NotNil(t, found, "active server missing from RC stats")
	assert.Equal(t, "tcp", found.Network)
	assert.True(t, found.AuthEnabled)
	assert.Equal(t, int64(1), found.TotalRequests)
	assert.Equal(t, int64(len(payload)), found.TotalBytesServed)
	assert.Zero(t, found.ActiveStreams)
	assert.Zero(t, found.ActiveRequests)
	assert.False(t, found.StartedAt.IsZero())
	assert.Equal(t, int64(0), out["totalActiveStreams"])

	raw, err := json.Marshal(out)
	require.NoError(t, err)
	text := string(raw)
	assert.NotContains(t, text, secretToken)
	assert.NotContains(t, text, "token")
	assert.NotContains(t, text, "password")

	var generic map[string]any
	require.NoError(t, json.Unmarshal(raw, &generic))
	var entry map[string]any
	for _, item := range generic["servers"].([]any) {
		m := item.(map[string]any)
		if m["addr"] == snapshot.Addr {
			entry = m
			break
		}
	}
	require.NotNil(t, entry)
	assert.ElementsMatch(t, []string{
		"addr", "network", "activeStreams", "activeRequests",
		"totalRequests", "totalBytesServed", "authEnabled", "startedAt",
	}, keysOf(entry))

	// Shutdown unregisters the server from the RC stats.
	require.NoError(t, s.Shutdown())
	out, err = call.Fn(context.Background(), nil)
	require.NoError(t, err)
	for _, item := range out["servers"].([]StatsSnapshot) {
		assert.NotEqual(t, snapshot.Addr, item.Addr)
	}
}

func keysOf(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}

// mockFs / mockObject allow testing blocking readers and unknown-size objects.
type mockFs struct {
	name     string
	features *fs.Features
	objs     map[string]*mockObject
}

func newMockFs(objs ...*mockObject) *mockFs {
	m := &mockFs{
		name: "mockvfshttp",
		objs: make(map[string]*mockObject, len(objs)),
	}
	m.features = (&fs.Features{}).Fill(context.Background(), m)
	for _, o := range objs {
		o.fs = m
		m.objs[o.remote] = o
	}
	return m
}

func (m *mockFs) Name() string             { return m.name }
func (m *mockFs) Root() string             { return "" }
func (m *mockFs) String() string           { return m.name + ":" }
func (m *mockFs) Precision() time.Duration { return time.Second }
func (m *mockFs) Hashes() hash.Set         { return hash.Set(hash.None) }
func (m *mockFs) Features() *fs.Features   { return m.features }
func (m *mockFs) List(_ context.Context, dir string) (fs.DirEntries, error) {
	if dir != "" {
		return nil, fs.ErrorDirNotFound
	}
	entries := make(fs.DirEntries, 0, len(m.objs))
	for _, o := range m.objs {
		entries = append(entries, o)
	}
	return entries, nil
}
func (m *mockFs) NewObject(_ context.Context, remote string) (fs.Object, error) {
	o, ok := m.objs[remote]
	if !ok {
		return nil, fs.ErrorObjectNotFound
	}
	return o, nil
}
func (m *mockFs) Put(_ context.Context, _ io.Reader, _ fs.ObjectInfo, _ ...fs.OpenOption) (fs.Object, error) {
	return nil, fs.ErrorNotImplemented
}
func (m *mockFs) Mkdir(_ context.Context, _ string) error { return fs.ErrorNotImplemented }
func (m *mockFs) Rmdir(_ context.Context, _ string) error { return fs.ErrorNotImplemented }

type mockObject struct {
	fs      *mockFs
	remote  string
	size    int64
	modTime time.Time
	openFn  func(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error)
}

func (o *mockObject) Fs() fs.Info                                         { return o.fs }
func (o *mockObject) String() string                                      { return o.remote }
func (o *mockObject) Remote() string                                      { return o.remote }
func (o *mockObject) ModTime(_ context.Context) time.Time                 { return o.modTime }
func (o *mockObject) Size() int64                                         { return o.size }
func (o *mockObject) Hash(_ context.Context, _ hash.Type) (string, error) { return "", nil }
func (o *mockObject) Storable() bool                                      { return true }
func (o *mockObject) SetModTime(_ context.Context, _ time.Time) error     { return fs.ErrorNotImplemented }
func (o *mockObject) Remove(_ context.Context) error                      { return fs.ErrorNotImplemented }
func (o *mockObject) Update(_ context.Context, _ io.Reader, _ fs.ObjectInfo, _ ...fs.OpenOption) error {
	return fs.ErrorNotImplemented
}
func (o *mockObject) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	return o.openFn(ctx, options...)
}

type blockingReadCloser struct {
	startedOnce sync.Once
	started     chan struct{}
	release     chan struct{}
	closed      atomic.Bool
}

func (b *blockingReadCloser) Read(_ []byte) (int, error) {
	b.startedOnce.Do(func() { close(b.started) })
	<-b.release
	return 0, io.EOF
}

func (b *blockingReadCloser) Close() error {
	b.closed.Store(true)
	return nil
}

func TestBlockingReaderForcedShutdown(t *testing.T) {
	reader := &blockingReadCloser{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	defer func() {
		select {
		case <-reader.release:
		default:
			close(reader.release)
		}
	}()

	obj := &mockObject{
		remote:  "blocked.bin",
		size:    1024,
		modTime: time.Date(2026, 12, 30, 1, 0, 0, 0, time.UTC),
		openFn: func(_ context.Context, _ ...fs.OpenOption) (io.ReadCloser, error) {
			return reader, nil
		},
	}
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeOff
	initialActive := vfs.ActiveCount()
	v := vfs.New(context.Background(), newMockFs(obj), &opt)

	s, err := Start(context.Background(), v, Options{
		Addr:            "127.0.0.1:0",
		ShutdownTimeout: 2 * time.Second,
	})
	require.NoError(t, err)

	reqDone := make(chan struct{})
	go func() {
		defer close(reqDone)
		resp, err := http.Get(s.URL() + "/blocked.bin")
		if err == nil && resp != nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	}()

	select {
	case <-reader.started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for blocking reader to start")
	}

	require.Eventually(t, func() bool {
		return s.Stats().ActiveStreams == 1 && s.Stats().ActiveRequests == 1
	}, 2*time.Second, 10*time.Millisecond)

	start := time.Now()
	err = s.Shutdown()
	elapsed := time.Since(start)
	require.NoError(t, err)
	assert.Less(t, elapsed, 500*time.Millisecond, "Shutdown must cancel active streams promptly without waiting for ShutdownTimeout")

	snap := s.Stats()
	assert.Zero(t, snap.ActiveRequests, "active requests must be zero after Shutdown")
	assert.Zero(t, snap.ActiveStreams, "active streams must be zero after Shutdown")

	// Releasing VFS must drop ActiveCount cleanly (no leaked request hold).
	v.Shutdown()
	assert.Equal(t, initialActive, vfs.ActiveCount())

	// Once the blocked underlying reader unwinds, the worker must still Close it.
	close(reader.release)
	require.Eventually(t, func() bool {
		return reader.closed.Load()
	}, 2*time.Second, 10*time.Millisecond)

	select {
	case <-reqDone:
	case <-time.After(2 * time.Second):
		t.Fatal("client request did not finish after forced shutdown")
	}
}

func TestDirtyFileSlowClientForcedShutdown(t *testing.T) {
	localDir := t.TempDir()
	f, err := fs.NewFs(context.Background(), localDir)
	require.NoError(t, err)
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeFull
	opt.WriteBack = fs.Duration(10 * time.Minute)
	v := vfs.New(context.Background(), f, &opt)
	t.Cleanup(func() { v.Shutdown() })

	big := bytes.Repeat([]byte("dirty-stream-0123456789abcdef"), 1<<20) // ~29 MiB
	fh, err := v.Create("dirty-big.mkv")
	require.NoError(t, err)
	_, err = fh.Write(big)
	require.NoError(t, err)
	require.NoError(t, fh.Close())

	s, err := Start(context.Background(), v, Options{
		Addr:            "127.0.0.1:0",
		ShutdownTimeout: 100 * time.Millisecond,
	})
	require.NoError(t, err)

	conn, err := net.DialTimeout("tcp", s.Addr().String(), 2*time.Second)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	_, err = fmt.Fprintf(conn, "GET /dirty-big.mkv HTTP/1.1\r\nHost: localhost\r\n\r\n")
	require.NoError(t, err)
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodGet})
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()

	require.Eventually(t, func() bool {
		return s.Stats().ActiveStreams == 1
	}, 2*time.Second, 10*time.Millisecond)

	err = s.Shutdown()
	if err != nil {
		assert.ErrorIs(t, err, ErrForcedShutdown)
		assert.ErrorIs(t, err, context.DeadlineExceeded)
	}
	assert.Zero(t, s.Stats().ActiveStreams)
	assert.Zero(t, s.Stats().ActiveRequests)

	// Re-open the dirty file directly through VFS to ensure cache item is intact.
	checkFH, err := v.Open("dirty-big.mkv")
	require.NoError(t, err)
	buf := make([]byte, 32)
	n, err := checkFH.Read(buf)
	require.NoError(t, err)
	assert.Equal(t, big[:n], buf[:n])
	require.NoError(t, checkFH.Close())
}

func TestUnixSocketOwnershipAndActiveConflict(t *testing.T) {
	v, dir := newTestVFS(t, nil)
	writeLocalFile(t, dir, "hello.txt", []byte("uds ownership"))

	t.Run("active socket rejected", func(t *testing.T) {
		sockPath := shortSocketPath(t, "active.sock")
		s1, err := Start(context.Background(), v, Options{
			Addr:           "unix://" + sockPath,
			UnixSocketMode: 0600,
		})
		require.NoError(t, err)
		defer func() { _ = s1.Shutdown() }()

		assert.Equal(t, sockPath, s1.Addr().String())
		fi, err := os.Lstat(sockPath)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0600), fi.Mode().Perm())

		// Starting a second server on the active socket must fail without disrupting s1.
		s2, err := Start(context.Background(), v, Options{
			Addr: "unix://" + sockPath,
		})
		require.Error(t, err)
		assert.Nil(t, s2)
		assert.Contains(t, err.Error(), "already in use")

		client := unixHTTPClient(t, sockPath)
		resp, body := httpGet(t, client, http.MethodGet, "http://unix/hello.txt", nil)
		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, []byte("uds ownership"), body)
	})

	t.Run("replaced path not removed on shutdown", func(t *testing.T) {
		sockPath := shortSocketPath(t, "replaced.sock")
		s1, err := Start(context.Background(), v, Options{Addr: sockPath})
		require.NoError(t, err)

		// Simulate an external replacement of the path with another socket.
		require.NoError(t, os.Remove(sockPath))
		s2, err := Start(context.Background(), v, Options{Addr: sockPath})
		require.NoError(t, err)
		defer func() { _ = s2.Shutdown() }()

		// Shutting down s1 must NOT delete s2's socket.
		require.NoError(t, s1.Shutdown())
		_, err = os.Lstat(sockPath)
		require.NoError(t, err, "s1 shutdown must preserve replaced socket belonging to s2")

		client := unixHTTPClient(t, sockPath)
		resp, body := httpGet(t, client, http.MethodGet, "http://unix/hello.txt", nil)
		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, []byte("uds ownership"), body)
	})
}

func TestUnknownSizeFile(t *testing.T) {
	payload := []byte("streaming unknown length payload")
	obj := &mockObject{
		remote:  "stream.bin",
		size:    -1,
		modTime: time.Date(2026, 12, 30, 1, 0, 0, 0, time.UTC),
		openFn: func(_ context.Context, _ ...fs.OpenOption) (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(payload)), nil
		},
	}
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeOff
	v := vfs.New(context.Background(), newMockFs(obj), &opt)
	t.Cleanup(func() { v.Shutdown() })

	s := startTestServer(t, v, Options{})

	resp, body := httpGet(t, nil, http.MethodGet, s.URL()+"/stream.bin", nil)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, payload, body)
	assert.Equal(t, "none", resp.Header.Get("Accept-Ranges"))
	assert.Empty(t, resp.Header.Get("ETag"))

	resp, body = httpGet(t, nil, http.MethodHead, s.URL()+"/stream.bin", nil)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Empty(t, body)
	assert.Equal(t, "none", resp.Header.Get("Accept-Ranges"))

	resp, _ = httpGet(t, nil, http.MethodGet, s.URL()+"/stream.bin", map[string]string{
		"Range": "bytes=0-4",
	})
	assert.Equal(t, http.StatusRequestedRangeNotSatisfiable, resp.StatusCode)
	assert.Equal(t, "none", resp.Header.Get("Accept-Ranges"))
}

func TestMultiRangeClientAbortNoRace(t *testing.T) {
	v, dir := newTestVFS(t, nil)
	big := bytes.Repeat([]byte("multirange-payload-0123456789abcdef\n"), 64*1024) // ~2.3 MiB
	writeLocalFile(t, dir, "multi.mkv", big)
	s := startTestServer(t, v, Options{ShutdownTimeout: 100 * time.Millisecond})

	const workers = 16
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := range workers {
		go func(idx int) {
			defer wg.Done()
			conn, err := net.DialTimeout("tcp", s.Addr().String(), 2*time.Second)
			if err != nil {
				return
			}
			_, err = fmt.Fprintf(conn, "GET /multi.mkv HTTP/1.1\r\nHost: localhost\r\nRange: bytes=0-65535,131072-196607,262144-327679,524288-589823\r\n\r\n")
			if err != nil {
				_ = conn.Close()
				return
			}
			// Read just the start of the multipart response and abruptly drop
			// the socket so ServeContent returns while its range goroutine is active.
			buf := make([]byte, 128+idx*16)
			_, _ = conn.Read(buf)
			_ = conn.Close()
		}(i)
	}
	wg.Wait()

	require.Eventually(t, func() bool {
		snap := s.Stats()
		return snap.ActiveRequests == 0 && snap.ActiveStreams == 0
	}, 2*time.Second, 10*time.Millisecond)

	require.NoError(t, s.Shutdown())
}

func TestUnixSocketConcurrentStartNoOverwrite(t *testing.T) {
	v, dir := newTestVFS(t, nil)
	writeLocalFile(t, dir, "hello.txt", []byte("concurrent uds"))

	runRace := func(t *testing.T, sockPath string) {
		t.Helper()
		const n = 8
		startGate := make(chan struct{})
		type result struct {
			srv *Server
			err error
		}
		results := make(chan result, n)
		for range n {
			go func() {
				<-startGate
				srv, err := Start(context.Background(), v, Options{
					Addr:           "unix://" + sockPath,
					UnixSocketMode: 0600,
				})
				results <- result{srv: srv, err: err}
			}()
		}
		close(startGate)

		var winner *Server
		var successes int
		for range n {
			res := <-results
			if res.err == nil {
				successes++
				winner = res.srv
			}
		}
		require.Equal(t, 1, successes, "exactly one concurrent Start must succeed")
		require.NotNil(t, winner)
		defer func() { _ = winner.Shutdown() }()

		fi, err := os.Lstat(sockPath)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0600), fi.Mode().Perm())

		client := unixHTTPClient(t, sockPath)
		resp, body := httpGet(t, client, http.MethodGet, "http://unix/hello.txt", nil)
		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, []byte("concurrent uds"), body)
	}

	t.Run("fresh path", func(t *testing.T) {
		runRace(t, shortSocketPath(t, "race.sock"))
	})

	t.Run("stale socket path", func(t *testing.T) {
		sockPath := shortSocketPath(t, "race-stale.sock")
		ln, err := net.Listen("unix", sockPath)
		require.NoError(t, err)
		if ul, ok := ln.(*net.UnixListener); ok {
			ul.SetUnlinkOnClose(false)
		}
		require.NoError(t, ln.Close())
		runRace(t, sockPath)
	})

	t.Run("missing parent dir fails without downgrade", func(t *testing.T) {
		badPath := filepath.Join(shortSocketPath(t, "missing-dir"), "vfs.sock")
		_, err := Start(context.Background(), v, Options{Addr: "unix://" + badPath})
		require.Error(t, err)
	})

	t.Run("concurrent shutdown and restart preserves new socket", func(t *testing.T) {
		sockPath := shortSocketPath(t, "restart.sock")
		for range 10 {
			s1, err := Start(context.Background(), v, Options{Addr: sockPath, UnixSocketMode: 0600})
			require.NoError(t, err)

			// Remove and race s1.Shutdown() against s2.Start() concurrently.
			require.NoError(t, os.Remove(sockPath))
			var s2 *Server
			var s2Err error
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				_ = s1.Shutdown()
			}()
			go func() {
				defer wg.Done()
				s2, s2Err = Start(context.Background(), v, Options{Addr: sockPath, UnixSocketMode: 0600})
			}()
			wg.Wait()
			require.NoError(t, s2Err)
			require.NotNil(t, s2)

			_, err = os.Lstat(sockPath)
			require.NoError(t, err, "s1 shutdown must not delete s2 socket during concurrent restart")
			client := unixHTTPClient(t, sockPath)
			resp, body := httpGet(t, client, http.MethodGet, "http://unix/hello.txt", nil)
			assert.Equal(t, http.StatusOK, resp.StatusCode)
			assert.Equal(t, []byte("concurrent uds"), body)
			require.NoError(t, s2.Shutdown())
		}
	})
}

func TestCtxReadSeekerCloseBoundedWhileReadBlockedUncanceledCtx(t *testing.T) {
	// Deterministic test for the multi-range abort window: ctx is still
	// uncanceled when Close() runs while worker is blocked in fh.Read().
	reader := &blockingReadCloser{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	defer func() {
		select {
		case <-reader.release:
		default:
			close(reader.release)
		}
	}()

	obj := &mockObject{
		remote:  "blocked-direct.bin",
		size:    1024,
		modTime: time.Date(2026, 12, 30, 1, 0, 0, 0, time.UTC),
		openFn: func(_ context.Context, _ ...fs.OpenOption) (io.ReadCloser, error) {
			return reader, nil
		},
	}
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeOff
	v := vfs.New(context.Background(), newMockFs(obj), &opt)
	t.Cleanup(func() { v.Shutdown() })

	fh, err := v.Open("blocked-direct.bin")
	require.NoError(t, err)

	crs := newCtxReadSeeker(context.Background(), fh, &Server{})
	readDone := make(chan error, 1)
	go func() {
		buf := make([]byte, 64)
		_, err := crs.Read(buf)
		readDone <- err
	}()

	select {
	case <-reader.started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for underlying Read to block")
	}

	start := time.Now()
	crs.Close()
	assert.Less(t, time.Since(start), time.Second, "Close must remain bounded even when ctx is uncanceled and worker is blocked in Read")

	select {
	case err := <-readDone:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("blocked Read did not return promptly after Close")
	}

	// Releasing the underlying reader allows the worker to close fh cleanly.
	close(reader.release)
	require.Eventually(t, func() bool {
		return reader.closed.Load()
	}, 2*time.Second, 10*time.Millisecond)
}

func TestForcedShutdownOnStalledTCPWrite(t *testing.T) {
	v, dir := newTestVFS(t, nil)
	big := bytes.Repeat([]byte("0123456789abcdef"), 4<<20) // 64 MiB exceeds loopback TCP buffers
	writeLocalFile(t, dir, "stalled.bin", big)

	s, err := Start(context.Background(), v, Options{
		Addr:            "127.0.0.1:0",
		ShutdownTimeout: 50 * time.Millisecond,
	})
	require.NoError(t, err)

	conn, err := net.DialTimeout("tcp", s.Addr().String(), 2*time.Second)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetReadBuffer(4096)
	}

	_, err = fmt.Fprintf(conn, "GET /stalled.bin HTTP/1.1\r\nHost: localhost\r\n\r\n")
	require.NoError(t, err)
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodGet})
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()

	// Wait until the server has pushed bytes into the TCP socket and stalled on
	// the full kernel send/receive window because the client stopped reading.
	require.Eventually(t, func() bool {
		return s.Stats().ActiveStreams == 1 && s.Stats().TotalBytesServed >= 64<<10
	}, 2*time.Second, 10*time.Millisecond)
	var lastBytes int64
	require.Eventually(t, func() bool {
		cur := s.Stats().TotalBytesServed
		stalled := cur > 0 && cur == lastBytes
		lastBytes = cur
		return stalled
	}, 2*time.Second, 30*time.Millisecond)

	start := time.Now()
	err = s.Shutdown()
	elapsed := time.Since(start)
	require.ErrorIs(t, err, ErrForcedShutdown)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, elapsed, time.Second)
	assert.Zero(t, s.Stats().ActiveStreams)
	assert.Zero(t, s.Stats().ActiveRequests)
}
