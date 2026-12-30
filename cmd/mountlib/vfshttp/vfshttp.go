// Package vfshttp provides an embedded read-only HTTP server sharing a
// *vfs.VFS instance in the same process.
package vfshttp

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/rc"
	"github.com/rclone/rclone/vfs"
)

const (
	defaultUnixSocketMode    = os.FileMode(0660)
	defaultReadHeaderTimeout = 10 * time.Second
	defaultIdleTimeout       = 60 * time.Second
	defaultShutdownTimeout   = 5 * time.Second
	handlerDrainTimeout      = 2 * time.Second
)

// ErrForcedShutdown indicates that Shutdown had to force-close active
// connections after ShutdownTimeout elapsed.
var ErrForcedShutdown = errors.New("vfs http: forced active connections closed on shutdown")

// Options configures the embedded VFS HTTP server.
type Options struct {
	Addr                string        // Listen address. Empty disables the server. Supports "127.0.0.1:8088", "http://...", "unix:///path.sock" or an absolute path.
	BaseURL             string        // Optional URL path prefix, e.g. "/vfs".
	Token               string        // Optional Bearer token.
	User                string        // Optional Basic Auth username (must be paired with Pass).
	Pass                string        // Optional Basic Auth password.
	AllowInsecureRemote bool          // Allow non-loopback listeners without authentication.
	UnixSocketMode      os.FileMode   // Permission bits for the Unix socket, defaults to 0660.
	ReadHeaderTimeout   time.Duration // Defaults to 10s.
	IdleTimeout         time.Duration // Defaults to 60s.
	ShutdownTimeout     time.Duration // Defaults to 5s.
}

// StatsSnapshot is a credential-free snapshot of a server's state.
type StatsSnapshot struct {
	Addr             string    `json:"addr"`
	Network          string    `json:"network"`
	ActiveStreams    int64     `json:"activeStreams"`
	ActiveRequests   int64     `json:"activeRequests"`
	TotalRequests    int64     `json:"totalRequests"`
	TotalBytesServed int64     `json:"totalBytesServed"`
	AuthEnabled      bool      `json:"authEnabled"`
	StartedAt        time.Time `json:"startedAt"`
}

// Server is a running embedded read-only VFS HTTP server.
type Server struct {
	opt          Options
	vfs          *vfs.VFS
	listener     net.Listener
	httpServer   *http.Server
	unixPath     string
	unixFileInfo os.FileInfo
	addr         string
	network      string
	baseURL      string
	authOn       bool

	baseCtx    context.Context
	baseCancel context.CancelFunc

	serveDone chan struct{}
	handlerWG sync.WaitGroup

	closeMu sync.Mutex // protects closing transitions and handlerWG.Add
	closing atomic.Bool

	activeStreams    atomic.Int64
	activeRequests   atomic.Int64
	totalRequests    atomic.Int64
	totalBytesServed atomic.Int64
	startedAt        time.Time

	shutdownOnce sync.Once
	shutdownErr  error
}

var (
	serversMu sync.RWMutex
	servers   = map[*Server]struct{}{}
)

func init() {
	rc.Add(rc.Call{
		Path:  "vfs/http/stats",
		Fn:    rcStats,
		Title: "Show embedded VFS HTTP server statistics",
		Help: `This shows statistics for every active embedded VFS HTTP server.

It returns:

- servers: list of server snapshots with addr, network, activeStreams,
  activeRequests, totalRequests, totalBytesServed, authEnabled and startedAt
- totalActiveStreams: sum of activeStreams across all servers

No credentials, tokens or passwords are included.
`,
	})
}

func registerServer(s *Server) {
	serversMu.Lock()
	servers[s] = struct{}{}
	serversMu.Unlock()
}

func unregisterServer(s *Server) {
	serversMu.Lock()
	delete(servers, s)
	serversMu.Unlock()
}

func rcStats(_ context.Context, _ rc.Params) (rc.Params, error) {
	serversMu.RLock()
	snapshots := make([]StatsSnapshot, 0, len(servers))
	var totalActiveStreams int64
	for s := range servers {
		snapshot := s.Stats()
		snapshots = append(snapshots, snapshot)
		totalActiveStreams += snapshot.ActiveStreams
	}
	serversMu.RUnlock()

	sort.Slice(snapshots, func(i, j int) bool {
		if snapshots[i].Addr == snapshots[j].Addr {
			return snapshots[i].StartedAt.Before(snapshots[j].StartedAt)
		}
		return snapshots[i].Addr < snapshots[j].Addr
	})

	return rc.Params{
		"servers":            snapshots,
		"totalActiveStreams": totalActiveStreams,
	}, nil
}

// Start starts a read-only HTTP server serving v.
func Start(ctx context.Context, v *vfs.VFS, opt Options) (_ *Server, err error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if v == nil {
		return nil, errors.New("vfs http: nil VFS")
	}
	opt.Addr = strings.TrimSpace(opt.Addr)
	if opt.Addr == "" {
		return nil, errors.New("vfs http: empty listen address")
	}
	if (opt.User != "") != (opt.Pass != "") {
		return nil, errors.New("vfs http: user and pass must both be set or both be empty")
	}

	baseURL, err := normalizeBaseURL(opt.BaseURL)
	if err != nil {
		return nil, err
	}
	if opt.UnixSocketMode == 0 {
		opt.UnixSocketMode = defaultUnixSocketMode
	}
	if opt.ReadHeaderTimeout == 0 {
		opt.ReadHeaderTimeout = defaultReadHeaderTimeout
	}
	if opt.IdleTimeout == 0 {
		opt.IdleTimeout = defaultIdleTimeout
	}
	if opt.ShutdownTimeout == 0 {
		opt.ShutdownTimeout = defaultShutdownTimeout
	}
	opt.BaseURL = baseURL

	var (
		ln           net.Listener
		unixPath     string
		unixFileInfo os.FileInfo
		listenAddr   string
		listenNet    string
	)
	cleanupListener := func() {
		if ln != nil {
			_ = ln.Close()
		}
		if unixPath != "" {
			_ = removeOwnedUnixSocket(unixPath, unixFileInfo)
		}
	}

	if strings.HasPrefix(opt.Addr, "unix://") || filepath.IsAbs(opt.Addr) {
		sockPath := opt.Addr
		if strings.HasPrefix(sockPath, "unix://") {
			sockPath = strings.TrimPrefix(sockPath, "unix://")
		}
		if sockPath == "" {
			return nil, errors.New("vfs http: empty unix socket path")
		}
		sockPath = filepath.Clean(sockPath)

		ln, unixFileInfo, err = listenUnixSocket(sockPath, opt.UnixSocketMode)
		if err != nil {
			return nil, err
		}
		unixPath = sockPath
		listenAddr = sockPath
		listenNet = "unix"
	} else {
		tcpAddr := opt.Addr
		if strings.HasPrefix(tcpAddr, "http://") {
			tcpAddr = strings.TrimPrefix(tcpAddr, "http://")
			tcpAddr = strings.TrimSuffix(tcpAddr, "/")
		}
		host, _, err := net.SplitHostPort(tcpAddr)
		if err != nil {
			return nil, fmt.Errorf("vfs http: invalid listen address %q: %w", opt.Addr, err)
		}
		if !isLoopbackHost(host) && !opt.hasAuth() && !opt.AllowInsecureRemote {
			return nil, fmt.Errorf("vfs http: refusing to listen on non-loopback address %q without authentication; configure a token or basic auth, or allow insecure remote access", tcpAddr)
		}
		ln, err = net.Listen("tcp", tcpAddr)
		if err != nil {
			return nil, fmt.Errorf("vfs http: listen tcp %q: %w", tcpAddr, err)
		}
		listenAddr = ln.Addr().String()
		listenNet = ln.Addr().Network()
	}

	// Keep the VFS alive for as long as the server is running.
	if !v.Hold() {
		cleanupListener()
		return nil, errors.New("vfs http: VFS has already been shut down")
	}

	baseCtx, baseCancel := context.WithCancel(context.Background())
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)

	s := &Server{
		opt:          opt,
		vfs:          v,
		listener:     ln,
		unixPath:     unixPath,
		unixFileInfo: unixFileInfo,
		addr:         listenAddr,
		network:      listenNet,
		baseURL:      baseURL,
		authOn:       opt.hasAuth(),
		baseCtx:      baseCtx,
		baseCancel:   baseCancel,
		serveDone:    make(chan struct{}),
		startedAt:    time.Now(),
	}

	s.httpServer = &http.Server{
		Handler:           http.HandlerFunc(s.handle),
		ReadHeaderTimeout: opt.ReadHeaderTimeout,
		IdleTimeout:       opt.IdleTimeout,
		WriteTimeout:      0, // Long streaming responses must not be cut off by a total write timeout.
		MaxHeaderBytes:    8192,
		Protocols:         protocols,
		BaseContext: func(net.Listener) context.Context {
			return s.baseCtx
		},
	}

	registerServer(s)
	go func() {
		defer close(s.serveDone)
		if serveErr := s.httpServer.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			fs.Errorf(nil, "vfs http: server on %s stopped: %v", s.addr, serveErr)
		}
	}()
	return s, nil
}

func normalizeBaseURL(base string) (string, error) {
	base = strings.TrimSpace(base)
	if base == "" {
		return "", nil
	}
	if !strings.HasPrefix(base, "/") {
		base = "/" + base
	}
	for _, seg := range strings.Split(base, "/") {
		if seg == ".." {
			return "", fmt.Errorf("vfs http: invalid base URL %q", base)
		}
	}
	base = path.Clean(base)
	if base == "/" {
		return "", nil
	}
	base = strings.TrimSuffix(base, "/")
	return base, nil
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip, err := netip.ParseAddr(host)
	return err == nil && ip.IsLoopback()
}

func (opt Options) hasAuth() bool {
	return opt.Token != "" || (opt.User != "" && opt.Pass != "")
}

// Addr returns the listener address.
func (s *Server) Addr() net.Addr {
	if s.unixPath != "" {
		return &net.UnixAddr{Name: s.unixPath, Net: "unix"}
	}
	return s.listener.Addr()
}

func checkUnixSocketPath(sockPath string) (staleFI os.FileInfo, err error) {
	fi, statErr := os.Lstat(sockPath)
	switch {
	case statErr == nil:
		if fi.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("vfs http: refusing to remove existing non-socket path %q", sockPath)
		}
		conn, dialErr := net.DialTimeout("unix", sockPath, 200*time.Millisecond)
		if dialErr == nil {
			_ = conn.Close()
			return nil, fmt.Errorf("vfs http: unix socket %q is already in use", sockPath)
		}
		return fi, nil
	case errors.Is(statErr, os.ErrNotExist):
		return nil, nil
	default:
		return nil, fmt.Errorf("vfs http: failed to inspect unix socket path %q: %w", sockPath, statErr)
	}
}

// listenUnixSocket binds a Unix socket inside a private 0700 staging
// directory, applies mode before exposing the socket, and publishes it at
// sockPath using os.Link (no-replace) under an exclusive parent directory lock.
// Preparing the staging socket before taking the lock keeps the check-remove-
// link critical section minimal and serialized with removeOwnedUnixSocket.
func listenUnixSocket(sockPath string, mode os.FileMode) (net.Listener, os.FileInfo, error) {
	parentDir := filepath.Dir(sockPath)

	tmpDir, err := os.MkdirTemp(parentDir, ".v")
	if err != nil {
		return nil, nil, fmt.Errorf("vfs http: create unix socket staging dir in %q: %w", parentDir, err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()
	if err := os.Chmod(tmpDir, 0o700); err != nil {
		return nil, nil, fmt.Errorf("vfs http: chmod unix socket staging dir: %w", err)
	}

	tmpSock := filepath.Join(tmpDir, "s")
	ln, err := net.Listen("unix", tmpSock)
	if err != nil {
		return nil, nil, fmt.Errorf("vfs http: listen unix %q (staging path %q): %w", sockPath, tmpSock, err)
	}
	if ul, ok := ln.(*net.UnixListener); ok {
		ul.SetUnlinkOnClose(false)
	}
	if err := os.Chmod(tmpSock, mode); err != nil {
		_ = ln.Close()
		return nil, nil, fmt.Errorf("vfs http: chmod unix socket %q: %w", sockPath, err)
	}

	unlock, err := lockUnixSocketDir(parentDir)
	if err != nil {
		_ = ln.Close()
		return nil, nil, err
	}
	defer unlock()

	staleFI, err := checkUnixSocketPath(sockPath)
	if err != nil {
		_ = ln.Close()
		return nil, nil, err
	}

	if staleFI != nil {
		curFI, statErr := os.Lstat(sockPath)
		if statErr == nil {
			if curFI.Mode()&os.ModeSocket == 0 || !os.SameFile(staleFI, curFI) {
				_ = ln.Close()
				return nil, nil, fmt.Errorf("vfs http: unix socket %q changed concurrently before publish", sockPath)
			}
			if err := os.Remove(sockPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				_ = ln.Close()
				return nil, nil, fmt.Errorf("vfs http: failed to remove stale unix socket %q: %w", sockPath, err)
			}
		} else if !errors.Is(statErr, os.ErrNotExist) {
			_ = ln.Close()
			return nil, nil, fmt.Errorf("vfs http: failed to re-inspect unix socket %q: %w", sockPath, statErr)
		}
	}

	// os.Link provides atomic no-replace semantics (EEXIST), so a path created
	// concurrently can never be overwritten.
	if err := os.Link(tmpSock, sockPath); err != nil {
		_ = ln.Close()
		if errors.Is(err, os.ErrExist) {
			return nil, nil, fmt.Errorf("vfs http: unix socket %q already exists: %w", sockPath, err)
		}
		return nil, nil, fmt.Errorf("vfs http: publish unix socket %q: %w", sockPath, err)
	}
	_ = os.Remove(tmpSock)

	fi, err := os.Lstat(sockPath)
	if err != nil {
		_ = ln.Close()
		return nil, nil, fmt.Errorf("vfs http: stat published unix socket %q: %w", sockPath, err)
	}
	return ln, fi, nil
}

func removeOwnedUnixSocket(sockPath string, ownedFI os.FileInfo) error {
	if sockPath == "" || ownedFI == nil {
		return nil
	}
	unlock, err := lockUnixSocketDir(filepath.Dir(sockPath))
	if err != nil {
		// Parent directory may already be gone during teardown.
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	defer unlock()

	curFI, err := os.Lstat(sockPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if curFI.Mode()&os.ModeSocket == 0 || !os.SameFile(ownedFI, curFI) {
		return nil
	}
	if err := os.Remove(sockPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// URL returns the base URL clients can use to reach the server.
func (s *Server) URL() string {
	if s.unixPath != "" {
		return "unix://" + s.unixPath + s.baseURL
	}
	return "http://" + s.addr + s.baseURL
}

// Stats returns a credential-free snapshot of the server's statistics.
func (s *Server) Stats() StatsSnapshot {
	return StatsSnapshot{
		Addr:             s.addr,
		Network:          s.network,
		ActiveStreams:    s.activeStreams.Load(),
		ActiveRequests:   s.activeRequests.Load(),
		TotalRequests:    s.totalRequests.Load(),
		TotalBytesServed: s.totalBytesServed.Load(),
		AuthEnabled:      s.authOn,
		StartedAt:        s.startedAt,
	}
}

// Shutdown stops the server, releases its VFS reference and cleans up the
// Unix socket if one was created. It is safe to call more than once.
//
// In-flight request contexts are cancelled immediately so long media streams
// unwind without waiting for ShutdownTimeout. If any connections remain
// blocked (for example, stalled on TCP writes) after ShutdownTimeout, they are
// force-closed and an error wrapping ErrForcedShutdown is returned.
func (s *Server) Shutdown() error {
	s.shutdownOnce.Do(func() {
		s.closeMu.Lock()
		s.closing.Store(true)
		s.closeMu.Unlock()

		unregisterServer(s)

		interruptedStreams := s.activeStreams.Load()
		if interruptedStreams > 0 {
			fs.Logf(nil, "vfs http: shutting down %s, interrupting %d active stream(s)", s.addr, interruptedStreams)
		}
		// Cancel in-flight request contexts upfront so active streaming reads
		// exit promptly rather than stalling until ShutdownTimeout expires.
		s.baseCancel()

		ctx, cancel := context.WithTimeout(context.Background(), s.opt.ShutdownTimeout)
		err := s.httpServer.Shutdown(ctx)
		cancel()
		if err != nil {
			remaining := s.activeStreams.Load()
			if errors.Is(err, context.DeadlineExceeded) {
				fs.Logf(nil, "vfs http: forced close of %d remaining stream(s) on %s after %v", remaining, s.addr, s.opt.ShutdownTimeout)
				err = fmt.Errorf("%w: %w", ErrForcedShutdown, err)
			}
			if closeErr := s.httpServer.Close(); closeErr != nil && !errors.Is(closeErr, http.ErrServerClosed) && !errors.Is(closeErr, net.ErrClosed) {
				fs.Debugf(nil, "vfs http: forced close on %s: %v", s.addr, closeErr)
			}
		}

		<-s.serveDone

		drained := make(chan struct{})
		go func() {
			s.handlerWG.Wait()
			close(drained)
		}()
		select {
		case <-drained:
		case <-time.After(handlerDrainTimeout):
			fs.Logf(nil, "vfs http: timed out waiting for %d active request(s) on %s", s.activeRequests.Load(), s.addr)
		}

		if s.unixPath != "" {
			if rmErr := removeOwnedUnixSocket(s.unixPath, s.unixFileInfo); rmErr != nil {
				fs.Errorf(nil, "vfs http: failed to remove unix socket %q: %v", s.unixPath, rmErr)
			}
		}

		s.vfs.Shutdown()
		s.shutdownErr = err
	})
	return s.shutdownErr
}

func (s *Server) handle(w http.ResponseWriter, r *http.Request) {
	if s.authOn && !s.authorized(r) {
		s.writeUnauthorized(w)
		return
	}

	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
		return
	}

	requestPath := r.URL.Path
	if s.baseURL != "" {
		if !strings.HasPrefix(requestPath, s.baseURL+"/") {
			http.NotFound(w, r)
			return
		}
		requestPath = strings.TrimPrefix(requestPath, s.baseURL)
	}

	relPath, status := cleanRequestPath(requestPath)
	if status != 0 {
		http.Error(w, http.StatusText(status), status)
		return
	}

	// Hold the VFS reference for the duration of the request. closeMu
	// ensures handlerWG.Add never races with Shutdown's Wait.
	s.closeMu.Lock()
	if s.closing.Load() || !s.vfs.Hold() {
		s.closeMu.Unlock()
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}
	s.handlerWG.Add(1)
	s.activeRequests.Add(1)
	s.totalRequests.Add(1)
	s.closeMu.Unlock()
	defer func() {
		s.activeRequests.Add(-1)
		s.vfs.Shutdown()
		s.handlerWG.Done()
	}()

	node, err := s.vfs.Stat(relPath)
	if err != nil {
		s.writeVFSFileError(w, relPath, "stat", err)
		return
	}
	if node.IsDir() || node.Mode()&os.ModeSymlink != 0 {
		http.Error(w, http.StatusText(http.StatusForbidden), http.StatusForbidden)
		return
	}
	file, ok := node.(*vfs.File)
	if !ok {
		http.Error(w, http.StatusText(http.StatusNotFound), http.StatusNotFound)
		return
	}
	if file.IsSymlink() {
		http.Error(w, http.StatusText(http.StatusForbidden), http.StatusForbidden)
		return
	}

	entry := file.DirEntry()
	size := file.Size()
	knownSize := (entry == nil || entry.Size() >= 0) && size >= 0
	modTime := file.ModTime()

	// Set Content-Type before ServeContent so it never has to sniff bytes
	// (which would disturb Range handling on some streams).
	w.Header().Set("Content-Type", contentTypeForName(file.Name()))
	if knownSize {
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("ETag", fmt.Sprintf(`W/"%x-%x"`, size, modTime.UTC().UnixNano()))
	} else {
		w.Header().Set("Accept-Ranges", "none")
	}

	fh, err := file.Open(os.O_RDONLY)
	if err != nil {
		s.writeVFSFileError(w, relPath, "open", err)
		return
	}

	reader := newCtxReadSeeker(r.Context(), fh, s)
	defer reader.Close()

	if r.Method == http.MethodGet {
		s.activeStreams.Add(1)
		defer s.activeStreams.Add(-1)
	}

	if knownSize {
		http.ServeContent(w, r, file.Name(), modTime, reader)
		return
	}

	if r.Header.Get("Range") != "" {
		http.Error(w, "Range not supported for files of unknown size", http.StatusRequestedRangeNotSatisfiable)
		return
	}
	w.Header().Set("Last-Modified", modTime.UTC().Format(http.TimeFormat))
	if r.Method == http.MethodHead {
		return
	}
	if _, err := io.Copy(w, reader); err != nil && r.Context().Err() == nil {
		fs.Errorf(relPath, "vfs http: failed to stream file: %v", err)
	}
}

func (s *Server) writeVFSFileError(w http.ResponseWriter, relPath, op string, err error) {
	switch {
	case errors.Is(err, vfs.ENOENT), errors.Is(err, os.ErrNotExist):
		http.Error(w, http.StatusText(http.StatusNotFound), http.StatusNotFound)
	case errors.Is(err, vfs.EPERM), errors.Is(err, os.ErrPermission):
		http.Error(w, http.StatusText(http.StatusForbidden), http.StatusForbidden)
	default:
		fs.Errorf(relPath, "vfs http: %s failed: %v", op, err)
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
	}
}

func cleanRequestPath(requestPath string) (string, int) {
	if strings.ContainsRune(requestPath, '\x00') || strings.Contains(requestPath, "\\") {
		return "", http.StatusBadRequest
	}
	for _, seg := range strings.Split(requestPath, "/") {
		if seg == ".." {
			return "", http.StatusBadRequest
		}
	}
	if requestPath == "" || !strings.HasPrefix(requestPath, "/") {
		requestPath = "/" + requestPath
	}
	cleaned := path.Clean(requestPath)
	if cleaned == "/" || cleaned == "." {
		return "", http.StatusForbidden
	}
	return strings.TrimPrefix(cleaned, "/"), 0
}

var fallbackMimeTypes = map[string]string{
	".mkv":  "video/x-matroska",
	".m2ts": "video/mp2t",
	".ts":   "video/mp2t",
	".mp4":  "video/mp4",
	".m4v":  "video/x-m4v",
	".mov":  "video/quicktime",
	".webm": "video/webm",
	".avi":  "video/x-msvideo",
	".flac": "audio/flac",
	".srt":  "application/x-subrip",
	".ass":  "text/x-ssa",
	".ssa":  "text/x-ssa",
	".vtt":  "text/vtt",
	".nfo":  "text/plain; charset=utf-8",
	".jpg":  "image/jpeg",
	".jpeg": "image/jpeg",
	".png":  "image/png",
	".webp": "image/webp",
}

func contentTypeForName(name string) string {
	ext := strings.ToLower(path.Ext(name))
	if mimeType := mime.TypeByExtension(ext); mimeType != "" {
		return mimeType
	}
	if mimeType, ok := fallbackMimeTypes[ext]; ok {
		return mimeType
	}
	return "application/octet-stream"
}

func constantTimeEqual(a, b string) bool {
	ah := sha256.Sum256([]byte(a))
	bh := sha256.Sum256([]byte(b))
	return subtle.ConstantTimeCompare(ah[:], bh[:]) == 1
}

func (s *Server) authorized(r *http.Request) bool {
	auth := r.Header.Get("Authorization")
	if auth == "" {
		return false
	}
	if s.opt.Token != "" && strings.HasPrefix(auth, "Bearer ") {
		token := strings.TrimPrefix(auth, "Bearer ")
		if constantTimeEqual(token, s.opt.Token) {
			return true
		}
	}
	if s.opt.User != "" && s.opt.Pass != "" {
		if user, pass, ok := r.BasicAuth(); ok {
			userOK := constantTimeEqual(user, s.opt.User)
			passOK := constantTimeEqual(pass, s.opt.Pass)
			if userOK && passOK {
				return true
			}
		}
	}
	return false
}

func (s *Server) writeUnauthorized(w http.ResponseWriter) {
	if s.opt.User != "" && s.opt.Pass != "" {
		w.Header().Add("WWW-Authenticate", `Basic realm="rclone"`)
	}
	if s.opt.Token != "" {
		w.Header().Add("WWW-Authenticate", `Bearer realm="rclone"`)
	}
	http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
}

type ioOpKind uint8

const (
	ioOpRead ioOpKind = iota
	ioOpSeek
)

type ioOp struct {
	kind   ioOpKind
	size   int
	offset int64
	whence int
}

type ioResult struct {
	data   []byte
	offset int64
	err    error
}

const closeDrainWait = 100 * time.Millisecond

// ctxReadSeeker wraps a vfs.Handle so Read/Seek respect request cancellation
// and concurrent Close (for example, net/http's multi-range background
// producer goroutine after a client disconnects) without panicking, racing or
// deadlocking on VFS handle mutexes.
type ctxReadSeeker struct {
	ctx    context.Context
	fh     vfs.Handle
	server *Server

	ioMu sync.Mutex // serializes Read/Seek callers (and pre-worker Close)
	mu   sync.Mutex // protects started, closed, abandoned

	started   bool
	closed    bool
	abandoned bool

	opCh   chan ioOp
	resCh  chan ioResult
	stopCh chan struct{}
	doneCh chan struct{}
}

func newCtxReadSeeker(ctx context.Context, fh vfs.Handle, server *Server) *ctxReadSeeker {
	return &ctxReadSeeker{
		ctx:    ctx,
		fh:     fh,
		server: server,
		stopCh: make(chan struct{}),
	}
}

// ensureWorkerLocked starts the worker goroutine if not already running.
// Caller must hold c.mu.
func (c *ctxReadSeeker) ensureWorkerLocked() {
	if c.started {
		return
	}
	c.started = true
	c.opCh = make(chan ioOp)
	c.resCh = make(chan ioResult, 1)
	c.doneCh = make(chan struct{})
	go c.runWorker()
}

func (c *ctxReadSeeker) runWorker() {
	defer func() {
		_ = c.fh.Close()
		close(c.doneCh)
	}()
	var buf []byte
	for {
		select {
		case <-c.stopCh:
			return
		case op := <-c.opCh:
			// Prefer shutdown if Close raced with sending an op.
			select {
			case <-c.stopCh:
				c.resCh <- ioResult{err: context.Canceled}
				return
			default:
			}
			switch op.kind {
			case ioOpRead:
				if cap(buf) < op.size {
					buf = make([]byte, op.size)
				}
				n, err := c.fh.Read(buf[:op.size])
				c.resCh <- ioResult{data: buf[:n], err: err}
			case ioOpSeek:
				off, err := c.fh.Seek(op.offset, op.whence)
				c.resCh <- ioResult{offset: off, err: err}
			}
		}
	}
}

func (c *ctxReadSeeker) cancelErr() error {
	if err := c.ctx.Err(); err != nil {
		return err
	}
	return context.Canceled
}

func (c *ctxReadSeeker) Read(p []byte) (int, error) {
	c.ioMu.Lock()
	defer c.ioMu.Unlock()

	c.mu.Lock()
	if c.closed || c.abandoned {
		c.mu.Unlock()
		return 0, c.cancelErr()
	}
	if err := c.ctx.Err(); err != nil {
		c.mu.Unlock()
		return 0, err
	}
	if len(p) == 0 {
		c.mu.Unlock()
		return 0, nil
	}
	c.ensureWorkerLocked()
	opCh := c.opCh
	resCh := c.resCh
	c.mu.Unlock()

	select {
	case opCh <- ioOp{kind: ioOpRead, size: len(p)}:
	case <-c.stopCh:
		return 0, c.cancelErr()
	case <-c.ctx.Done():
		return 0, c.ctx.Err()
	}

	select {
	case <-c.stopCh:
		c.mu.Lock()
		c.abandoned = true
		c.mu.Unlock()
		return 0, c.cancelErr()
	case <-c.ctx.Done():
		c.mu.Lock()
		c.abandoned = true
		c.mu.Unlock()
		return 0, c.ctx.Err()
	case res := <-resCh:
		if len(res.data) > 0 {
			copy(p, res.data)
			c.server.totalBytesServed.Add(int64(len(res.data)))
		}
		if ctxErr := c.ctx.Err(); ctxErr != nil && res.err == nil {
			return len(res.data), ctxErr
		}
		return len(res.data), res.err
	}
}

func (c *ctxReadSeeker) Seek(offset int64, whence int) (int64, error) {
	c.ioMu.Lock()
	defer c.ioMu.Unlock()

	c.mu.Lock()
	if c.closed || c.abandoned {
		c.mu.Unlock()
		return 0, c.cancelErr()
	}
	if err := c.ctx.Err(); err != nil {
		c.mu.Unlock()
		return 0, err
	}
	if !c.started {
		c.mu.Unlock()
		return c.fh.Seek(offset, whence)
	}
	opCh := c.opCh
	resCh := c.resCh
	c.mu.Unlock()

	select {
	case opCh <- ioOp{kind: ioOpSeek, offset: offset, whence: whence}:
	case <-c.stopCh:
		return 0, c.cancelErr()
	case <-c.ctx.Done():
		return 0, c.ctx.Err()
	}

	select {
	case <-c.stopCh:
		c.mu.Lock()
		c.abandoned = true
		c.mu.Unlock()
		return 0, c.cancelErr()
	case <-c.ctx.Done():
		c.mu.Lock()
		c.abandoned = true
		c.mu.Unlock()
		return 0, c.ctx.Err()
	case res := <-resCh:
		return res.offset, res.err
	}
}

func (c *ctxReadSeeker) Close() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	close(c.stopCh)
	started := c.started
	doneCh := c.doneCh
	c.mu.Unlock()

	if !started {
		// Serialize with any in-flight pre-worker Seek before closing fh.
		c.ioMu.Lock()
		c.mu.Lock()
		stillNotStarted := !c.started
		doneCh = c.doneCh
		c.mu.Unlock()
		if stillNotStarted {
			_ = c.fh.Close()
			c.ioMu.Unlock()
			return
		}
		c.ioMu.Unlock()
	}

	// Always bound the wait on doneCh so Close can never hang regardless of
	// goroutine scheduling if the worker is blocked in fh.Read/Seek. Idle and
	// local-disk workers finish and close fh in microseconds; stuck workers
	// still run defer fh.Close() as soon as the underlying call returns.
	select {
	case <-doneCh:
	case <-time.After(closeDrainWait):
	}
}
