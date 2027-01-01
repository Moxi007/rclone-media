package drive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/fs/rc"
	"github.com/rclone/rclone/lib/dircache"
	libpacer "github.com/rclone/rclone/lib/pacer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/drive/v3"
	"google.golang.org/api/option"
)

const testMemberHeader = "X-Test-Member"

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

type mockHandlerFunc func(w http.ResponseWriter, r *http.Request) bool

type mockHTTPRequest struct {
	member     string
	method     string
	path       string
	uploadType string
	status     int
}

type mockDriveAPI struct {
	t       *testing.T
	server  *httptest.Server
	mu      sync.Mutex
	handler map[string]mockHandlerFunc
	uploads map[string]int
	bytes   map[string]int64
	reqs    []mockHTTPRequest
	seq     atomic.Int64
}

func newMockDriveAPI(t *testing.T) *mockDriveAPI {
	t.Helper()
	api := &mockDriveAPI{
		t:       t,
		handler: make(map[string]mockHandlerFunc),
		uploads: make(map[string]int),
		bytes:   make(map[string]int64),
	}
	api.server = httptest.NewServer(http.HandlerFunc(api.serveHTTP))
	t.Cleanup(api.server.Close)
	return api
}

func (m *mockDriveAPI) setHandler(member string, fn mockHandlerFunc) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if fn == nil {
		delete(m.handler, member)
	} else {
		m.handler[member] = fn
	}
}

func (m *mockDriveAPI) getHandler(member string) mockHandlerFunc {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.handler[member]
}

func (m *mockDriveAPI) recordUpload(member string, size int64) {
	m.mu.Lock()
	m.uploads[member]++
	m.bytes[member] += size
	m.mu.Unlock()
}

func (m *mockDriveAPI) uploadCount(member string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.uploads[member]
}

func (m *mockDriveAPI) uploadedBytes(member string) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.bytes[member]
}

func (m *mockDriveAPI) requests() []mockHTTPRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]mockHTTPRequest(nil), m.reqs...)
}

func (m *mockDriveAPI) requestsFor(member string) []mockHTTPRequest {
	var out []mockHTTPRequest
	for _, req := range m.requests() {
		if req.member == member {
			out = append(out, req)
		}
	}
	return out
}

func (m *mockDriveAPI) requestCount(member string) int {
	return len(m.requestsFor(member))
}

func (m *mockDriveAPI) hasRequest(member, method, pathPrefix, uploadType string) bool {
	for _, req := range m.requestsFor(member) {
		if req.method == method && strings.HasPrefix(req.path, pathPrefix) && (uploadType == "" || req.uploadType == uploadType) {
			return true
		}
	}
	return false
}

type statusResponseWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusResponseWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusResponseWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(p)
}

func (m *mockDriveAPI) serveHTTP(w http.ResponseWriter, r *http.Request) {
	member := r.Header.Get(testMemberHeader)
	sw := &statusResponseWriter{ResponseWriter: w}
	h := m.getHandler(member)
	if h != nil && h(sw, r) {
		m.recordRequest(member, r, sw.status)
		return
	}
	switch {
	case strings.HasPrefix(r.URL.Path, "/upload-session/"):
		m.handleChunk(sw, r, member)
	case strings.HasPrefix(r.URL.Path, "/upload/drive/v3/files"):
		if r.URL.Query().Get("uploadType") == "resumable" {
			m.handleResumableInit(sw, r)
		} else {
			m.handleMultipart(sw, r, member)
		}
	default:
		http.NotFound(sw, r)
	}
	m.recordRequest(member, r, sw.status)
}

func (m *mockDriveAPI) recordRequest(member string, r *http.Request, status int) {
	if status == 0 {
		status = http.StatusOK
	}
	m.mu.Lock()
	m.reqs = append(m.reqs, mockHTTPRequest{
		member:     member,
		method:     r.Method,
		path:       r.URL.Path,
		uploadType: r.URL.Query().Get("uploadType"),
		status:     status,
	})
	m.mu.Unlock()
}

func (m *mockDriveAPI) handleResumableInit(w http.ResponseWriter, r *http.Request) {
	_, _ = io.Copy(io.Discard, r.Body)
	id := fmt.Sprintf("session-%d", m.seq.Add(1))
	w.Header().Set("Location", m.server.URL+"/upload-session/"+id)
	w.WriteHeader(http.StatusOK)
}

func parseContentRange(header string) (total, start, end int64) {
	total, start, end = -1, -1, -1
	header = strings.TrimSpace(header)
	if !strings.HasPrefix(header, "bytes ") {
		return
	}
	rest := strings.TrimPrefix(header, "bytes ")
	parts := strings.SplitN(rest, "/", 2)
	if len(parts) != 2 {
		return
	}
	rangePart := strings.TrimSpace(parts[0])
	if rangePart != "*" {
		if se := strings.SplitN(rangePart, "-", 2); len(se) == 2 {
			start, _ = strconv.ParseInt(se[0], 10, 64)
			end, _ = strconv.ParseInt(se[1], 10, 64)
		}
	}
	if totalPart := strings.TrimSpace(parts[1]); totalPart != "*" {
		total, _ = strconv.ParseInt(totalPart, 10, 64)
	}
	return total, start, end
}

func (m *mockDriveAPI) handleChunk(w http.ResponseWriter, r *http.Request, member string) {
	body, _ := io.ReadAll(r.Body)
	total, _, end := parseContentRange(r.Header.Get("Content-Range"))
	if total >= 0 && end+1 < total {
		w.WriteHeader(statusResumeIncomplete)
		return
	}
	size := total
	if size < 0 {
		size = int64(len(body))
	}
	m.recordUpload(member, size)
	writeDriveFileJSON(w, http.StatusOK, size)
}

func multipartFileSize(contentType string, body []byte) int64 {
	mediaType, params, err := mime.ParseMediaType(contentType)
	if err != nil || !strings.HasPrefix(mediaType, "multipart/") {
		return int64(len(body))
	}
	mr := multipart.NewReader(bytes.NewReader(body), params["boundary"])
	var size int64
	for {
		part, err := mr.NextPart()
		if err != nil {
			break
		}
		data, _ := io.ReadAll(part)
		if strings.HasPrefix(part.Header.Get("Content-Type"), "application/json") {
			continue
		}
		size = int64(len(data))
	}
	return size
}

func (m *mockDriveAPI) handleMultipart(w http.ResponseWriter, r *http.Request, member string) {
	body, _ := io.ReadAll(r.Body)
	size := multipartFileSize(r.Header.Get("Content-Type"), body)
	m.recordUpload(member, size)
	writeDriveFileJSON(w, http.StatusOK, size)
}

func writeDriveFileJSON(w http.ResponseWriter, status int, size int64) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"id":          "mock-file-id",
		"name":        "mock-file",
		"mimeType":    "application/octet-stream",
		"md5Checksum": "0123456789abcdef0123456789abcdef",
		"size":        strconv.FormatInt(size, 10),
	})
}

func writeGoogleError(w http.ResponseWriter, status int, reason, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, `{"error":{"code":%d,"message":%q,"errors":[{"domain":"usageLimits","reason":%q,"message":%q}]}}`,
		status, message, reason, message)
}

type headerRoundTripper struct {
	base   http.RoundTripper
	member string
}

func (t *headerRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	req.Header.Set(testMemberHeader, t.member)
	return t.base.RoundTrip(req)
}

func (m *mockDriveAPI) memberClient(name string) *http.Client {
	return &http.Client{Transport: &headerRoundTripper{base: m.server.Client().Transport, member: name}}
}

func (m *mockDriveAPI) memberService(t *testing.T, name string) *drive.Service {
	t.Helper()
	svc, err := drive.NewService(
		context.Background(),
		option.WithHTTPClient(m.memberClient(name)),
		option.WithEndpoint(m.server.URL+"/"),
	)
	require.NoError(t, err)
	return svc
}

func newTestPacer() *fs.Pacer {
	return fs.NewPacer(context.Background(), libpacer.NewDefault(libpacer.MinSleep(time.Microsecond), libpacer.MaxSleep(2*time.Millisecond)))
}

func defaultTestPoolOptions(ledgerPath string) Options {
	return Options{
		TeamDriveID:               "td1",
		WritePoolRemotes:          "m1,m2",
		WritePoolStrategy:         writePoolStrategyLeastUsed,
		WritePoolDailySoftLimit:   fs.SizeSuffix(1000),
		WritePoolCooldown:         fs.Duration(24 * time.Hour),
		WritePoolProbeInterval:    fs.Duration(30 * time.Minute),
		WritePoolRateLimitRetries: 3,
		WritePoolLedgerPath:       ledgerPath,
		UploadCutoff:              fs.SizeSuffix(minChunkSize),
		ChunkSize:                 fs.SizeSuffix(minChunkSize),
		V2DownloadMinSize:         fs.SizeSuffix(-1),
		PacerMinSleep:             fs.Duration(time.Microsecond),
		PacerBurst:                100,
	}
}

func newPoolTestFs(t *testing.T, api *mockDriveAPI, primaryName string, opt Options) *Fs {
	t.Helper()
	if primaryName == "" {
		primaryName = "gd"
	}
	client := api.memberClient(primaryName)
	svc, err := drive.NewService(
		context.Background(),
		option.WithHTTPClient(client),
		option.WithEndpoint(api.server.URL+"/"),
	)
	require.NoError(t, err)
	f := &Fs{
		name:          primaryName,
		opt:           opt,
		client:        client,
		svc:           svc,
		pacer:         newTestPacer(),
		permissionsMu: new(sync.Mutex),
		permissions:   make(map[string]*drive.Permission),
		uploadBaseURL: api.server.URL + "/upload/drive/v3/files",
		isTeamDrive:   opt.TeamDriveID != "",
	}
	f.rootFolderID = opt.TeamDriveID
	f.dirCache = dircache.New("", opt.TeamDriveID, f)
	return f
}

func testMemberSpec(api *mockDriveAPI, t *testing.T, name, fingerprint string) *writePoolMemberSpec {
	t.Helper()
	return &writePoolMemberSpec{
		name:        name,
		fingerprint: fingerprint,
		opt:         &Options{TeamDriveID: "td1"},
		client:      api.memberClient(name),
		svc:         api.memberService(t, name),
		pacer:       newTestPacer(),
	}
}

func staticLoader(f *Fs, specs map[string]*writePoolMemberSpec) writePoolMemberLoaderFunc {
	return func(_ context.Context, wp *writePool, name string) (*writePoolMemberSpec, error) {
		if spec, ok := specs[name]; ok {
			return spec, nil
		}
		if name == baseRemoteName(f.name) {
			return &writePoolMemberSpec{
				name:        name,
				isPrimary:   true,
				fingerprint: "fp-primary-" + name,
				opt:         &Options{TeamDriveID: wp.teamDriveID},
			}, nil
		}
		return nil, fmt.Errorf("unknown write pool member %q", name)
	}
}

func newTestPool(t *testing.T, api *mockDriveAPI, clock *fakeClock, f *Fs, loader writePoolMemberLoaderFunc, specs map[string]*writePoolMemberSpec) *writePool {
	t.Helper()
	if specs == nil {
		specs = make(map[string]*writePoolMemberSpec)
	}
	if loader == nil {
		loader = staticLoader(f, specs)
	}
	wp, err := newWritePoolWithHooks(context.Background(), f, func(wp *writePool) {
		if clock != nil {
			wp.nowFn = clock.Now
		}
		wp.memberLoader = loader
		wp.reloadConfigFn = func() error { return nil }
	})
	require.NoError(t, err)
	registerWritePool(wp)
	f.writePool = wp
	t.Cleanup(func() { unregisterWritePool(wp) })
	return wp
}

type testObjectInfo struct {
	f       *Fs
	remote  string
	size    int64
	modTime time.Time
}

func (i *testObjectInfo) Fs() fs.Info                                     { return i.f }
func (i *testObjectInfo) String() string                                  { return i.remote }
func (i *testObjectInfo) Remote() string                                  { return i.remote }
func (i *testObjectInfo) ModTime(context.Context) time.Time               { return i.modTime }
func (i *testObjectInfo) Size() int64                                     { return i.size }
func (i *testObjectInfo) Hash(context.Context, hash.Type) (string, error) { return "", nil }
func (i *testObjectInfo) Storable() bool                                  { return true }

func newTestObjectInfo(f *Fs, remote string, size int64) *testObjectInfo {
	return &testObjectInfo{
		f:       f,
		remote:  remote,
		size:    size,
		modTime: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
	}
}

func putTestData(ctx context.Context, f *Fs, remote string, data []byte) (fs.Object, error) {
	return f.PutUnchecked(ctx, bytes.NewReader(data), newTestObjectInfo(f, remote, int64(len(data))))
}

type singlePassReader struct {
	r      *bytes.Reader
	eof    atomic.Bool
	reread atomic.Bool
}

func newSinglePassReader(data []byte) *singlePassReader {
	return &singlePassReader{r: bytes.NewReader(data)}
}

func (r *singlePassReader) Read(p []byte) (int, error) {
	if r.eof.Load() {
		r.reread.Store(true)
		return 0, errors.New("reader read after EOF")
	}
	n, err := r.r.Read(p)
	if errors.Is(err, io.EOF) {
		r.eof.Store(true)
	}
	return n, err
}

func findMemberStatus(t *testing.T, status writePoolStatus, name string) writePoolMemberStatus {
	t.Helper()
	for _, m := range status.Members {
		if m.Name == name {
			return m
		}
	}
	t.Fatalf("member %q not found in status", name)
	return writePoolMemberStatus{}
}

func findDrainingStatus(t *testing.T, status writePoolStatus, name string) writePoolMemberStatus {
	t.Helper()
	for _, m := range status.Draining {
		if m.Name == name {
			return m
		}
	}
	t.Fatalf("draining member %q not found in status", name)
	return writePoolMemberStatus{}
}

func TestWritePoolValidation(t *testing.T) {
	t.Run("primary requires team_drive", func(t *testing.T) {
		api := newMockDriveAPI(t)
		opt := defaultTestPoolOptions("off")
		opt.TeamDriveID = ""
		opt.WritePoolRemotes = "m1"
		f := newPoolTestFs(t, api, "gd", opt)
		_, err := newWritePoolWithHooks(context.Background(), f, func(wp *writePool) {
			wp.reloadConfigFn = func() error { return nil }
			wp.memberLoader = func(context.Context, *writePool, string) (*writePoolMemberSpec, error) {
				t.Fatal("member loader must not be called when primary validation fails")
				return nil, nil
			}
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "team_drive")
	})

	t.Run("invalid strategy", func(t *testing.T) {
		api := newMockDriveAPI(t)
		opt := defaultTestPoolOptions("off")
		opt.WritePoolRemotes = "m1"
		opt.WritePoolStrategy = "random"
		f := newPoolTestFs(t, api, "gd", opt)
		_, err := newWritePoolWithHooks(context.Background(), f, func(wp *writePool) {
			wp.reloadConfigFn = func() error { return nil }
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "write_pool_strategy")
	})

	t.Run("default loader validates remote consistency", func(t *testing.T) {
		sections := map[string]map[string]string{
			"mismatch": {"type": "drive", "team_drive": "td2", "scope": "drive"},
			"missing":  {"type": "drive", "scope": "drive"},
			"local1":   {"type": "local"},
		}
		oldGet := fs.ConfigFileGet
		fs.ConfigFileGet = func(section, key string) (string, bool) {
			if sec, ok := sections[section]; ok {
				if value, ok := sec[key]; ok && value != "" {
					return value, true
				}
			}
			return "", false
		}
		t.Cleanup(func() { fs.ConfigFileGet = oldGet })

		cases := []struct {
			member  string
			wantErr string
		}{
			{member: "mismatch", wantErr: "does not match"},
			{member: "missing", wantErr: "team_drive"},
			{member: "local1", wantErr: "want \"drive\""},
		}
		for _, tc := range cases {
			api := newMockDriveAPI(t)
			opt := defaultTestPoolOptions("off")
			opt.WritePoolRemotes = tc.member
			f := newPoolTestFs(t, api, "gd", opt)
			_, err := newWritePoolWithHooks(context.Background(), f, func(wp *writePool) {
				wp.reloadConfigFn = func() error { return nil }
			})
			require.Error(t, err, tc.member)
			assert.Contains(t, err.Error(), tc.wantErr, tc.member)
		}
	})

	t.Run("parse remotes dedupes and trims", func(t *testing.T) {
		names, err := parseWritePoolRemotes(" gd , gd2 ,, gd , m3 ")
		require.NoError(t, err)
		assert.Equal(t, []string{"gd", "gd2", "m3"}, names)
	})

	t.Run("ledger path resolution", func(t *testing.T) {
		assert.Equal(t, "", resolveWritePoolLedgerPath("gd", "off"))
		assert.Equal(t, "/tmp/custom.json", resolveWritePoolLedgerPath("gd", "/tmp/custom.json"))
		defaultPath := resolveWritePoolLedgerPath("my remote{x}", "")
		assert.Equal(t, filepath.Join(config.GetCacheDir(), "drive-writepool", "my_remote.json"), defaultPath)
	})

	t.Run("fingerprint covers credentials", func(t *testing.T) {
		opt := &Options{TeamDriveID: "td1", Scope: "drive", DisableHTTP2: true}
		base := configmap.Simple{
			config.ConfigClientID:     "id-1",
			config.ConfigClientSecret: "secret-1",
			config.ConfigToken:        `{"access_token":"a"}`,
		}
		other := configmap.Simple{}
		for k, v := range base {
			other[k] = v
		}
		fp1 := writePoolMemberFingerprint(base, opt)
		fp2 := writePoolMemberFingerprint(other, opt)
		assert.Equal(t, fp1, fp2)
		other[config.ConfigToken] = `{"access_token":"b"}`
		fp3 := writePoolMemberFingerprint(other, opt)
		assert.NotEqual(t, fp1, fp3)
		other[config.ConfigClientSecret] = "secret-2"
		fp4 := writePoolMemberFingerprint(other, opt)
		assert.NotEqual(t, fp3, fp4)
		assert.Len(t, fp1, 64)
	})
}

func TestWritePoolSchedulingLeastUsed(t *testing.T) {
	api := newMockDriveAPI(t)
	clock := newFakeClock()
	opt := defaultTestPoolOptions("off")
	opt.WritePoolRemotes = "m1,m2,m3"
	opt.WritePoolStrategy = writePoolStrategyLeastUsed
	opt.WritePoolDailySoftLimit = fs.SizeSuffix(1000)
	f := newPoolTestFs(t, api, "gd", opt)
	specs := map[string]*writePoolMemberSpec{
		"m1": testMemberSpec(api, t, "m1", "fp-m1"),
		"m2": testMemberSpec(api, t, "m2", "fp-m2"),
		"m3": testMemberSpec(api, t, "m3", "fp-m3"),
	}
	wp := newTestPool(t, api, clock, f, nil, specs)

	acquire := func(size int64) (*writeLease, string) {
		_, lease, err := wp.acquireWriteLease(context.Background(), size)
		require.NoError(t, err)
		require.NotNil(t, lease)
		return lease, lease.member.name
	}

	// In-flight reservations spread concurrent uploads and never pile up.
	l1, name := acquire(400)
	assert.Equal(t, "m1", name)
	l2, name := acquire(400)
	assert.Equal(t, "m2", name)
	l3, name := acquire(400)
	assert.Equal(t, "m3", name)
	l4, name := acquire(400)
	assert.Equal(t, "m1", name, "tie on effective bytes and in-flight count falls back to config order")
	l1.Complete(400, nil)
	l2.Complete(50, nil)
	l3.Complete(50, nil)
	l4.Complete(50, nil)

	status := wp.status()
	assert.Equal(t, int64(450), findMemberStatus(t, status, "m1").Uploaded24hBytes)
	assert.Equal(t, int64(50), findMemberStatus(t, status, "m2").Uploaded24hBytes)
	assert.Equal(t, int64(50), findMemberStatus(t, status, "m3").Uploaded24hBytes)
	assert.Equal(t, 0, findMemberStatus(t, status, "m1").InFlight)

	// Least used picks m2 (tie with m3 resolved by config order).
	l5, name := acquire(10)
	assert.Equal(t, "m2", name)

	// An error without a tripped lease releases the reservation without cooldown.
	l5.Complete(0, errors.New("transient failure"))
	status = wp.status()
	m2 := findMemberStatus(t, status, "m2")
	assert.Equal(t, 0, m2.InFlight)
	assert.Equal(t, int64(0), m2.InFlightBytes)
	assert.Equal(t, "healthy", m2.State)

	// Above soft limit fallback picks the member with the smallest effective bytes.
	candidates := []writePoolCandidate{
		{member: &writePoolMember{name: "a"}, effective: 1200, inFlight: 0},
		{member: &writePoolMember{name: "b"}, effective: 1100, inFlight: 2},
		{member: &writePoolMember{name: "c"}, effective: 1100, inFlight: 1},
	}
	chosen := selectWritePoolCandidate(writePoolStrategyLeastUsed, 1000, candidates)
	require.NotNil(t, chosen)
	assert.Equal(t, "c", chosen.name)
}

func TestWritePoolSchedulingConcurrentReservations(t *testing.T) {
	api := newMockDriveAPI(t)
	clock := newFakeClock()
	opt := defaultTestPoolOptions("off")
	opt.WritePoolRemotes = "m1,m2,m3"
	opt.WritePoolStrategy = writePoolStrategyLeastUsed
	opt.WritePoolDailySoftLimit = fs.SizeSuffix(1 << 40)
	f := newPoolTestFs(t, api, "gd", opt)
	specs := map[string]*writePoolMemberSpec{
		"m1": testMemberSpec(api, t, "m1", "fp-m1"),
		"m2": testMemberSpec(api, t, "m2", "fp-m2"),
		"m3": testMemberSpec(api, t, "m3", "fp-m3"),
	}
	wp := newTestPool(t, api, clock, f, nil, specs)

	const workers = 30
	var wg sync.WaitGroup
	leases := make(chan *writeLease, workers)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, lease, err := wp.acquireWriteLease(context.Background(), 100)
			if !assert.NoError(t, err) || !assert.NotNil(t, lease) {
				return
			}
			leases <- lease
		}()
	}
	wg.Wait()
	close(leases)

	counts := make(map[string]int)
	var all []*writeLease
	for lease := range leases {
		counts[lease.member.name]++
		all = append(all, lease)
	}
	require.Len(t, all, workers)
	assert.Equal(t, workers/3, counts["m1"])
	assert.Equal(t, workers/3, counts["m2"])
	assert.Equal(t, workers/3, counts["m3"])
	for _, lease := range all {
		lease.Complete(100, nil)
	}
	status := wp.status()
	for _, m := range status.Members {
		assert.Equal(t, 0, m.InFlight)
		assert.Equal(t, int64(0), m.InFlightBytes)
		assert.Equal(t, int64(workers/3*100), m.Uploaded24hBytes)
	}
}

func TestWritePoolSchedulingFillThenNext(t *testing.T) {
	api := newMockDriveAPI(t)
	clock := newFakeClock()
	opt := defaultTestPoolOptions("off")
	opt.WritePoolRemotes = "m1,m2"
	opt.WritePoolStrategy = writePoolStrategyFillThenNext
	opt.WritePoolDailySoftLimit = fs.SizeSuffix(1000)
	f := newPoolTestFs(t, api, "gd", opt)
	specs := map[string]*writePoolMemberSpec{
		"m1": testMemberSpec(api, t, "m1", "fp-m1"),
		"m2": testMemberSpec(api, t, "m2", "fp-m2"),
	}
	wp := newTestPool(t, api, clock, f, nil, specs)

	acquire := func(size int64) (*writeLease, string) {
		_, lease, err := wp.acquireWriteLease(context.Background(), size)
		require.NoError(t, err)
		return lease, lease.member.name
	}

	// Seed m1 with 600 bytes.
	l, name := acquire(0)
	require.Equal(t, "m1", name)
	l.Complete(600, nil)

	// 600 + 500 reserved reaches 1100 effective: still picked first because
	// selection checks effective before adding this lease.
	l1, name := acquire(500)
	assert.Equal(t, "m1", name)
	// Now m1 effective is 1100 >= soft limit so fill_then_next moves to m2.
	l2, name := acquire(100)
	assert.Equal(t, "m2", name)
	l1.Complete(500, nil)
	l2.Complete(100, nil)

	// m2 still below soft limit (100 < 1000) so it keeps receiving uploads.
	l3, name := acquire(10)
	assert.Equal(t, "m2", name)
	l3.Complete(900, nil)

	// Both at or above the limit: pick the one with the smallest effective bytes.
	l4, name := acquire(0)
	assert.Equal(t, "m2", name)
	l4.Complete(0, nil)
}

func TestWritePoolDisabledUploadUsesPrimary(t *testing.T) {
	api := newMockDriveAPI(t)
	opt := defaultTestPoolOptions("off")
	opt.WritePoolRemotes = ""
	f := newPoolTestFs(t, api, "gd", opt)
	// No pool: acquireWriteLease returns nil and uploads use the primary path.
	target, lease, err := f.acquireWriteLease(context.Background(), 10)
	require.NoError(t, err)
	assert.Nil(t, target)
	assert.Nil(t, lease)

	small := bytes.Repeat([]byte("s"), 128)
	obj, err := putTestData(context.Background(), f, "small.txt", small)
	require.NoError(t, err)
	require.NotNil(t, obj)
	assert.True(t, api.hasRequest("gd", http.MethodPost, "/upload/drive/v3/files", "multipart"))
	assert.Equal(t, 1, api.uploadCount("gd"))

	large := bytes.Repeat([]byte("l"), int(minChunkSize)+512)
	obj, err = putTestData(context.Background(), f, "large.bin", large)
	require.NoError(t, err)
	require.NotNil(t, obj)
	assert.True(t, api.hasRequest("gd", http.MethodPost, "/upload/drive/v3/files", "resumable"))
	assert.Equal(t, int64(len(small)+len(large)), api.uploadedBytes("gd"))
	assert.Equal(t, 2, api.uploadCount("gd"))
}

func TestWritePoolUploadLimitExceededSwitch(t *testing.T) {
	t.Run("small upload switches member with fresh reader", func(t *testing.T) {
		api := newMockDriveAPI(t)
		clock := newFakeClock()
		opt := defaultTestPoolOptions(filepath.Join(t.TempDir(), "ledger.json"))
		opt.WritePoolRemotes = "m1,m2"
		f := newPoolTestFs(t, api, "gd", opt)
		specs := map[string]*writePoolMemberSpec{
			"m1": testMemberSpec(api, t, "m1", "fp-m1"),
			"m2": testMemberSpec(api, t, "m2", "fp-m2"),
		}
		wp := newTestPool(t, api, clock, f, nil, specs)

		var m1Calls atomic.Int32
		api.setHandler("m1", func(w http.ResponseWriter, r *http.Request) bool {
			_, _ = io.Copy(io.Discard, r.Body)
			m1Calls.Add(1)
			writeGoogleError(w, http.StatusForbidden, "uploadLimitExceeded", "The user's Drive storage quota has been exceeded.")
			return true
		})

		data := bytes.Repeat([]byte("x"), 64)
		reader := newSinglePassReader(data)
		_, err := f.PutUnchecked(context.Background(), reader, newTestObjectInfo(f, "file.txt", int64(len(data))))
		require.Error(t, err)
		assert.True(t, fserrors.IsRetryError(err), "quota trip should return a retry error")
		assert.False(t, fserrors.IsFatalError(err))
		assert.Contains(t, err.Error(), `"m1"`)
		assert.Contains(t, err.Error(), "upload quota")
		assert.Equal(t, int32(1), m1Calls.Load(), "tripped member must not be retried with the same reader")
		assert.False(t, reader.reread.Load(), "failed upload must not reread the consumed io.Reader")
		assert.Equal(t, 1, api.requestCount("m1"))
		assert.Equal(t, 0, api.uploadCount("m1"))

		status := wp.status()
		m1 := findMemberStatus(t, status, "m1")
		assert.Equal(t, "cooldown", m1.State)
		assert.True(t, m1.Enabled)
		assert.NotEmpty(t, m1.BlockedAt)
		assert.NotEmpty(t, m1.CooldownUntil)
		assert.Equal(t, int64(24*60*60), m1.CooldownRemainingSeconds)
		assert.Contains(t, m1.LastError, "uploadLimitExceeded")
		assert.Equal(t, 0, m1.InFlight)
		assert.Equal(t, "healthy", findMemberStatus(t, status, "m2").State)

		// Upper layer retries with a fresh reader: the next healthy member is used.
		obj, err := putTestData(context.Background(), f, "file.txt", data)
		require.NoError(t, err)
		require.NotNil(t, obj)
		assert.Equal(t, 1, api.uploadCount("m2"))
		assert.Equal(t, int64(len(data)), api.uploadedBytes("m2"))
		assert.Equal(t, int32(1), m1Calls.Load())
		status = wp.status()
		assert.Equal(t, int64(len(data)), findMemberStatus(t, status, "m2").Uploaded24hBytes)
		assert.Equal(t, "cooldown", findMemberStatus(t, status, "m1").State)
	})

	t.Run("chunked upload switches member with fresh reader", func(t *testing.T) {
		api := newMockDriveAPI(t)
		clock := newFakeClock()
		opt := defaultTestPoolOptions("off")
		opt.WritePoolRemotes = "m1,m2"
		f := newPoolTestFs(t, api, "gd", opt)
		specs := map[string]*writePoolMemberSpec{
			"m1": testMemberSpec(api, t, "m1", "fp-m1"),
			"m2": testMemberSpec(api, t, "m2", "fp-m2"),
		}
		wp := newTestPool(t, api, clock, f, nil, specs)

		var m1Chunks atomic.Int32
		api.setHandler("m1", func(w http.ResponseWriter, r *http.Request) bool {
			if !strings.HasPrefix(r.URL.Path, "/upload-session/") {
				return false
			}
			_, _ = io.Copy(io.Discard, r.Body)
			m1Chunks.Add(1)
			writeGoogleError(w, http.StatusForbidden, "uploadLimitExceeded", "The user's Drive storage quota has been exceeded.")
			return true
		})

		data := bytes.Repeat([]byte("c"), int(minChunkSize)+512)
		reader := newSinglePassReader(data)
		_, err := f.PutUnchecked(context.Background(), reader, newTestObjectInfo(f, "big.bin", int64(len(data))))
		require.Error(t, err)
		assert.True(t, fserrors.IsRetryError(err))
		assert.Equal(t, int32(1), m1Chunks.Load(), "chunk upload must stop on the tripped member")
		assert.False(t, reader.reread.Load())
		assert.Equal(t, "cooldown", findMemberStatus(t, wp.status(), "m1").State)

		obj, err := putTestData(context.Background(), f, "big.bin", data)
		require.NoError(t, err)
		require.NotNil(t, obj)
		assert.Equal(t, 1, api.uploadCount("m2"))
		assert.Equal(t, int64(len(data)), api.uploadedBytes("m2"))
		assert.Equal(t, int64(len(data)), findMemberStatus(t, wp.status(), "m2").Uploaded24hBytes)
	})
}

func TestWritePoolUserRateLimitExceeded(t *testing.T) {
	t.Run("transient hits retry with pacer and reset on chunk success", func(t *testing.T) {
		api := newMockDriveAPI(t)
		clock := newFakeClock()
		opt := defaultTestPoolOptions("off")
		opt.WritePoolRemotes = "m1"
		opt.WritePoolRateLimitRetries = 3
		f := newPoolTestFs(t, api, "gd", opt)
		specs := map[string]*writePoolMemberSpec{
			"m1": testMemberSpec(api, t, "m1", "fp-m1"),
		}
		wp := newTestPool(t, api, clock, f, nil, specs)

		var mu sync.Mutex
		attempts := make(map[string]int)
		var errorsServed atomic.Int32
		api.setHandler("m1", func(w http.ResponseWriter, r *http.Request) bool {
			if !strings.HasPrefix(r.URL.Path, "/upload-session/") {
				return false
			}
			_, _ = io.Copy(io.Discard, r.Body)
			cr := r.Header.Get("Content-Range")
			mu.Lock()
			attempts[cr]++
			n := attempts[cr]
			mu.Unlock()
			if n <= 2 {
				errorsServed.Add(1)
				writeGoogleError(w, http.StatusForbidden, "userRateLimitExceeded", "User rate limit exceeded.")
				return true
			}
			return false
		})

		data := bytes.Repeat([]byte("u"), int(minChunkSize)+512)
		obj, err := putTestData(context.Background(), f, "rate.bin", data)
		require.NoError(t, err)
		require.NotNil(t, obj)
		assert.Equal(t, int32(4), errorsServed.Load(), "each chunk had two transient hits")
		status := wp.status()
		m1 := findMemberStatus(t, status, "m1")
		assert.Equal(t, "healthy", m1.State)
		assert.Empty(t, m1.CooldownUntil)
		assert.Empty(t, m1.LastError)
		assert.Equal(t, int64(len(data)), m1.Uploaded24hBytes)
		assert.Equal(t, 1, api.uploadCount("m1"))
	})

	t.Run("consecutive hits trip cooldown and switch on retry", func(t *testing.T) {
		api := newMockDriveAPI(t)
		clock := newFakeClock()
		opt := defaultTestPoolOptions("off")
		opt.WritePoolRemotes = "m1,m2"
		opt.WritePoolRateLimitRetries = 3
		f := newPoolTestFs(t, api, "gd", opt)
		specs := map[string]*writePoolMemberSpec{
			"m1": testMemberSpec(api, t, "m1", "fp-m1"),
			"m2": testMemberSpec(api, t, "m2", "fp-m2"),
		}
		wp := newTestPool(t, api, clock, f, nil, specs)

		var m1Chunks atomic.Int32
		api.setHandler("m1", func(w http.ResponseWriter, r *http.Request) bool {
			if !strings.HasPrefix(r.URL.Path, "/upload-session/") {
				return false
			}
			_, _ = io.Copy(io.Discard, r.Body)
			m1Chunks.Add(1)
			writeGoogleError(w, http.StatusForbidden, "userRateLimitExceeded", "User rate limit exceeded.")
			return true
		})

		data := bytes.Repeat([]byte("v"), int(minChunkSize)+512)
		_, err := putTestData(context.Background(), f, "trip.bin", data)
		require.Error(t, err)
		assert.True(t, fserrors.IsRetryError(err))
		assert.Equal(t, int32(3), m1Chunks.Load(), "must stop exactly at the retry threshold")
		m1 := findMemberStatus(t, wp.status(), "m1")
		assert.Equal(t, "cooldown", m1.State)
		assert.Contains(t, m1.LastError, "userRateLimitExceeded")

		obj, err := putTestData(context.Background(), f, "trip.bin", data)
		require.NoError(t, err)
		require.NotNil(t, obj)
		assert.Equal(t, 1, api.uploadCount("m2"))
		assert.Equal(t, int32(3), m1Chunks.Load())
	})

	t.Run("usage at soft limit trips immediately", func(t *testing.T) {
		api := newMockDriveAPI(t)
		clock := newFakeClock()
		opt := defaultTestPoolOptions("off")
		opt.WritePoolRemotes = "m1"
		opt.WritePoolDailySoftLimit = fs.SizeSuffix(1000)
		opt.WritePoolRateLimitRetries = 3
		f := newPoolTestFs(t, api, "gd", opt)
		specs := map[string]*writePoolMemberSpec{
			"m1": testMemberSpec(api, t, "m1", "fp-m1"),
		}
		wp := newTestPool(t, api, clock, f, nil, specs)

		// Seed m1's rolling ledger at the soft limit.
		_, lease, err := wp.acquireWriteLease(context.Background(), 0)
		require.NoError(t, err)
		lease.Complete(1000, nil)

		var m1Chunks atomic.Int32
		api.setHandler("m1", func(w http.ResponseWriter, r *http.Request) bool {
			if !strings.HasPrefix(r.URL.Path, "/upload-session/") {
				return false
			}
			_, _ = io.Copy(io.Discard, r.Body)
			m1Chunks.Add(1)
			writeGoogleError(w, http.StatusForbidden, "userRateLimitExceeded", "User rate limit exceeded.")
			return true
		})

		data := bytes.Repeat([]byte("w"), int(minChunkSize)+512)
		_, err = putTestData(context.Background(), f, "soft.bin", data)
		require.Error(t, err)
		assert.True(t, fserrors.IsRetryError(err))
		assert.Equal(t, int32(1), m1Chunks.Load(), "member already at soft limit must trip on the first hit")
		assert.Equal(t, "cooldown", findMemberStatus(t, wp.status(), "m1").State)
	})
}

func TestWritePoolTransientRateLimitAnd503DoNotCoolDown(t *testing.T) {
	t.Run("rateLimitExceeded retries and never cools down", func(t *testing.T) {
		api := newMockDriveAPI(t)
		clock := newFakeClock()
		opt := defaultTestPoolOptions("off")
		opt.WritePoolRemotes = "m1"
		// Existing drive shouldRetry treats rateLimitExceeded with
		// StopOnUploadLimit + "User rate limit exceeded." as fatal. The write
		// pool must keep retrying transient rate limits instead.
		opt.StopOnUploadLimit = true
		f := newPoolTestFs(t, api, "gd", opt)
		specs := map[string]*writePoolMemberSpec{
			"m1": testMemberSpec(api, t, "m1", "fp-m1"),
		}
		wp := newTestPool(t, api, clock, f, nil, specs)

		var chunkCalls atomic.Int32
		api.setHandler("m1", func(w http.ResponseWriter, r *http.Request) bool {
			if !strings.HasPrefix(r.URL.Path, "/upload-session/") {
				return false
			}
			_, _ = io.Copy(io.Discard, r.Body)
			if chunkCalls.Add(1) == 1 {
				writeGoogleError(w, http.StatusForbidden, "rateLimitExceeded", "User rate limit exceeded.")
				return true
			}
			return false
		})

		data := bytes.Repeat([]byte("r"), int(minChunkSize)+512)
		obj, err := putTestData(context.Background(), f, "transient.bin", data)
		require.NoError(t, err)
		require.NotNil(t, obj)
		assert.Equal(t, int32(3), chunkCalls.Load(), "one failed attempt plus two chunk requests")
		m1 := findMemberStatus(t, wp.status(), "m1")
		assert.Equal(t, "healthy", m1.State)
		assert.Empty(t, m1.CooldownUntil)
		assert.Equal(t, int64(len(data)), m1.Uploaded24hBytes)
	})

	t.Run("503 retries and never cools down", func(t *testing.T) {
		api := newMockDriveAPI(t)
		clock := newFakeClock()
		opt := defaultTestPoolOptions("off")
		opt.WritePoolRemotes = "m1"
		f := newPoolTestFs(t, api, "gd", opt)
		specs := map[string]*writePoolMemberSpec{
			"m1": testMemberSpec(api, t, "m1", "fp-m1"),
		}
		wp := newTestPool(t, api, clock, f, nil, specs)

		var initCalls atomic.Int32
		api.setHandler("m1", func(w http.ResponseWriter, r *http.Request) bool {
			if !strings.HasPrefix(r.URL.Path, "/upload/drive/v3/files") || r.URL.Query().Get("uploadType") != "resumable" {
				return false
			}
			_, _ = io.Copy(io.Discard, r.Body)
			if initCalls.Add(1) == 1 {
				writeGoogleError(w, http.StatusServiceUnavailable, "", "Service Unavailable")
				return true
			}
			return false
		})

		data := bytes.Repeat([]byte("5"), int(minChunkSize)+512)
		obj, err := putTestData(context.Background(), f, "busy.bin", data)
		require.NoError(t, err)
		require.NotNil(t, obj)
		assert.Equal(t, int32(2), initCalls.Load())
		m1 := findMemberStatus(t, wp.status(), "m1")
		assert.Equal(t, "healthy", m1.State)
		assert.Empty(t, m1.CooldownUntil)
		assert.Equal(t, int64(len(data)), m1.Uploaded24hBytes)
	})
}

func TestWritePoolUpdateRoutesThroughPool(t *testing.T) {
	t.Run("small update switches member after quota trip", func(t *testing.T) {
		api := newMockDriveAPI(t)
		clock := newFakeClock()
		opt := defaultTestPoolOptions("off")
		opt.WritePoolRemotes = "m1,m2"
		f := newPoolTestFs(t, api, "gd", opt)
		specs := map[string]*writePoolMemberSpec{
			"m1": testMemberSpec(api, t, "m1", "fp-m1"),
			"m2": testMemberSpec(api, t, "m2", "fp-m2"),
		}
		wp := newTestPool(t, api, clock, f, nil, specs)

		var m1Calls atomic.Int32
		api.setHandler("m1", func(w http.ResponseWriter, r *http.Request) bool {
			_, _ = io.Copy(io.Discard, r.Body)
			m1Calls.Add(1)
			writeGoogleError(w, http.StatusForbidden, "uploadLimitExceeded", "The user's Drive storage quota has been exceeded.")
			return true
		})

		obj := &Object{baseObject: baseObject{
			fs:           f,
			remote:       "existing.txt",
			id:           "existing-file-id",
			mimeType:     "application/octet-stream",
			modifiedDate: time.Now().Format(timeFormatOut),
		}}
		data := bytes.Repeat([]byte("e"), 96)
		reader := newSinglePassReader(data)
		err := obj.Update(context.Background(), reader, newTestObjectInfo(f, "existing.txt", int64(len(data))))
		require.Error(t, err)
		assert.True(t, fserrors.IsRetryError(err))
		assert.Contains(t, err.Error(), `"m1"`)
		assert.Equal(t, int32(1), m1Calls.Load())
		assert.False(t, reader.reread.Load())
		assert.Equal(t, "cooldown", findMemberStatus(t, wp.status(), "m1").State)

		err = obj.Update(context.Background(), bytes.NewReader(data), newTestObjectInfo(f, "existing.txt", int64(len(data))))
		require.NoError(t, err)
		assert.Equal(t, 1, api.uploadCount("m2"))
		assert.Equal(t, int64(len(data)), api.uploadedBytes("m2"))
		assert.True(t, api.hasRequest("m2", http.MethodPatch, "/upload/drive/v3/files/existing-file-id", "multipart"))
		assert.Equal(t, int64(len(data)), findMemberStatus(t, wp.status(), "m2").Uploaded24hBytes)
	})

	t.Run("large update uses resumable chunked upload on member", func(t *testing.T) {
		api := newMockDriveAPI(t)
		clock := newFakeClock()
		opt := defaultTestPoolOptions("off")
		opt.WritePoolRemotes = "m1"
		f := newPoolTestFs(t, api, "gd", opt)
		specs := map[string]*writePoolMemberSpec{
			"m1": testMemberSpec(api, t, "m1", "fp-m1"),
		}
		wp := newTestPool(t, api, clock, f, nil, specs)

		obj := &Object{baseObject: baseObject{
			fs:           f,
			remote:       "existing-big.bin",
			id:           "existing-big-id",
			mimeType:     "application/octet-stream",
			modifiedDate: time.Now().Format(timeFormatOut),
		}}
		data := bytes.Repeat([]byte("L"), int(minChunkSize)+768)
		err := obj.Update(context.Background(), bytes.NewReader(data), newTestObjectInfo(f, "existing-big.bin", int64(len(data))))
		require.NoError(t, err)
		assert.True(t, api.hasRequest("m1", http.MethodPatch, "/upload/drive/v3/files/existing-big-id", "resumable"))
		assert.Equal(t, 1, api.uploadCount("m1"))
		assert.Equal(t, int64(len(data)), api.uploadedBytes("m1"))
		assert.Equal(t, int64(len(data)), findMemberStatus(t, wp.status(), "m1").Uploaded24hBytes)
	})
}

func TestWritePoolLedgerPersistenceAndRollingWindow(t *testing.T) {
	ledgerPath := filepath.Join(t.TempDir(), "sub", "ledger.json")
	api := newMockDriveAPI(t)
	clock := newFakeClock()
	opt := defaultTestPoolOptions(ledgerPath)
	opt.WritePoolRemotes = "m1,m2"
	opt.WritePoolDailySoftLimit = fs.SizeSuffix(100000)
	f := newPoolTestFs(t, api, "gd", opt)
	newSpecs := func() map[string]*writePoolMemberSpec {
		return map[string]*writePoolMemberSpec{
			"m1": testMemberSpec(api, t, "m1", "fp-m1"),
			"m2": testMemberSpec(api, t, "m2", "fp-m2"),
		}
	}
	wp1 := newTestPool(t, api, clock, f, nil, newSpecs())

	// Successful upload records bytes into the ledger.
	data := bytes.Repeat([]byte("p"), 120)
	_, err := putTestData(context.Background(), f, "persist.txt", data)
	require.NoError(t, err)
	status := wp1.status()
	assert.Equal(t, int64(120), findMemberStatus(t, status, "m1").Uploaded24hBytes)
	require.Equal(t, "healthy", findMemberStatus(t, status, "m1").State)

	// Put m2 into cooldown with an actual quota error.
	api.setHandler("m2", func(w http.ResponseWriter, r *http.Request) bool {
		_, _ = io.Copy(io.Discard, r.Body)
		writeGoogleError(w, http.StatusForbidden, "uploadLimitExceeded", "quota exceeded")
		return true
	})
	_, err = putTestData(context.Background(), f, "persist2.txt", data)
	require.Error(t, err)
	require.True(t, fserrors.IsRetryError(err))
	status = wp1.status()
	m2Before := findMemberStatus(t, status, "m2")
	require.Equal(t, "cooldown", m2Before.State)
	require.NotEmpty(t, m2Before.CooldownUntil)

	require.NoError(t, wp1.setEnabled("m1", false))

	info, err := os.Stat(ledgerPath)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	raw, err := os.ReadFile(ledgerPath)
	require.NoError(t, err)
	var persisted writePoolLedgerFile
	require.NoError(t, json.Unmarshal(raw, &persisted))
	require.NotNil(t, persisted.Members["m1"])
	assert.Equal(t, int64(120), entriesBytes(persisted.Members["m1"].Entries))
	assert.LessOrEqual(t, len(persisted.Members["m1"].Entries), writePoolLedgerMaxItems)
	assert.True(t, persisted.Members["m1"].Disabled)
	require.NotNil(t, persisted.Members["m2"])
	assert.True(t, persisted.Members["m2"].Disabled == false)
	assert.False(t, persisted.Members["m2"].CooldownUntil.IsZero())

	// Rebuild the pool from the persisted ledger: bytes, cooldown and disabled state return.
	wp2 := newTestPool(t, api, clock, f, nil, newSpecs())
	restored := wp2.status()
	m1 := findMemberStatus(t, restored, "m1")
	assert.Equal(t, "disabled", m1.State)
	assert.False(t, m1.Enabled)
	assert.Equal(t, int64(120), m1.Uploaded24hBytes)
	m2 := findMemberStatus(t, restored, "m2")
	assert.Equal(t, "cooldown", m2.State)
	assert.Equal(t, m2Before.BlockedAt, m2.BlockedAt)
	assert.Equal(t, m2Before.CooldownUntil, m2.CooldownUntil)
	assert.Equal(t, m2Before.LastError, m2.LastError)

	// Advance beyond the rolling 24 hour window: bytes roll off and cooldown expires.
	clock.Advance(24*time.Hour + time.Minute)
	rolled := wp2.status()
	m1 = findMemberStatus(t, rolled, "m1")
	assert.Equal(t, int64(0), m1.Uploaded24hBytes)
	assert.Equal(t, "disabled", m1.State)
	m2 = findMemberStatus(t, rolled, "m2")
	assert.Equal(t, "healthy", m2.State)
	assert.Empty(t, m2.CooldownUntil)
	assert.Empty(t, m2.BlockedAt)
	assert.Empty(t, m2.LastError)
	assert.Equal(t, int64(0), m2.CooldownRemainingSeconds)
}

func TestWritePoolProbeAndRecovery(t *testing.T) {
	t.Run("probe success restores healthy member", func(t *testing.T) {
		api := newMockDriveAPI(t)
		clock := newFakeClock()
		opt := defaultTestPoolOptions("off")
		opt.WritePoolRemotes = "m1,m2"
		opt.WritePoolCooldown = fs.Duration(24 * time.Hour)
		opt.WritePoolProbeInterval = fs.Duration(10 * time.Minute)
		f := newPoolTestFs(t, api, "gd", opt)
		specs := map[string]*writePoolMemberSpec{
			"m1": testMemberSpec(api, t, "m1", "fp-m1"),
			"m2": testMemberSpec(api, t, "m2", "fp-m2"),
		}
		wp := newTestPool(t, api, clock, f, nil, specs)

		failBoth := func(w http.ResponseWriter, r *http.Request) bool {
			_, _ = io.Copy(io.Discard, r.Body)
			writeGoogleError(w, http.StatusForbidden, "uploadLimitExceeded", "quota exceeded")
			return true
		}
		api.setHandler("m1", failBoth)
		api.setHandler("m2", failBoth)

		data := bytes.Repeat([]byte("a"), 64)
		_, err := putTestData(context.Background(), f, "one.txt", data)
		require.Error(t, err)
		_, err = putTestData(context.Background(), f, "two.txt", data)
		require.Error(t, err)
		status := wp.status()
		require.Equal(t, "cooldown", findMemberStatus(t, status, "m1").State)
		require.Equal(t, "cooldown", findMemberStatus(t, status, "m2").State)

		// Before the probe interval elapses, no member may be probed.
		requestsBefore := len(api.requests())
		_, err = putTestData(context.Background(), f, "early.txt", data)
		require.Error(t, err)
		assert.True(t, fserrors.IsRetryError(err))
		assert.Contains(t, err.Error(), "cooling down")
		assert.Contains(t, err.Error(), "earliest recovery")
		assert.Equal(t, requestsBefore, len(api.requests()))

		// After the probe interval the earliest member gets one half-open probe.
		api.setHandler("m1", nil)
		api.setHandler("m2", nil)
		clock.Advance(11 * time.Minute)
		probeData := bytes.Repeat([]byte("b"), 77)
		obj, err := putTestData(context.Background(), f, "probe.txt", probeData)
		require.NoError(t, err)
		require.NotNil(t, obj)
		assert.Equal(t, 1, api.uploadCount("m1"))
		assert.Equal(t, 0, api.uploadCount("m2"))

		status = wp.status()
		m1 := findMemberStatus(t, status, "m1")
		assert.Equal(t, "healthy", m1.State)
		assert.Empty(t, m1.CooldownUntil)
		assert.Empty(t, m1.BlockedAt)
		assert.Empty(t, m1.LastError)
		assert.Equal(t, int64(len(probeData)), m1.Uploaded24hBytes)
		m2 := findMemberStatus(t, status, "m2")
		assert.Equal(t, "cooldown", m2.State)
		assert.Positive(t, m2.CooldownRemainingSeconds)

		// Healthy m1 is picked normally; cooling m2 is not probed while m1 is healthy.
		_, err = putTestData(context.Background(), f, "normal.txt", data)
		require.NoError(t, err)
		assert.Equal(t, 2, api.uploadCount("m1"))
		assert.Equal(t, 0, api.uploadCount("m2"))
	})

	t.Run("failed probe refreshes cooldown without concurrent stampede", func(t *testing.T) {
		api := newMockDriveAPI(t)
		clock := newFakeClock()
		opt := defaultTestPoolOptions("off")
		opt.WritePoolRemotes = "m1"
		opt.WritePoolCooldown = fs.Duration(24 * time.Hour)
		opt.WritePoolProbeInterval = fs.Duration(10 * time.Minute)
		f := newPoolTestFs(t, api, "gd", opt)
		specs := map[string]*writePoolMemberSpec{
			"m1": testMemberSpec(api, t, "m1", "fp-m1"),
		}
		wp := newTestPool(t, api, clock, f, nil, specs)

		api.setHandler("m1", func(w http.ResponseWriter, r *http.Request) bool {
			_, _ = io.Copy(io.Discard, r.Body)
			writeGoogleError(w, http.StatusForbidden, "uploadLimitExceeded", "quota exceeded")
			return true
		})
		data := bytes.Repeat([]byte("q"), 64)
		_, err := putTestData(context.Background(), f, "cool.txt", data)
		require.Error(t, err)
		blockedAt := clock.Now()
		m1 := findMemberStatus(t, wp.status(), "m1")
		require.Equal(t, "cooldown", m1.State)
		require.NotEmpty(t, m1.CooldownUntil)

		// Advance past probe interval and block the probe request in flight.
		clock.Advance(11 * time.Minute)
		probeStarted := make(chan struct{})
		releaseProbe := make(chan struct{})
		var once sync.Once
		api.setHandler("m1", func(w http.ResponseWriter, r *http.Request) bool {
			_, _ = io.Copy(io.Discard, r.Body)
			once.Do(func() { close(probeStarted) })
			<-releaseProbe
			writeGoogleError(w, http.StatusForbidden, "uploadLimitExceeded", "still out of quota")
			return true
		})

		resultCh := make(chan error, 1)
		go func() {
			_, err := putTestData(context.Background(), f, "probe.bin", data)
			resultCh <- err
		}()
		select {
		case <-probeStarted:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for probe upload")
		}
		status := wp.status()
		probing := findMemberStatus(t, status, "m1")
		assert.Equal(t, "probing", probing.State)
		assert.Equal(t, 1, probing.InFlight)

		// A concurrent upload must not launch a second probe on the same member.
		requestsBefore := len(api.requests())
		_, err = putTestData(context.Background(), f, "stampede.bin", data)
		require.Error(t, err)
		assert.True(t, fserrors.IsRetryError(err))
		assert.Equal(t, requestsBefore, len(api.requests()))

		close(releaseProbe)
		select {
		case err = <-resultCh:
			require.Error(t, err)
			assert.True(t, fserrors.IsRetryError(err))
			assert.Contains(t, err.Error(), "upload quota")
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for probe result")
		}

		// The failed probe extends the cooldown window from the probe time.
		status = wp.status()
		m1 = findMemberStatus(t, status, "m1")
		assert.Equal(t, "cooldown", m1.State)
		assert.Equal(t, 0, m1.InFlight)
		assert.Equal(t, int64(24*60*60), m1.CooldownRemainingSeconds)
		assert.Equal(t, clock.Now().UTC().Format(time.RFC3339), m1.BlockedAt)
		assert.Equal(t, clock.Now().Add(24*time.Hour).UTC().Format(time.RFC3339), m1.CooldownUntil)
		assert.False(t, clock.Now().Before(blockedAt.Add(11*time.Minute)))
		assert.Equal(t, 0, api.uploadCount("m1"))

		// Immediate retry is rejected: the probe window restarted at probe time.
		requestsBefore = len(api.requests())
		_, err = putTestData(context.Background(), f, "again.bin", data)
		require.Error(t, err)
		assert.Equal(t, requestsBefore, len(api.requests()))

		// After another interval a successful probe restores the member.
		api.setHandler("m1", nil)
		clock.Advance(11 * time.Minute)
		obj, err := putTestData(context.Background(), f, "recovered.bin", data)
		require.NoError(t, err)
		require.NotNil(t, obj)
		assert.Equal(t, 1, api.uploadCount("m1"))
		m1 = findMemberStatus(t, wp.status(), "m1")
		assert.Equal(t, "healthy", m1.State)
		assert.Empty(t, m1.CooldownUntil)
	})

	t.Run("probe interval zero waits for cooldown expiry", func(t *testing.T) {
		api := newMockDriveAPI(t)
		clock := newFakeClock()
		opt := defaultTestPoolOptions("off")
		opt.WritePoolRemotes = "m1"
		opt.WritePoolCooldown = fs.Duration(time.Hour)
		opt.WritePoolProbeInterval = 0
		f := newPoolTestFs(t, api, "gd", opt)
		specs := map[string]*writePoolMemberSpec{
			"m1": testMemberSpec(api, t, "m1", "fp-m1"),
		}
		wp := newTestPool(t, api, clock, f, nil, specs)

		api.setHandler("m1", func(w http.ResponseWriter, r *http.Request) bool {
			_, _ = io.Copy(io.Discard, r.Body)
			writeGoogleError(w, http.StatusForbidden, "uploadLimitExceeded", "quota exceeded")
			return true
		})
		data := bytes.Repeat([]byte("z"), 32)
		_, err := putTestData(context.Background(), f, "zero.txt", data)
		require.Error(t, err)
		require.Equal(t, "cooldown", findMemberStatus(t, wp.status(), "m1").State)

		api.setHandler("m1", nil)
		clock.Advance(30 * time.Minute)
		_, err = putTestData(context.Background(), f, "zero2.txt", data)
		require.Error(t, err)
		assert.True(t, fserrors.IsRetryError(err))
		assert.Equal(t, 0, api.uploadCount("m1"))

		clock.Advance(31 * time.Minute)
		_, err = putTestData(context.Background(), f, "zero3.txt", data)
		require.NoError(t, err)
		assert.Equal(t, 1, api.uploadCount("m1"))
		assert.Equal(t, "healthy", findMemberStatus(t, wp.status(), "m1").State)
	})

	t.Run("stop on upload limit makes exhaustion fatal", func(t *testing.T) {
		api := newMockDriveAPI(t)
		clock := newFakeClock()
		opt := defaultTestPoolOptions("off")
		opt.WritePoolRemotes = "m1"
		opt.StopOnUploadLimit = true
		f := newPoolTestFs(t, api, "gd", opt)
		specs := map[string]*writePoolMemberSpec{
			"m1": testMemberSpec(api, t, "m1", "fp-m1"),
		}
		wp := newTestPool(t, api, clock, f, nil, specs)

		api.setHandler("m1", func(w http.ResponseWriter, r *http.Request) bool {
			_, _ = io.Copy(io.Discard, r.Body)
			writeGoogleError(w, http.StatusForbidden, "uploadLimitExceeded", "quota exceeded")
			return true
		})
		data := bytes.Repeat([]byte("f"), 32)
		_, err := putTestData(context.Background(), f, "fatal.txt", data)
		require.Error(t, err)
		assert.True(t, fserrors.IsFatalError(err), "last healthy member tripped with stop_on_upload_limit")

		// With all members cooling, selection also returns a fatal error.
		_, _, err = wp.acquireWriteLease(context.Background(), 10)
		require.Error(t, err)
		assert.True(t, fserrors.IsFatalError(err))
	})
}

func TestWritePoolReloadDrainingRace(t *testing.T) {
	api := newMockDriveAPI(t)
	clock := newFakeClock()
	opt := defaultTestPoolOptions("off")
	opt.WritePoolRemotes = "m1,m2"
	opt.WritePoolDailySoftLimit = fs.SizeSuffix(1 << 40)
	f := newPoolTestFs(t, api, "gd", opt)
	specs := map[string]*writePoolMemberSpec{
		"m1": testMemberSpec(api, t, "m1", "fp-m1"),
		"m2": testMemberSpec(api, t, "m2", "fp-m2"),
		"m3": testMemberSpec(api, t, "m3", "fp-m3"),
	}
	wp := newTestPool(t, api, clock, f, nil, specs)
	oldM1 := wp.snapshot.Load().members[0]
	oldM2 := wp.snapshot.Load().members[1]
	require.Equal(t, "m1", oldM1.name)
	require.Equal(t, "m2", oldM2.name)

	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	api.setHandler("m1", func(w http.ResponseWriter, r *http.Request) bool {
		if !strings.HasPrefix(r.URL.Path, "/upload/drive/v3/files") {
			return false
		}
		_, _ = io.Copy(io.Discard, r.Body)
		once.Do(func() { close(started) })
		<-release
		api.recordUpload("m1", 100)
		writeDriveFileJSON(w, http.StatusOK, 100)
		return true
	})

	blockedData := bytes.Repeat([]byte("b"), 100)
	resultCh := make(chan error, 1)
	go func() {
		_, err := putTestData(context.Background(), f, "blocked.txt", blockedData)
		resultCh <- err
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for member m1 upload to start")
	}

	// Poll status concurrently to exercise race detection together with reload.
	stopPoll := make(chan struct{})
	pollDone := make(chan struct{})
	go func() {
		defer close(pollDone)
		for {
			select {
			case <-stopPoll:
				return
			default:
				_ = wp.status()
			}
		}
	}()

	require.NoError(t, wp.Reload(context.Background(), "m2,m3"))
	snap := wp.snapshot.Load()
	require.Equal(t, uint64(2), snap.generation)
	require.Len(t, snap.members, 2)
	assert.Same(t, oldM2, snap.members[0], "unchanged member must be reused with live state")
	assert.Equal(t, "m3", snap.members[1].name)

	status := wp.status()
	assert.Len(t, status.Members, 2)
	assert.Len(t, status.Draining, 1)
	draining := findDrainingStatus(t, status, "m1")
	assert.Equal(t, "draining", draining.State)
	assert.Equal(t, 1, draining.InFlight)

	// New uploads never select the draining member.
	newData := bytes.Repeat([]byte("n"), 50)
	obj, err := putTestData(context.Background(), f, "new.txt", newData)
	require.NoError(t, err)
	require.NotNil(t, obj)
	assert.Equal(t, 1, api.uploadCount("m2"))
	assert.Equal(t, 0, api.uploadCount("m3"))
	assert.Equal(t, int64(50), api.uploadedBytes("m2"))

	// Release the blocked upload: it finishes normally and drains out.
	close(release)
	select {
	case err = <-resultCh:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for blocked upload")
	}
	close(stopPoll)
	<-pollDone

	status = wp.status()
	assert.Empty(t, status.Draining)
	assert.Equal(t, 1, api.uploadCount("m1"))
	assert.Equal(t, int64(100), api.uploadedBytes("m1"))

	// A failing reload preserves the live snapshot untouched.
	before := wp.snapshot.Load()
	require.Error(t, wp.Reload(context.Background(), "m2,missing"))
	assert.Same(t, before, wp.snapshot.Load())
	assert.Equal(t, uint64(2), wp.snapshot.Load().generation)

	// A loader spec with a mismatched Shared Drive is also rejected atomically.
	badSpec := testMemberSpec(api, t, "wrong", "fp-wrong")
	badSpec.opt = &Options{TeamDriveID: "td-other"}
	badSpecs := map[string]*writePoolMemberSpec{
		"m2":    specs["m2"],
		"m3":    specs["m3"],
		"wrong": badSpec,
	}
	wp.memberLoader = staticLoader(f, badSpecs)
	require.Error(t, wp.Reload(context.Background(), "m2,wrong"))
	assert.Same(t, before, wp.snapshot.Load())
	assert.Equal(t, uint64(2), wp.snapshot.Load().generation)
}

func TestWritePoolReloadFromPrimaryConfigAndFingerprintChange(t *testing.T) {
	api := newMockDriveAPI(t)
	clock := newFakeClock()
	opt := defaultTestPoolOptions("off")
	opt.WritePoolRemotes = "m1,m2"
	f := newPoolTestFs(t, api, "gd", opt)

	var cfgMu sync.Mutex
	sections := map[string]map[string]string{
		"gd": {
			"type":                          "drive",
			"team_drive":                    "td1",
			"scope":                         "drive",
			"write_pool_remotes":            "m1,m2",
			"write_pool_strategy":           "least_used",
			"write_pool_daily_soft_limit":   "1000B",
			"write_pool_cooldown":           "24h",
			"write_pool_probe_interval":     "30m",
			"write_pool_rate_limit_retries": "3",
		},
	}
	oldGet := fs.ConfigFileGet
	fs.ConfigFileGet = func(section, key string) (string, bool) {
		cfgMu.Lock()
		defer cfgMu.Unlock()
		if sec, ok := sections[section]; ok {
			if value, ok := sec[key]; ok && value != "" {
				return value, true
			}
		}
		return "", false
	}
	t.Cleanup(func() { fs.ConfigFileGet = oldGet })

	ri, err := fs.Find("drive")
	require.NoError(t, err)
	f.m = fs.ConfigMap(ri.Prefix, ri.Options, "gd", nil)

	specs := map[string]*writePoolMemberSpec{
		"m1": testMemberSpec(api, t, "m1", "fp-m1"),
		"m2": testMemberSpec(api, t, "m2", "fp-m2"),
		"m3": testMemberSpec(api, t, "m3", "fp-m3"),
	}
	wp := newTestPool(t, api, clock, f, nil, specs)
	oldM2 := wp.snapshot.Load().members[1]
	require.Equal(t, "m2", oldM2.name)

	// Seed m2 ledger bytes so a fingerprinted replacement keeps the ledger state.
	_, lease, err := wp.acquireWriteLease(context.Background(), 0)
	require.NoError(t, err)
	require.Equal(t, "m1", lease.member.name)
	lease.Complete(100, nil)
	_, lease, err = wp.acquireWriteLease(context.Background(), 0)
	require.NoError(t, err)
	// least_used picks m2 (m1 has 100 used).
	require.Equal(t, "m2", lease.member.name)
	lease.Complete(250, nil)

	cfgMu.Lock()
	sections["gd"]["write_pool_remotes"] = "m2,m3"
	sections["gd"]["write_pool_strategy"] = "fill_then_next"
	sections["gd"]["write_pool_daily_soft_limit"] = "2000B"
	cfgMu.Unlock()

	require.NoError(t, wp.Reload(context.Background(), ""))
	snap := wp.snapshot.Load()
	require.Equal(t, uint64(2), snap.generation)
	require.Len(t, snap.members, 2)
	assert.Same(t, oldM2, snap.members[0], "unchanged fingerprint reuses member")
	assert.Equal(t, "m3", snap.members[1].name)
	status := wp.status()
	assert.Equal(t, "gd", status.Remote)
	assert.Equal(t, "td1", status.TeamDrive)
	assert.Equal(t, writePoolStrategyFillThenNext, status.Strategy)
	assert.Equal(t, int64(2000), status.DailySoftLimit)
	assert.Len(t, status.Members, 2)
	assert.Empty(t, status.Draining, "removed member without in-flight uploads is not draining")
	assert.Equal(t, int64(250), findMemberStatus(t, status, "m2").Uploaded24hBytes)

	// Fingerprint change replaces the member but keeps its ledger state.
	changed := testMemberSpec(api, t, "m2", "fp-m2-v2")
	specs["m2"] = changed
	require.NoError(t, wp.Reload(context.Background(), "m2,m3"))
	snap2 := wp.snapshot.Load()
	require.Equal(t, uint64(3), snap2.generation)
	assert.NotSame(t, oldM2, snap2.members[0])
	assert.Equal(t, "fp-m2-v2", snap2.members[0].fingerprint)
	assert.Equal(t, int64(250), findMemberStatus(t, wp.status(), "m2").Uploaded24hBytes)
	assert.Empty(t, wp.status().Draining)

	// Config team_drive mismatch aborts reload without touching the live snapshot.
	cfgMu.Lock()
	sections["gd"]["team_drive"] = "td-other"
	cfgMu.Unlock()
	require.Error(t, wp.Reload(context.Background(), ""))
	assert.Same(t, snap2, wp.snapshot.Load())
	assert.Equal(t, uint64(3), wp.snapshot.Load().generation)
}

func TestWritePoolRC(t *testing.T) {
	api := newMockDriveAPI(t)
	clock := newFakeClock()
	opt := defaultTestPoolOptions("off")
	opt.WritePoolRemotes = "m1,m2"
	opt.WritePoolStrategy = writePoolStrategyLeastUsed
	opt.WritePoolDailySoftLimit = fs.SizeSuffix(1000)
	opt.ServiceAccountCredentials = "SUPERSECRETVALUE"
	opt.StopOnUploadLimit = false
	f := newPoolTestFs(t, api, "gd", opt)
	specs := map[string]*writePoolMemberSpec{
		"m1": testMemberSpec(api, t, "m1", "fp-m1"),
		"m2": testMemberSpec(api, t, "m2", "fp-m2"),
		"m3": testMemberSpec(api, t, "m3", "fp-m3"),
	}
	specs["m1"].opt.ServiceAccountCredentials = "SUPERSECRETVALUE"
	wp := newTestPool(t, api, clock, f, nil, specs)

	callRC := func(path string, params rc.Params) rc.Params {
		t.Helper()
		call := rc.Calls.Get(path)
		require.NotNil(t, call, "RC call %s must be registered", path)
		var in rc.Params
		if params == nil {
			in = rc.Params{}
		} else {
			in = params
		}
		out, err := call.Fn(context.Background(), in)
		require.NoError(t, err, path)
		assertNoSecrets(t, path, out)
		return out
	}

	// Status auto-selects the only active pool and accepts remote/fs selectors.
	out := callRC("drive/writepool/status", nil)
	assert.Equal(t, "gd", out["remote"])
	assert.Equal(t, "td1", out["teamDrive"])
	assert.Equal(t, writePoolStrategyLeastUsed, out["strategy"])
	assert.Equal(t, int64(1000), out["dailySoftLimit"])
	assert.Equal(t, "24h0m0s", out["cooldown"])
	assert.Equal(t, "30m0s", out["probeInterval"])
	assert.Equal(t, uint64(1), out["generation"])
	members, ok := out["members"].([]any)
	require.True(t, ok)
	require.Len(t, members, 2)
	first, ok := members[0].(rc.Params)
	require.True(t, ok)
	for _, key := range []string{
		"name", "state", "isPrimary", "enabled", "inFlight", "inFlightBytes",
		"uploaded24hBytes", "uploaded24hCount", "effective24hBytes", "remainingSoftBytes",
		"blockedAt", "cooldownUntil", "cooldownRemainingSeconds",
		"cooldownCount", "failureCount", "lastError",
	} {
		_, present := first[key]
		assert.True(t, present, "status member missing key %q", key)
	}
	assert.Equal(t, "m1", first["name"])
	assert.Equal(t, "healthy", first["state"])
	assert.Equal(t, true, first["enabled"])
	draining, ok := out["draining"].([]any)
	require.True(t, ok)
	assert.Empty(t, draining)

	out = callRC("drive/writepool/status", rc.Params{"remote": "gd:"})
	assert.Equal(t, "gd", out["remote"])
	out = callRC("drive/writepool/status", rc.Params{"fs": "gd:sub/dir"})
	assert.Equal(t, "gd", out["remote"])
	call := rc.Calls.Get("drive/writepool/status")
	_, err := call.Fn(context.Background(), rc.Params{"remote": "missing"})
	require.Error(t, err)

	// set-enabled disables m1 and new uploads route to m2.
	out = callRC("drive/writepool/set-enabled", rc.Params{"member": "m1", "enabled": false})
	members = out["members"].([]any)
	first = members[0].(rc.Params)
	assert.Equal(t, false, first["enabled"])
	assert.Equal(t, "disabled", first["state"])
	data := bytes.Repeat([]byte("k"), 40)
	obj, err := putTestData(context.Background(), f, "rc.txt", data)
	require.NoError(t, err)
	require.NotNil(t, obj)
	assert.Equal(t, 0, api.uploadCount("m1"))
	assert.Equal(t, 1, api.uploadCount("m2"))
	out = callRC("drive/writepool/set-enabled", rc.Params{"member": "m1", "enabled": true})
	assert.Equal(t, true, out["members"].([]any)[0].(rc.Params)["enabled"])
	call = rc.Calls.Get("drive/writepool/set-enabled")
	_, err = call.Fn(context.Background(), rc.Params{"member": "nope", "enabled": true})
	require.Error(t, err)

	// set-strategy updates the snapshot and rejects unsupported strategies.
	out = callRC("drive/writepool/set-strategy", rc.Params{"strategy": writePoolStrategyFillThenNext})
	assert.Equal(t, writePoolStrategyFillThenNext, out["strategy"])
	assert.Equal(t, uint64(2), out["generation"])
	call = rc.Calls.Get("drive/writepool/set-strategy")
	_, err = call.Fn(context.Background(), rc.Params{"strategy": "bogus"})
	require.Error(t, err)
	assert.Equal(t, writePoolStrategyFillThenNext, wp.status().Strategy)

	// clear-cooldown clears all members after a quota error puts one in cooldown.
	api.setHandler("m1", func(w http.ResponseWriter, r *http.Request) bool {
		_, _ = io.Copy(io.Discard, r.Body)
		writeGoogleError(w, http.StatusForbidden, "uploadLimitExceeded", "quota exceeded")
		return true
	})
	_, err = putTestData(context.Background(), f, "cool.txt", data)
	require.Error(t, err)
	assert.Equal(t, "cooldown", findMemberStatus(t, wp.status(), "m1").State)
	out = callRC("drive/writepool/clear-cooldown", rc.Params{"member": "*"})
	require.Empty(t, wp.status().Draining)
	members = out["members"].([]any)
	for _, item := range members {
		member := item.(rc.Params)
		assert.Empty(t, member["cooldownUntil"])
		assert.Empty(t, member["blockedAt"])
		assert.Empty(t, member["lastError"])
		assert.Equal(t, "healthy", member["state"])
	}
	call = rc.Calls.Get("drive/writepool/clear-cooldown")
	_, err = call.Fn(context.Background(), rc.Params{"member": "nope"})
	require.Error(t, err)

	// reload accepts only remote names and swaps the snapshot.
	api.setHandler("m1", nil)
	out = callRC("drive/writepool/reload", rc.Params{"remote": "gd", "remotes": "m2,m3"})
	members = out["members"].([]any)
	require.Len(t, members, 2)
	assert.Equal(t, "m2", members[0].(rc.Params)["name"])
	assert.Equal(t, "m3", members[1].(rc.Params)["name"])
	assert.Equal(t, uint64(3), out["generation"])
}

func assertNoSecrets(t *testing.T, label string, params rc.Params) {
	t.Helper()
	data, err := json.Marshal(params)
	require.NoError(t, err, label)
	text := string(data)
	for _, forbidden := range []string{
		"SUPERSECRETVALUE",
		"client_secret",
		"clientSecret",
		"refresh_token",
		"access_token",
		"service_account_credentials",
		`"token"`,
	} {
		assert.NotContains(t, text, forbidden, "%s output must not leak credentials", label)
	}
}

func TestWritePoolSmallFileConsecutiveUserRateLimitTripsCooldown(t *testing.T) {
	api := newMockDriveAPI(t)
	clock := newFakeClock()
	opt := defaultTestPoolOptions("off")
	opt.WritePoolRemotes = "m1,m2"
	opt.WritePoolStrategy = writePoolStrategyFillThenNext
	opt.WritePoolRateLimitRetries = 3
	opt.UploadCutoff = fs.SizeSuffix(1024 * 1024) // small files go through CallNoRetry
	f := newPoolTestFs(t, api, "gd", opt)
	specs := map[string]*writePoolMemberSpec{
		"m1": testMemberSpec(api, t, "m1", "fp-m1"),
		"m2": testMemberSpec(api, t, "m2", "fp-m2"),
	}
	wp := newTestPool(t, api, clock, f, nil, specs)

	api.setHandler("m1", func(w http.ResponseWriter, r *http.Request) bool {
		_, _ = io.Copy(io.Discard, r.Body)
		writeGoogleError(w, http.StatusForbidden, "userRateLimitExceeded", "User rate limit exceeded.")
		return true
	})

	payload := []byte("small nfo payload")
	// Hits 1 and 2 on m1 do not trip cooldown yet.
	for i := 1; i <= 2; i++ {
		_, err := putTestData(context.Background(), f, "ep.nfo", payload)
		require.Error(t, err)
		assert.Equal(t, "healthy", findMemberStatus(t, wp.status(), "m1").State, "hit %d must not trip yet", i)
	}
	// Hit 3 trips m1 into cooldown and returns RetryError.
	_, err := putTestData(context.Background(), f, "ep.nfo", payload)
	require.Error(t, err)
	assert.True(t, fserrors.IsRetryError(err))
	assert.Equal(t, "cooldown", findMemberStatus(t, wp.status(), "m1").State)

	// Next retry routes directly to m2 and succeeds.
	obj, err := putTestData(context.Background(), f, "ep.nfo", payload)
	require.NoError(t, err)
	require.NotNil(t, obj)
	assert.Equal(t, 1, api.uploadCount("m2"))
}

func TestWritePoolTokenRefreshFingerprintStabilityAndReAddHistory(t *testing.T) {
	// Routine OAuth access_token / expiry refreshes must keep the fingerprint stable.
	m1 := configmap.Simple{
		config.ConfigClientID:     "cid",
		config.ConfigClientSecret: "csec",
		config.ConfigToken:        `{"access_token":"tok-1","token_type":"Bearer","refresh_token":"ref-abc","expiry":"2026-12-30T01:00:00Z"}`,
	}
	m2 := configmap.Simple{
		config.ConfigClientID:     "cid",
		config.ConfigClientSecret: "csec",
		config.ConfigToken:        `{"access_token":"tok-2","token_type":"Bearer","refresh_token":"ref-abc","expiry":"2026-12-30T02:00:00Z"}`,
	}
	m3 := configmap.Simple{
		config.ConfigClientID:     "cid",
		config.ConfigClientSecret: "csec",
		config.ConfigToken:        `{"access_token":"tok-2","token_type":"Bearer","refresh_token":"ref-xyz","expiry":"2026-12-30T02:00:00Z"}`,
	}
	opt := &Options{TeamDriveID: "td1", Scope: "drive"}
	assert.Equal(t, writePoolMemberFingerprint(m1, opt), writePoolMemberFingerprint(m2, opt), "access_token refresh must not change fingerprint")
	assert.NotEqual(t, writePoolMemberFingerprint(m1, opt), writePoolMemberFingerprint(m3, opt), "refresh_token swap must change fingerprint")

	// Removing a member and later re-adding it preserves its 24h ledger history.
	api := newMockDriveAPI(t)
	clock := newFakeClock()
	poolOpt := defaultTestPoolOptions(filepath.Join(t.TempDir(), "ledger.json"))
	poolOpt.WritePoolRemotes = "m1,m2"
	f := newPoolTestFs(t, api, "gd", poolOpt)
	specs := map[string]*writePoolMemberSpec{
		"m1": testMemberSpec(api, t, "m1", "fp-m1"),
		"m2": testMemberSpec(api, t, "m2", "fp-m2"),
	}
	wp := newTestPool(t, api, clock, f, nil, specs)

	_, err := putTestData(context.Background(), f, "a.bin", bytes.Repeat([]byte("x"), 320))
	require.NoError(t, err)
	assert.Equal(t, int64(320), findMemberStatus(t, wp.status(), "m1").Uploaded24hBytes)

	require.NoError(t, wp.Reload(context.Background(), "m2"))
	assert.Len(t, wp.status().Members, 1)

	require.NoError(t, wp.Reload(context.Background(), "m1,m2"))
	assert.Equal(t, int64(320), findMemberStatus(t, wp.status(), "m1").Uploaded24hBytes, "re-added member must keep its 24h usage")
}

func TestWritePoolDoubleReloadPropagatesInFlightState(t *testing.T) {
	for _, tc := range []struct {
		name      string
		failQuota bool
	}{
		{name: "success bytes propagate", failQuota: false},
		{name: "quota cooldown propagates", failQuota: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := newMockDriveAPI(t)
			clock := newFakeClock()
			ledgerPath := filepath.Join(t.TempDir(), "double-reload-ledger.json")
			opt := defaultTestPoolOptions(ledgerPath)
			opt.WritePoolRemotes = "m1,m2"
			f := newPoolTestFs(t, api, "gd", opt)
			specs := map[string]*writePoolMemberSpec{
				"m1": testMemberSpec(api, t, "m1", "fp-m1-v1"),
				"m2": testMemberSpec(api, t, "m2", "fp-m2"),
			}
			wp := newTestPool(t, api, clock, f, nil, specs)

			started := make(chan struct{})
			release := make(chan struct{})
			var once sync.Once
			api.setHandler("m1", func(w http.ResponseWriter, r *http.Request) bool {
				if !strings.HasPrefix(r.URL.Path, "/upload/drive/v3/files") {
					return false
				}
				_, _ = io.Copy(io.Discard, r.Body)
				once.Do(func() { close(started) })
				<-release
				if tc.failQuota {
					writeGoogleError(w, http.StatusForbidden, "uploadLimitExceeded", "upload limit exceeded")
					return true
				}
				api.recordUpload("m1", 400)
				writeDriveFileJSON(w, http.StatusOK, 400)
				return true
			})

			resCh := make(chan error, 1)
			go func() {
				_, err := putTestData(context.Background(), f, "double.bin", bytes.Repeat([]byte("d"), 400))
				resCh <- err
			}()
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for m1 upload to start")
			}

			// First reload replaces m1(v1) -> m1(v2).
			specs["m1"] = testMemberSpec(api, t, "m1", "fp-m1-v2")
			require.NoError(t, wp.Reload(context.Background(), "m1,m2"))

			// Second reload replaces m1(v2) -> m1(v3) before the in-flight upload finishes.
			specs["m1"] = testMemberSpec(api, t, "m1", "fp-m1-v3")
			require.NoError(t, wp.Reload(context.Background(), "m1,m2"))
			assert.Equal(t, "fp-m1-v3", wp.snapshot.Load().members[0].fingerprint)

			// Release the in-flight upload started on v1.
			close(release)
			err := <-resCh
			if tc.failQuota {
				require.Error(t, err)
				assert.True(t, fserrors.IsRetryError(err))
				st := findMemberStatus(t, wp.status(), "m1")
				assert.Equal(t, "cooldown", st.State, "m1(v3) must inherit cooldown from v1 upload")
				assert.NotEmpty(t, st.CooldownUntil)
				ledger, loadErr := loadWritePoolLedger(ledgerPath)
				require.NoError(t, loadErr)
				require.NotNil(t, ledger.Members["m1"])
				assert.False(t, ledger.Members["m1"].CooldownUntil.IsZero())
			} else {
				require.NoError(t, err)
				st := findMemberStatus(t, wp.status(), "m1")
				assert.Equal(t, int64(400), st.Uploaded24hBytes, "m1(v3) must inherit uploaded bytes from v1 upload")
				ledger, loadErr := loadWritePoolLedger(ledgerPath)
				require.NoError(t, loadErr)
				require.NotNil(t, ledger.Members["m1"])
				assert.Equal(t, int64(400), entriesBytes(ledger.Members["m1"].Entries))
			}
		})
	}
}

func TestWritePoolServiceAccountFileInPlaceRotation(t *testing.T) {
	saPath := filepath.Join(t.TempDir(), "sa.json")
	require.NoError(t, os.WriteFile(saPath, []byte(`{"client_email":"sa1@example.com","private_key":"k1"}`), 0o600))

	cfg := configmap.Simple{"service_account_file": saPath}
	opt := &Options{TeamDriveID: "td1", Scope: "drive", ServiceAccountFile: saPath}
	fp1 := writePoolMemberFingerprint(cfg, opt)

	// Overwrite the exact same file path in place.
	require.NoError(t, os.WriteFile(saPath, []byte(`{"client_email":"sa2@example.com","private_key":"k2"}`), 0o600))
	fp2 := writePoolMemberFingerprint(cfg, opt)
	assert.NotEqual(t, fp1, fp2, "in-place service_account_file replacement must change member fingerprint")
}

func TestWritePoolStorageQuotaAndTeamDriveFileLimit(t *testing.T) {
	t.Run("storageQuotaExceeded cools member and switches", func(t *testing.T) {
		api := newMockDriveAPI(t)
		clock := newFakeClock()
		opt := defaultTestPoolOptions("off")
		opt.WritePoolRemotes = "m1,m2"
		f := newPoolTestFs(t, api, "gd", opt)
		specs := map[string]*writePoolMemberSpec{
			"m1": testMemberSpec(api, t, "m1", "fp-m1"),
			"m2": testMemberSpec(api, t, "m2", "fp-m2"),
		}
		wp := newTestPool(t, api, clock, f, nil, specs)

		api.setHandler("m1", func(w http.ResponseWriter, r *http.Request) bool {
			_, _ = io.Copy(io.Discard, r.Body)
			writeGoogleError(w, http.StatusForbidden, "storageQuotaExceeded", "The user's Drive storage quota has been exceeded.")
			return true
		})

		_, err := putTestData(context.Background(), f, "sq.bin", []byte("storage quota test"))
		require.Error(t, err)
		assert.True(t, fserrors.IsRetryError(err))
		assert.Equal(t, "cooldown", findMemberStatus(t, wp.status(), "m1").State)

		obj, err := putTestData(context.Background(), f, "sq.bin", []byte("storage quota test"))
		require.NoError(t, err)
		require.NotNil(t, obj)
		assert.Equal(t, 1, api.uploadCount("m2"))
	})

	t.Run("teamDriveFileLimitExceeded does not cooldown individual member", func(t *testing.T) {
		api := newMockDriveAPI(t)
		clock := newFakeClock()
		opt := defaultTestPoolOptions("off")
		opt.WritePoolRemotes = "m1,m2"
		f := newPoolTestFs(t, api, "gd", opt)
		specs := map[string]*writePoolMemberSpec{
			"m1": testMemberSpec(api, t, "m1", "fp-m1"),
			"m2": testMemberSpec(api, t, "m2", "fp-m2"),
		}
		wp := newTestPool(t, api, clock, f, nil, specs)

		api.setHandler("m1", func(w http.ResponseWriter, r *http.Request) bool {
			_, _ = io.Copy(io.Discard, r.Body)
			writeGoogleError(w, http.StatusForbidden, "teamDriveFileLimitExceeded", "The shared drive file limit has been exceeded.")
			return true
		})

		_, err := putTestData(context.Background(), f, "tdcap.bin", []byte("shared drive cap"))
		require.Error(t, err)
		assert.True(t, fserrors.IsNoRetryError(err), "shared drive file cap should not loop retries")
		assert.Equal(t, "healthy", findMemberStatus(t, wp.status(), "m1").State, "shared drive cap must not blame an individual member")
	})
}

func TestWritePoolPostUploadMetadataUsesSelectedMember(t *testing.T) {
	api := newMockDriveAPI(t)
	clock := newFakeClock()
	opt := defaultTestPoolOptions("off")
	opt.WritePoolRemotes = "m2"
	opt.MetadataOwner = rwWrite
	f := newPoolTestFs(t, api, "gd", opt)
	specs := map[string]*writePoolMemberSpec{
		"m2": testMemberSpec(api, t, "m2", "fp-m2"),
	}
	_ = newTestPool(t, api, clock, f, nil, specs)

	var primaryPermCalls atomic.Int32
	var memberPermCalls atomic.Int32

	// Primary refuses permission updates (simulating read-only primary).
	api.setHandler("gd", func(w http.ResponseWriter, r *http.Request) bool {
		if strings.Contains(r.URL.Path, "/permissions") {
			primaryPermCalls.Add(1)
			writeGoogleError(w, http.StatusForbidden, "insufficientFilePermissions", "primary is read-only")
			return true
		}
		return false
	})
	api.setHandler("m2", func(w http.ResponseWriter, r *http.Request) bool {
		if strings.Contains(r.URL.Path, "/permissions") {
			memberPermCalls.Add(1)
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"perm-1","role":"owner","type":"user"}`))
			return true
		}
		return false
	})

	ctx, ci := fs.AddConfig(context.Background())
	ci.Metadata = true
	obj, err := f.PutUnchecked(ctx, bytes.NewReader([]byte("meta-payload")), &testMetadataObjectInfo{
		testObjectInfo: testObjectInfo{
			f:       f,
			remote:  "meta.txt",
			size:    int64(len("meta-payload")),
			modTime: time.Date(2026, 12, 30, 1, 0, 0, 0, time.UTC),
		},
		meta: fs.Metadata{"owner": "user@example.com"},
	})
	require.NoError(t, err)
	require.NotNil(t, obj)
	assert.Equal(t, int32(0), primaryPermCalls.Load(), "post-upload metadata must not hit primary service")
	assert.Equal(t, int32(1), memberPermCalls.Load(), "post-upload metadata must execute on selected write member")
}

type testMetadataObjectInfo struct {
	testObjectInfo
	meta fs.Metadata
}

func (i *testMetadataObjectInfo) Metadata(_ context.Context) (fs.Metadata, error) {
	return i.meta, nil
}

func TestWritePoolSharedAcrossMultipleFsInstances(t *testing.T) {
	api := newMockDriveAPI(t)
	ledgerPath := filepath.Join(t.TempDir(), "shared-ledger.json")
	opt := defaultTestPoolOptions(ledgerPath)
	opt.WritePoolRemotes = "m1,m2"

	f1 := newPoolTestFs(t, api, "gdshared", opt)
	f2 := newPoolTestFs(t, api, "gdshared", opt)

	specs := map[string]*writePoolMemberSpec{
		"m1": testMemberSpec(api, t, "m1", "fp-m1"),
		"m2": testMemberSpec(api, t, "m2", "fp-m2"),
	}
	prevLoader := writePoolMemberLoaderHook
	writePoolMemberLoaderHook = staticLoader(f1, specs)
	t.Cleanup(func() { writePoolMemberLoaderHook = prevLoader })

	created1, err := f1.initWritePool(context.Background())
	require.NoError(t, err)
	require.True(t, created1)
	t.Cleanup(func() { unregisterWritePool(f1.writePool) })

	created2, err := f2.initWritePool(context.Background())
	require.NoError(t, err)
	assert.False(t, created2, "second Fs for same primary remote must attach to existing shared pool")
	assert.Same(t, f1.writePool, f2.writePool)

	// Disabling m1 via RC affects uploads on BOTH f1 and f2.
	call := rc.Calls.Get("drive/writepool/set-enabled")
	require.NotNil(t, call)
	_, err = call.Fn(context.Background(), rc.Params{"remote": "gdshared", "member": "m1", "enabled": false})
	require.NoError(t, err)

	_, err = putTestData(context.Background(), f1, "f1.bin", bytes.Repeat([]byte("1"), 100))
	require.NoError(t, err)
	_, err = putTestData(context.Background(), f2, "f2.bin", bytes.Repeat([]byte("2"), 150))
	require.NoError(t, err)

	assert.Equal(t, 0, api.uploadCount("m1"))
	assert.Equal(t, 2, api.uploadCount("m2"))
	assert.Equal(t, int64(250), findMemberStatus(t, f1.writePool.status(), "m2").Uploaded24hBytes)
}

func TestWritePoolPrimaryMemberReloadRotatesClient(t *testing.T) {
	api := newMockDriveAPI(t)
	clock := newFakeClock()
	opt := defaultTestPoolOptions("off")
	opt.WritePoolRemotes = "gd,m2"
	f := newPoolTestFs(t, api, "gd", opt)

	fpPrimary := "fp-primary-v1"
	primarySvcV2 := api.memberService(t, "gd")
	primaryClientV2 := api.memberClient("gd")
	specs := map[string]*writePoolMemberSpec{
		"m2": testMemberSpec(api, t, "m2", "fp-m2"),
	}
	loader := func(_ context.Context, wp *writePool, name string) (*writePoolMemberSpec, error) {
		if name == "gd" {
			spec := &writePoolMemberSpec{
				name:        "gd",
				isPrimary:   true,
				fingerprint: fpPrimary,
				opt:         &Options{TeamDriveID: wp.teamDriveID},
			}
			if fpPrimary != "fp-primary-v1" {
				spec.client = primaryClientV2
				spec.svc = primarySvcV2
				spec.pacer = newTestPacer()
			}
			return spec, nil
		}
		return staticLoader(f, specs)(context.Background(), wp, name)
	}
	wp := newTestPool(t, api, clock, f, loader, nil)
	oldPrimary := wp.snapshot.Load().members[0]
	require.True(t, oldPrimary.isPrimary)
	assert.Same(t, f.svc, oldPrimary.svc)

	// Reload with unchanged primary fingerprint keeps old primary member.
	require.NoError(t, wp.Reload(context.Background(), "gd,m2"))
	assert.Same(t, oldPrimary, wp.snapshot.Load().members[0])

	// Reload with rotated primary credential fingerprint replaces the primary
	// write member with a fresh runtime instead of reusing the stale client.
	fpPrimary = "fp-primary-v2"
	require.NoError(t, wp.Reload(context.Background(), "gd,m2"))
	newPrimary := wp.snapshot.Load().members[0]
	assert.NotSame(t, oldPrimary, newPrimary)
	assert.Equal(t, "fp-primary-v2", newPrimary.fingerprint)
	assert.Same(t, primarySvcV2, newPrimary.svc)
	assert.True(t, newPrimary.isPrimary)
}

func TestWritePoolRegistryTupleIsolation(t *testing.T) {
	api := newMockDriveAPI(t)
	opt1 := defaultTestPoolOptions(filepath.Join(t.TempDir(), "td1.json"))
	opt1.TeamDriveID = "td1"
	opt1.WritePoolRemotes = "m1"
	f1 := newPoolTestFs(t, api, "gdsame", opt1)

	opt2 := defaultTestPoolOptions(filepath.Join(t.TempDir(), "td2.json"))
	opt2.TeamDriveID = "td2"
	opt2.WritePoolRemotes = "m2"
	f2 := newPoolTestFs(t, api, "gdsame", opt2)

	prevLoader := writePoolMemberLoaderHook
	writePoolMemberLoaderHook = func(_ context.Context, wp *writePool, name string) (*writePoolMemberSpec, error) {
		spec := testMemberSpec(api, t, name, "fp-"+name)
		spec.opt = &Options{TeamDriveID: wp.teamDriveID}
		return spec, nil
	}
	t.Cleanup(func() { writePoolMemberLoaderHook = prevLoader })

	created1, err := f1.initWritePool(context.Background())
	require.NoError(t, err)
	require.True(t, created1)
	t.Cleanup(func() { unregisterWritePool(f1.writePool) })

	created2, err := f2.initWritePool(context.Background())
	require.NoError(t, err)
	require.True(t, created2)
	t.Cleanup(func() { unregisterWritePool(f2.writePool) })

	assert.NotSame(t, f1.writePool, f2.writePool)

	call := rc.Calls.Get("drive/writepool/status")
	require.NotNil(t, call)

	// Ambiguous remote-only query reports multiple pools instead of shadowing.
	_, err = call.Fn(context.Background(), rc.Params{"remote": "gdsame"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "multiple active write pools")

	out1, err := call.Fn(context.Background(), rc.Params{"remote": "gdsame", "teamDrive": "td1"})
	require.NoError(t, err)
	assert.Equal(t, "td1", out1["teamDrive"])

	out2, err := call.Fn(context.Background(), rc.Params{"remote": "gdsame", "teamDrive": "td2"})
	require.NoError(t, err)
	assert.Equal(t, "td2", out2["teamDrive"])

	// Unregistering pool 2 must leave pool 1 intact in the registry.
	unregisterWritePool(f2.writePool)
	out1After, err := call.Fn(context.Background(), rc.Params{"remote": "gdsame"})
	require.NoError(t, err)
	assert.Equal(t, "td1", out1After["teamDrive"])
}

func TestWritePoolCountersPersistenceAndLegacyLedger(t *testing.T) {
	clock := newFakeClock()
	now := clock.Now()
	ledgerPath := filepath.Join(t.TempDir(), "ledger.json")

	// Seed a legacy v1 ledger missing uploads, cooldown_count and failure_count.
	legacyJSON := fmt.Sprintf(`{
  "version": 1,
  "updated_at": %q,
  "members": {
    "m1": {
      "entries": [
        {"bucket_unix_min": %d, "bytes": 500}
      ]
    }
  }
}`, now.Format(time.RFC3339), writePoolBucketMinute(now.Add(-5*time.Minute)))
	require.NoError(t, os.WriteFile(ledgerPath, []byte(legacyJSON), 0o600))

	api := newMockDriveAPI(t)
	opt := defaultTestPoolOptions(ledgerPath)
	opt.WritePoolRemotes = "m1,m2"
	opt.WritePoolDailySoftLimit = fs.SizeSuffix(10_000)

	specs := map[string]*writePoolMemberSpec{
		"m1": testMemberSpec(api, t, "m1", "fp-m1"),
		"m2": testMemberSpec(api, t, "m2", "fp-m2"),
	}
	f := newPoolTestFs(t, api, "gd", opt)
	newTestPool(t, api, clock, f, nil, specs)

	// Legacy bytes load intact with zeroed new counters.
	st := f.writePool.status()
	require.Len(t, st.Members, 2)
	assert.Equal(t, int64(500), st.Members[0].Uploaded24hBytes)
	assert.Equal(t, int64(0), st.Members[0].Uploaded24hCount)
	assert.Equal(t, int64(0), st.Members[0].CooldownCount)
	assert.Equal(t, int64(0), st.Members[0].FailureCount)

	// Abort must not increment failure or cooldown counts.
	_, lease, err := f.acquireWriteLease(context.Background(), 100)
	require.NoError(t, err)
	require.Equal(t, "m2", lease.member.name)
	lease.Abort()
	st = f.writePool.status()
	assert.Equal(t, int64(0), st.Members[1].FailureCount)
	assert.Equal(t, int64(0), st.Members[1].CooldownCount)

	// Successful uploads (including empty file) increment uploaded24hCount.
	_, err = putTestData(context.Background(), f, "f1.bin", bytes.Repeat([]byte("a"), 200))
	require.NoError(t, err)
	_, err = putTestData(context.Background(), f, "empty.bin", nil)
	require.NoError(t, err)
	st = f.writePool.status()
	assert.Equal(t, int64(200), st.Members[1].Uploaded24hBytes)
	assert.Equal(t, int64(2), st.Members[1].Uploaded24hCount)

	// Non-quota failure increments failureCount only.
	_, failLease, err := f.acquireWriteLease(context.Background(), 50)
	require.NoError(t, err)
	require.Equal(t, "m2", failLease.member.name)
	failLease.Complete(0, errors.New("network reset"))
	st = f.writePool.status()
	assert.Equal(t, int64(1), st.Members[1].FailureCount)
	assert.Equal(t, int64(0), st.Members[1].CooldownCount)

	// Quota trip on m2 increments both failureCount and cooldownCount.
	api.setHandler("m2", func(w http.ResponseWriter, r *http.Request) bool {
		_, _ = io.Copy(io.Discard, r.Body)
		writeGoogleError(w, http.StatusForbidden, "uploadLimitExceeded", "quota reached")
		return true
	})
	_, err = putTestData(context.Background(), f, "trip.bin", bytes.Repeat([]byte("b"), 128))
	require.Error(t, err)
	st = f.writePool.status()
	assert.Equal(t, "cooldown", st.Members[1].State)
	assert.Equal(t, int64(2), st.Members[1].FailureCount)
	assert.Equal(t, int64(1), st.Members[1].CooldownCount)

	// clearCooldown clears active cooldown window while keeping historical counters.
	require.NoError(t, f.writePool.clearCooldown("m2"))
	st = f.writePool.status()
	assert.Equal(t, "healthy", st.Members[1].State)
	assert.Equal(t, int64(2), st.Members[1].FailureCount)
	assert.Equal(t, int64(1), st.Members[1].CooldownCount)

	// Restarting from the persisted ledger preserves all counters and 24h counts.
	clock.Advance(time.Minute)
	fReloaded := newPoolTestFs(t, api, "gd", opt)
	newTestPool(t, api, clock, fReloaded, nil, map[string]*writePoolMemberSpec{
		"m1": testMemberSpec(api, t, "m1", "fp-m1"),
		"m2": testMemberSpec(api, t, "m2", "fp-m2"),
	})
	st2 := fReloaded.writePool.status()
	require.Len(t, st2.Members, 2)
	assert.Equal(t, int64(500), st2.Members[0].Uploaded24hBytes)
	assert.Equal(t, int64(200), st2.Members[1].Uploaded24hBytes)
	assert.Equal(t, int64(2), st2.Members[1].Uploaded24hCount)
	assert.Equal(t, int64(2), st2.Members[1].FailureCount)
	assert.Equal(t, int64(1), st2.Members[1].CooldownCount)
}

type cancelOnReadReader struct {
	cancel context.CancelFunc
	err    error
}

func (r *cancelOnReadReader) Read([]byte) (int, error) {
	r.cancel()
	return 0, r.err
}

func TestWritePoolContextCanceledDoesNotIncrementFailureCount(t *testing.T) {
	api := newMockDriveAPI(t)
	clock := newFakeClock()
	opt := defaultTestPoolOptions("off")
	opt.WritePoolRemotes = "m1,m2"
	opt.WritePoolDailySoftLimit = fs.SizeSuffix(10_000)
	f := newPoolTestFs(t, api, "gd", opt)
	specs := map[string]*writePoolMemberSpec{
		"m1": testMemberSpec(api, t, "m1", "fp-m1"),
		"m2": testMemberSpec(api, t, "m2", "fp-m2"),
	}
	wp := newTestPool(t, api, clock, f, nil, specs)

	// Direct and wrapped context.Canceled release reservations without bumping failureCount.
	_, l1, err := wp.acquireWriteLease(context.Background(), 100)
	require.NoError(t, err)
	require.Equal(t, "m1", l1.member.name)
	l1.Complete(0, context.Canceled)

	_, l2, err := wp.acquireWriteLease(context.Background(), 100)
	require.NoError(t, err)
	require.Equal(t, "m1", l2.member.name)
	l2.Complete(0, fmt.Errorf("upload interrupted: %w", context.Canceled))

	st := wp.status()
	m1 := findMemberStatus(t, st, "m1")
	assert.Equal(t, 0, m1.InFlight)
	assert.Equal(t, int64(0), m1.InFlightBytes)
	assert.Equal(t, int64(0), m1.FailureCount)
	assert.Equal(t, int64(0), m1.CooldownCount)
	assert.Equal(t, "healthy", m1.State)

	// End-to-end multipart upload canceled while in flight must not bump failureCount.
	reqStarted := make(chan struct{})
	releaseHandler := make(chan struct{})
	defer close(releaseHandler)
	api.setHandler("m1", func(w http.ResponseWriter, r *http.Request) bool {
		close(reqStarted)
		select {
		case <-r.Context().Done():
		case <-releaseHandler:
		}
		return true
	})
	cancelCtx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		_, putErr := putTestData(cancelCtx, f, "temp.mp-tmp-1", bytes.Repeat([]byte("x"), 128))
		errCh <- putErr
	}()
	<-reqStarted
	cancel()
	require.ErrorIs(t, <-errCh, context.Canceled)
	api.setHandler("m1", nil)

	m1 = findMemberStatus(t, wp.status(), "m1")
	assert.Equal(t, 0, m1.InFlight)
	assert.Equal(t, int64(0), m1.InFlightBytes)
	assert.Equal(t, int64(0), m1.FailureCount)

	// Resumable upload whose reader returns a non-context error after ctx is canceled
	// must still be treated as caller cancellation rather than a member failure.
	readerCtx, cancelReader := context.WithCancel(context.Background())
	largeSize := int64(minChunkSize) + 512
	_, err = f.PutUnchecked(
		readerCtx,
		&cancelOnReadReader{cancel: cancelReader, err: errors.New("file closed during rename")},
		newTestObjectInfo(f, "large.mp-tmp-2", largeSize),
	)
	require.Error(t, err)
	m1 = findMemberStatus(t, wp.status(), "m1")
	assert.Equal(t, 0, m1.InFlight)
	assert.Equal(t, int64(0), m1.InFlightBytes)
	assert.Equal(t, int64(0), m1.FailureCount)

	// DeadlineExceeded is a real timeout and still counts as a member failure.
	_, l3, err := wp.acquireWriteLease(context.Background(), 50)
	require.NoError(t, err)
	l3.Complete(0, context.DeadlineExceeded)
	assert.Equal(t, int64(1), findMemberStatus(t, wp.status(), l3.member.name).FailureCount)

	// A confirmed quota trip still records failure and cooldown even if ctx is canceled afterwards.
	_, tripLease, err := wp.acquireWriteLease(context.Background(), 64)
	require.NoError(t, err)
	tripLease.tripped.Store(true)
	canceledCtx, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	err = f.completeWriteLease(canceledCtx, tripLease, "quota.bin", nil, 64, errors.New("uploadLimitExceeded"))
	require.Error(t, err)
	mTrip := findMemberStatus(t, wp.status(), tripLease.member.name)
	assert.Equal(t, "cooldown", mTrip.State)
	assert.Equal(t, int64(1), mTrip.CooldownCount)
	assert.Equal(t, int64(2), mTrip.FailureCount)

	// Canceling a probe upload clears probeInFlight without bumping failureCount or clearing cooldown.
	wp.mu.Lock()
	for _, m := range wp.snapshot.Load().members {
		if m.name == "m2" {
			m.blockedAt = clock.Now()
			m.cooldownUntil = clock.Now().Add(24 * time.Hour)
		}
	}
	wp.mu.Unlock()
	clock.Advance(31 * time.Minute)
	_, probeLease, err := wp.acquireWriteLease(context.Background(), 64)
	require.NoError(t, err)
	require.True(t, probeLease.probe)
	beforeFails := findMemberStatus(t, wp.status(), probeLease.member.name).FailureCount
	probeLease.Complete(0, context.Canceled)
	mProbe := findMemberStatus(t, wp.status(), probeLease.member.name)
	assert.Equal(t, "cooldown", mProbe.State)
	assert.Equal(t, beforeFails, mProbe.FailureCount)
	assert.Equal(t, 0, mProbe.InFlight)
}
