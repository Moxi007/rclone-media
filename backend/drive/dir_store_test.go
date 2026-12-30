package drive

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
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
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/fs/object"
	"github.com/rclone/rclone/fs/rc"
	"github.com/rclone/rclone/lib/dircache"
	"github.com/rclone/rclone/lib/encoder"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/drive/v3"
	"google.golang.org/api/option"
)

type fakeDriveUploadSession struct {
	targetID   string // empty for create, non-empty for update
	meta       drive.File
	accumBytes []byte
}

type fakeDriveServer struct {
	t      *testing.T
	server *httptest.Server

	mu            sync.Mutex
	teamDriveID   string
	files         map[string]*drive.File
	fileOrder     []string
	changes       []*drive.Change
	sessions      map[string]*fakeDriveUploadSession
	seq           atomic.Int64
	filesListHits int
	listByParent  map[string]int
	changesHits   int
	tokenHits     int

	// Test hooks
	onFilesList    func(parentID, q string)
	failPatchID    string
	changesErrOnce *struct {
		status  int
		reason  string
		message string
	}
	changesPageSize int
}

func newFakeDriveServer(t *testing.T, teamDriveID string) *fakeDriveServer {
	t.Helper()
	if teamDriveID == "" {
		teamDriveID = "td-test"
	}
	s := &fakeDriveServer{
		t:            t,
		teamDriveID:  teamDriveID,
		files:        make(map[string]*drive.File),
		sessions:     make(map[string]*fakeDriveUploadSession),
		listByParent: make(map[string]int),
	}
	// Root folder entry
	s.files[teamDriveID] = &drive.File{
		Id:           teamDriveID,
		Name:         "SharedRoot",
		MimeType:     driveFolderType,
		ModifiedTime: "2026-01-01T00:00:00.000Z",
		CreatedTime:  "2026-01-01T00:00:00.000Z",
	}
	s.server = httptest.NewServer(http.HandlerFunc(s.serveHTTP))
	t.Cleanup(s.server.Close)
	return s
}

func cloneDriveFile(src *drive.File) *drive.File {
	if src == nil {
		return nil
	}
	cp := *src
	if src.Parents != nil {
		cp.Parents = append([]string(nil), src.Parents...)
	}
	if src.Spaces != nil {
		cp.Spaces = append([]string(nil), src.Spaces...)
	}
	if src.ShortcutDetails != nil {
		sd := *src.ShortcutDetails
		cp.ShortcutDetails = &sd
	}
	return &cp
}

func (s *fakeDriveServer) addFolder(id, parentID, name string) *drive.File {
	return s.addFile(&drive.File{
		Id:           id,
		Name:         name,
		MimeType:     driveFolderType,
		Parents:      []string{parentID},
		ModifiedTime: "2026-01-01T10:00:00.000Z",
		CreatedTime:  "2026-01-01T09:00:00.000Z",
	}, false)
}

func (s *fakeDriveServer) addMediaFile(id, parentID, name string, size int64, md5Hex string) *drive.File {
	if md5Hex == "" {
		sum := md5.Sum([]byte(id + ":" + name))
		md5Hex = hex.EncodeToString(sum[:])
	}
	return s.addFile(&drive.File{
		Id:           id,
		Name:         name,
		MimeType:     "video/x-matroska",
		Size:         size,
		Md5Checksum:  md5Hex,
		Parents:      []string{parentID},
		ModifiedTime: "2026-01-02T12:00:00.000Z",
		CreatedTime:  "2026-01-02T11:00:00.000Z",
	}, false)
}

func (s *fakeDriveServer) addFile(f *drive.File, recordChange bool) *drive.File {
	s.mu.Lock()
	defer s.mu.Unlock()
	if f.Id == "" {
		f.Id = fmt.Sprintf("auto-%d", s.seq.Add(1))
	}
	cp := cloneDriveFile(f)
	if _, exists := s.files[cp.Id]; !exists {
		s.fileOrder = append(s.fileOrder, cp.Id)
	}
	s.files[cp.Id] = cp
	if recordChange {
		s.changes = append(s.changes, &drive.Change{
			FileId: cp.Id,
			File:   cloneDriveFile(cp),
		})
	}
	return cloneDriveFile(cp)
}

func (s *fakeDriveServer) mutateRemoveChange(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.files, id)
	s.changes = append(s.changes, &drive.Change{
		FileId:  id,
		Removed: true,
		File:    nil,
	})
}

func (s *fakeDriveServer) mutateTrash(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if f, ok := s.files[id]; ok {
		f.Trashed = true
		f.ExplicitlyTrashed = true
		s.changes = append(s.changes, &drive.Change{
			FileId: id,
			File:   cloneDriveFile(f),
		})
	}
}

func (s *fakeDriveServer) mutateMoveAndRename(id, newParentID, newName string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f, ok := s.files[id]
	if !ok {
		return
	}
	if newParentID != "" {
		f.Parents = []string{newParentID}
	}
	if newName != "" {
		f.Name = newName
	}
	s.changes = append(s.changes, &drive.Change{
		FileId: id,
		File:   cloneDriveFile(f),
	})
}

func (s *fakeDriveServer) resetCounters() {
	s.mu.Lock()
	s.filesListHits = 0
	s.listByParent = make(map[string]int)
	s.changesHits = 0
	s.tokenHits = 0
	s.mu.Unlock()
}

func (s *fakeDriveServer) getFilesListHits() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.filesListHits
}

func (s *fakeDriveServer) getParentListHits(parentID string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.listByParent[parentID]
}

var (
	reParentQuery  = regexp.MustCompile(`'([^']+)' in parents`)
	reNameQuery    = regexp.MustCompile(`name='((?:\\.|[^'\\])*)'`)
	reMimeEqQuery  = regexp.MustCompile(`mimeType='([^']+)'`)
	reMimeNeqQuery = regexp.MustCompile(`mimeType!='([^']+)'`)
	reTrashedTrue  = regexp.MustCompile(`trashed=true`)
	reTrashedFalse = regexp.MustCompile(`trashed=false`)
)

func unescapeDriveQueryString(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			i++
			b.WriteByte(s[i])
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func (s *fakeDriveServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	rawPath := r.URL.Path
	switch {
	case strings.HasPrefix(rawPath, "/upload-session/"):
		s.handleUploadChunk(w, r)
		return

	case strings.HasPrefix(rawPath, "/upload/drive/v3/files"), strings.HasPrefix(rawPath, "/upload/files"):
		s.handleUpload(w, r)
		return
	}

	p := strings.TrimPrefix(rawPath, "/drive/v3")
	switch {
	case r.Method == http.MethodGet && p == "/changes/startPageToken":
		s.mu.Lock()
		s.tokenHits++
		tok := strconv.Itoa(len(s.changes) + 1)
		s.mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]any{"startPageToken": tok})
		return

	case r.Method == http.MethodGet && p == "/changes":
		s.handleChangesList(w, r)
		return

	case r.Method == http.MethodGet && strings.HasPrefix(p, "/drives/"):
		id := strings.TrimPrefix(p, "/drives/")
		writeJSON(w, http.StatusOK, map[string]any{"id": id, "name": "SharedDrive"})
		return

	case r.Method == http.MethodGet && p == "/files":
		s.handleFilesList(w, r)
		return

	case r.Method == http.MethodPost && p == "/files":
		s.handleFilesCreateMeta(w, r)
		return

	case strings.HasPrefix(p, "/files/"):
		rest := strings.TrimPrefix(p, "/files/")
		if strings.HasSuffix(rest, "/copy") && r.Method == http.MethodPost {
			id := strings.TrimSuffix(rest, "/copy")
			s.handleFilesCopy(w, r, id)
			return
		}
		switch r.Method {
		case http.MethodGet:
			s.handleFilesGet(w, rest)
		case http.MethodPatch:
			s.handleFilesPatch(w, r, rest)
		case http.MethodDelete:
			s.handleFilesDelete(w, rest)
		default:
			http.Error(w, "unsupported method", http.StatusMethodNotAllowed)
		}
		return
	}
	http.NotFound(w, r)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *fakeDriveServer) handleChangesList(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.changesHits++
	if s.changesErrOnce != nil {
		e := s.changesErrOnce
		s.changesErrOnce = nil
		s.mu.Unlock()
		writeGoogleError(w, e.status, e.reason, e.message)
		return
	}
	pageTokenStr := r.URL.Query().Get("pageToken")
	idx, err := strconv.Atoi(pageTokenStr)
	if err != nil || idx < 1 || idx > len(s.changes)+1 {
		s.mu.Unlock()
		writeGoogleError(w, http.StatusGone, "invalid", "Invalid Value for pageToken")
		return
	}
	start := idx - 1
	end := len(s.changes)
	pageSize := s.changesPageSize
	if pageSize > 0 && start+pageSize < end {
		end = start + pageSize
	}
	out := make([]*drive.Change, 0, end-start)
	for _, ch := range s.changes[start:end] {
		out = append(out, &drive.Change{
			FileId:  ch.FileId,
			Removed: ch.Removed,
			File:    cloneDriveFile(ch.File),
		})
	}
	resp := &drive.ChangeList{Changes: out}
	if end < len(s.changes) {
		resp.NextPageToken = strconv.Itoa(end + 1)
	} else {
		resp.NewStartPageToken = strconv.Itoa(len(s.changes) + 1)
	}
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, resp)
}

func (s *fakeDriveServer) handleFilesList(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query().Get("q")
	parentID := ""
	if m := reParentQuery.FindStringSubmatch(q); len(m) == 2 {
		parentID = m[1]
	}

	s.mu.Lock()
	s.filesListHits++
	if parentID != "" {
		s.listByParent[parentID]++
	}
	hook := s.onFilesList
	s.mu.Unlock()

	if hook != nil {
		hook(parentID, q)
	}

	var nameFilter string
	hasName := false
	if m := reNameQuery.FindStringSubmatch(q); len(m) == 2 {
		nameFilter = unescapeDriveQueryString(m[1])
		hasName = true
	}
	mimeEq := ""
	if m := reMimeEqQuery.FindStringSubmatch(q); len(m) == 2 {
		mimeEq = m[1]
	}
	mimeNeq := ""
	if m := reMimeNeqQuery.FindStringSubmatch(q); len(m) == 2 {
		mimeNeq = m[1]
	}
	wantTrashedTrue := reTrashedTrue.MatchString(q)
	wantTrashedFalse := reTrashedFalse.MatchString(q)

	s.mu.Lock()
	var matched []*drive.File
	for _, id := range s.fileOrder {
		f, ok := s.files[id]
		if !ok || id == s.teamDriveID {
			continue
		}
		if wantTrashedFalse && f.Trashed {
			continue
		}
		if wantTrashedTrue && !f.Trashed {
			continue
		}
		if parentID != "" {
			hasParent := false
			for _, pid := range f.Parents {
				if pid == parentID {
					hasParent = true
					break
				}
			}
			if !hasParent {
				continue
			}
		}
		if hasName && f.Name != nameFilter {
			continue
		}
		if mimeEq != "" && f.MimeType != mimeEq {
			continue
		}
		if mimeNeq != "" && f.MimeType == mimeNeq {
			continue
		}
		matched = append(matched, cloneDriveFile(f))
	}
	s.mu.Unlock()

	writeJSON(w, http.StatusOK, &drive.FileList{Files: matched})
}

func (s *fakeDriveServer) handleFilesGet(w http.ResponseWriter, id string) {
	s.mu.Lock()
	f, ok := s.files[id]
	var cp *drive.File
	if ok {
		cp = cloneDriveFile(f)
	}
	s.mu.Unlock()
	if !ok {
		writeGoogleError(w, http.StatusNotFound, "notFound", "File not found")
		return
	}
	writeJSON(w, http.StatusOK, cp)
}

func (s *fakeDriveServer) handleFilesCreateMeta(w http.ResponseWriter, r *http.Request) {
	var req drive.File
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.ModifiedTime == "" {
		req.ModifiedTime = time.Now().UTC().Format(timeFormatOut)
	}
	if req.CreatedTime == "" {
		req.CreatedTime = req.ModifiedTime
	}
	created := s.addFile(&req, true)
	writeJSON(w, http.StatusOK, created)
}

func (s *fakeDriveServer) handleFilesCopy(w http.ResponseWriter, r *http.Request, srcID string) {
	var req drive.File
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	src, ok := s.files[srcID]
	if !ok {
		s.mu.Unlock()
		writeGoogleError(w, http.StatusNotFound, "notFound", "Source not found")
		return
	}
	cp := cloneDriveFile(src)
	cp.Id = fmt.Sprintf("copy-%d", s.seq.Add(1))
	if req.Name != "" {
		cp.Name = req.Name
	}
	if len(req.Parents) > 0 {
		cp.Parents = append([]string(nil), req.Parents...)
	}
	if req.ModifiedTime != "" {
		cp.ModifiedTime = req.ModifiedTime
	}
	s.files[cp.Id] = cp
	s.fileOrder = append(s.fileOrder, cp.Id)
	s.changes = append(s.changes, &drive.Change{FileId: cp.Id, File: cloneDriveFile(cp)})
	out := cloneDriveFile(cp)
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, out)
}

func (s *fakeDriveServer) handleFilesPatch(w http.ResponseWriter, r *http.Request, id string) {
	var req map[string]any
	body, _ := io.ReadAll(r.Body)
	if len(body) > 0 {
		_ = json.Unmarshal(body, &req)
	}

	s.mu.Lock()
	if s.failPatchID != "" && s.failPatchID == id {
		s.mu.Unlock()
		writeGoogleError(w, http.StatusInternalServerError, "backendError", "injected patch failure")
		return
	}
	f, ok := s.files[id]
	if !ok {
		s.mu.Unlock()
		writeGoogleError(w, http.StatusNotFound, "notFound", "File not found")
		return
	}
	if v, ok := req["name"].(string); ok && v != "" {
		f.Name = v
	}
	if v, ok := req["modifiedTime"].(string); ok && v != "" {
		f.ModifiedTime = v
	}
	if v, ok := req["trashed"].(bool); ok {
		f.Trashed = v
		f.ExplicitlyTrashed = v
	}
	if rm := r.URL.Query().Get("removeParents"); rm != "" {
		rmSet := make(map[string]struct{})
		for _, p := range strings.Split(rm, ",") {
			if p != "" {
				rmSet[p] = struct{}{}
			}
		}
		kept := f.Parents[:0]
		for _, p := range f.Parents {
			if _, drop := rmSet[p]; !drop {
				kept = append(kept, p)
			}
		}
		f.Parents = kept
	}
	if add := r.URL.Query().Get("addParents"); add != "" {
		for _, p := range strings.Split(add, ",") {
			if p == "" {
				continue
			}
			exists := false
			for _, cur := range f.Parents {
				if cur == p {
					exists = true
					break
				}
			}
			if !exists {
				f.Parents = append(f.Parents, p)
			}
		}
	}
	s.changes = append(s.changes, &drive.Change{FileId: f.Id, File: cloneDriveFile(f)})
	out := cloneDriveFile(f)
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, out)
}

func (s *fakeDriveServer) handleFilesDelete(w http.ResponseWriter, id string) {
	s.mutateRemoveChange(id)
	w.WriteHeader(http.StatusNoContent)
}

func (s *fakeDriveServer) handleUpload(w http.ResponseWriter, r *http.Request) {
	targetID := r.URL.Path
	targetID = strings.TrimPrefix(targetID, "/upload/drive/v3/files")
	targetID = strings.TrimPrefix(targetID, "/upload/files")
	targetID = strings.TrimPrefix(targetID, "/")
	uploadType := r.URL.Query().Get("uploadType")

	if uploadType == "resumable" {
		var meta drive.File
		_ = json.NewDecoder(r.Body).Decode(&meta)
		sessID := fmt.Sprintf("sess-%d", s.seq.Add(1))
		s.mu.Lock()
		s.sessions[sessID] = &fakeDriveUploadSession{targetID: targetID, meta: meta}
		s.mu.Unlock()
		w.Header().Set("Location", s.server.URL+"/upload-session/"+sessID)
		w.WriteHeader(http.StatusOK)
		return
	}

	// Multipart or media upload
	body, _ := io.ReadAll(r.Body)
	var meta drive.File
	var payload []byte
	mediaType, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err == nil && strings.HasPrefix(mediaType, "multipart/") {
		mr := multipart.NewReader(bytes.NewReader(body), params["boundary"])
		for {
			part, err := mr.NextPart()
			if err != nil {
				break
			}
			partData, _ := io.ReadAll(part)
			if strings.HasPrefix(part.Header.Get("Content-Type"), "application/json") {
				_ = json.Unmarshal(partData, &meta)
			} else {
				payload = partData
			}
		}
	} else {
		payload = body
	}
	out := s.commitUpload(targetID, meta, payload)
	writeJSON(w, http.StatusOK, out)
}

func (s *fakeDriveServer) handleUploadChunk(w http.ResponseWriter, r *http.Request) {
	sessID := strings.TrimPrefix(r.URL.Path, "/upload-session/")
	body, _ := io.ReadAll(r.Body)
	total, _, end := parseContentRange(r.Header.Get("Content-Range"))

	s.mu.Lock()
	sess, ok := s.sessions[sessID]
	if !ok {
		s.mu.Unlock()
		http.NotFound(w, r)
		return
	}
	sess.accumBytes = append(sess.accumBytes, body...)
	if total >= 0 && end+1 < total {
		s.mu.Unlock()
		w.WriteHeader(statusResumeIncomplete)
		return
	}
	targetID := sess.targetID
	meta := sess.meta
	payload := append([]byte(nil), sess.accumBytes...)
	delete(s.sessions, sessID)
	s.mu.Unlock()

	out := s.commitUpload(targetID, meta, payload)
	writeJSON(w, http.StatusOK, out)
}

func (s *fakeDriveServer) commitUpload(targetID string, meta drive.File, payload []byte) *drive.File {
	sum := md5.Sum(payload)
	md5Hex := hex.EncodeToString(sum[:])

	s.mu.Lock()
	defer s.mu.Unlock()
	if targetID != "" {
		if existing, ok := s.files[targetID]; ok {
			existing.Size = int64(len(payload))
			existing.Md5Checksum = md5Hex
			if meta.ModifiedTime != "" {
				existing.ModifiedTime = meta.ModifiedTime
			}
			if meta.Name != "" {
				existing.Name = meta.Name
			}
			s.changes = append(s.changes, &drive.Change{FileId: existing.Id, File: cloneDriveFile(existing)})
			return cloneDriveFile(existing)
		}
	}
	if meta.Id == "" {
		meta.Id = fmt.Sprintf("up-%d", s.seq.Add(1))
	}
	if meta.MimeType == "" {
		meta.MimeType = "application/octet-stream"
	}
	meta.Size = int64(len(payload))
	meta.Md5Checksum = md5Hex
	if meta.ModifiedTime == "" {
		meta.ModifiedTime = time.Now().UTC().Format(timeFormatOut)
	}
	if meta.CreatedTime == "" {
		meta.CreatedTime = meta.ModifiedTime
	}
	cp := cloneDriveFile(&meta)
	s.files[cp.Id] = cp
	s.fileOrder = append(s.fileOrder, cp.Id)
	s.changes = append(s.changes, &drive.Change{FileId: cp.Id, File: cloneDriveFile(cp)})
	return cloneDriveFile(cp)
}

func newDirStoreTestFs(t *testing.T, srv *fakeDriveServer, name, root string, opt Options, clock *fakeClock) *Fs {
	t.Helper()
	if name == "" {
		name = "gd"
	}
	if opt.TeamDriveID == "" {
		opt.TeamDriveID = srv.teamDriveID
	}
	if opt.Enc == 0 {
		opt.Enc = encoder.Standard
	}
	if opt.UploadCutoff == 0 {
		opt.UploadCutoff = fs.SizeSuffix(minChunkSize)
	}
	if opt.ChunkSize == 0 {
		opt.ChunkSize = fs.SizeSuffix(minChunkSize)
	}
	if opt.V2DownloadMinSize == 0 {
		opt.V2DownloadMinSize = fs.SizeSuffix(-1)
	}
	if opt.ListChunk == 0 {
		opt.ListChunk = 1000
	}
	opt.PacerMinSleep = fs.Duration(time.Microsecond)
	opt.PacerBurst = 100

	client := srv.server.Client()
	svc, err := drive.NewService(
		context.Background(),
		option.WithHTTPClient(client),
		option.WithEndpoint(srv.server.URL+"/"),
	)
	require.NoError(t, err)

	f := &Fs{
		name:            name,
		root:            strings.Trim(root, "/"),
		opt:             opt,
		client:          client,
		svc:             svc,
		pacer:           newTestPacer(),
		permissionsMu:   new(sync.Mutex),
		permissions:     make(map[string]*drive.Permission),
		dirResourceKeys: new(sync.Map),
		uploadBaseURL:   srv.server.URL + "/upload/drive/v3/files",
		isTeamDrive:     opt.TeamDriveID != "",
	}
	f.features = (&fs.Features{}).Fill(context.Background(), f)
	if f.opt.RootFolderID != "" {
		f.rootFolderID = f.opt.RootFolderID
	} else {
		f.rootFolderID = f.opt.TeamDriveID
	}
	f.dirCache = dircache.New(f.root, f.rootFolderID, f)
	require.NoError(t, f.dirCache.FindRoot(context.Background(), false))
	require.NoError(t, f.initDirStore(context.Background()))
	if f.dirStore != nil && clock != nil {
		f.dirStore.mu.Lock()
		f.dirStore.nowFn = clock.Now
		f.dirStore.mu.Unlock()
	}
	t.Cleanup(func() {
		_ = f.Shutdown(context.Background())
	})
	return f
}

func listEntries(t *testing.T, ctx context.Context, f *Fs, dir string) fs.DirEntries {
	t.Helper()
	var out fs.DirEntries
	err := f.ListP(ctx, dir, func(entries fs.DirEntries) error {
		out = append(out, entries...)
		return nil
	})
	require.NoError(t, err)
	return out
}

func entryNames(entries fs.DirEntries) []string {
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, filepath.Base(e.Remote()))
	}
	return names
}

func TestDirStoreSnapshotCodecAndValidation(t *testing.T) {
	ctx := context.Background()
	snapPath := filepath.Join(t.TempDir(), "snap.zst")

	// Round-trip valid snapshot.
	orig := &persistedDirSnapshot{
		Version:           dirStoreVersion,
		TeamDriveID:       "td-codec",
		RootPath:          "",
		RootFolderID:      "td-codec",
		ConfigFingerprint: "fp-1",
		StartPageToken:    "42",
		SavedAt:           time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC),
		Dirs: map[string]*persistedCachedDir{
			"td-codec": {
				LoadedAt: 1700000000,
				Entries: []cachedDriveFile{
					{ID: "f1", Name: "movie.mkv", MimeType: "video/x-matroska", Size: 1234, Md5Checksum: "abcd"},
				},
			},
		},
		DirPaths: map[string]string{"Movies": "d1"},
	}
	require.NoError(t, writeDirStoreSnapshot(snapPath, orig))

	loaded, err := readDirStoreSnapshot(snapPath)
	require.NoError(t, err)
	assert.Equal(t, orig.StartPageToken, loaded.StartPageToken)
	assert.Equal(t, orig.Dirs["td-codec"].Entries, loaded.Dirs["td-codec"].Entries)
	assert.Equal(t, orig.DirPaths, loaded.DirPaths)

	// Corrupt byte -> checksum mismatch.
	raw, err := os.ReadFile(snapPath)
	require.NoError(t, err)
	corruptPath := filepath.Join(t.TempDir(), "corrupt.zst")
	corrupt := append([]byte(nil), raw...)
	corrupt[len(corrupt)-1] ^= 0xFF
	require.NoError(t, os.WriteFile(corruptPath, corrupt, 0o600))
	_, err = readDirStoreSnapshot(corruptPath)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "checksum mismatch")

	// Truncated file -> error.
	truncPath := filepath.Join(t.TempDir(), "trunc.zst")
	require.NoError(t, os.WriteFile(truncPath, raw[:10], 0o600))
	_, err = readDirStoreSnapshot(truncPath)
	require.Error(t, err)

	// Startup with corrupted snapshot auto-discards and activates fresh token.
	srv := newFakeDriveServer(t, "td-corrupt")
	srv.addMediaFile("f1", "td-corrupt", "ep1.mkv", 100, "")
	f := newDirStoreTestFs(t, srv, "gdcorrupt", "", Options{
		DirCachePersistPath:     corruptPath,
		DirCachePersistInterval: 0,
	}, nil)
	require.NotNil(t, f.dirStore)
	assert.True(t, f.dirStore.isReady())
	entries := listEntries(t, ctx, f, "")
	assert.Equal(t, []string{"ep1.mkv"}, entryNames(entries))
	require.NoError(t, f.Shutdown(ctx))

	// Fingerprint change (e.g. SkipChecksumGphotos changed) discards snapshot.
	fpPath := filepath.Join(t.TempDir(), "fp.zst")
	f1 := newDirStoreTestFs(t, srv, "gdfp1", "", Options{
		DirCachePersistPath:     fpPath,
		DirCachePersistInterval: 0,
	}, nil)
	_ = listEntries(t, ctx, f1, "")
	require.NoError(t, f1.Shutdown(ctx))

	srv.resetCounters()
	f2 := newDirStoreTestFs(t, srv, "gdfp2", "", Options{
		DirCachePersistPath:     fpPath,
		DirCachePersistInterval: 0,
		SkipChecksumGphotos:     true,
	}, nil)
	require.NotNil(t, f2.dirStore)
	assert.Equal(t, 0, f2.dirStore.status().CachedDirs, "config fingerprint mismatch must discard snapshot")
	require.NoError(t, f2.Shutdown(ctx))

	// Snapshot exceeding max_age is discarded.
	agePath := filepath.Join(t.TempDir(), "age.zst")
	oldSnap := *orig
	oldSnap.TeamDriveID = "td-corrupt"
	oldSnap.RootFolderID = "td-corrupt"
	oldSnap.SavedAt = time.Now().UTC().Add(-48 * time.Hour)
	// Write with matching fingerprint by saving from real Fs then rewriting SavedAt.
	fAge1 := newDirStoreTestFs(t, srv, "gdage1", "", Options{
		DirCachePersistPath:     agePath,
		DirCachePersistInterval: 0,
	}, nil)
	_ = listEntries(t, ctx, fAge1, "")
	require.NoError(t, fAge1.Shutdown(ctx))
	loadedAge, err := readDirStoreSnapshot(agePath)
	require.NoError(t, err)
	loadedAge.SavedAt = time.Now().UTC().Add(-72 * time.Hour)
	require.NoError(t, writeDirStoreSnapshot(agePath, loadedAge))

	fAge2 := newDirStoreTestFs(t, srv, "gdage2", "", Options{
		DirCachePersistPath:     agePath,
		DirCachePersistInterval: 0,
		DirCachePersistMaxAge:   fs.Duration(24 * time.Hour),
	}, nil)
	assert.Equal(t, 0, fAge2.dirStore.status().CachedDirs, "expired snapshot must be discarded")
	require.NoError(t, fAge2.Shutdown(ctx))
}

func TestDirStoreRestartHydrationAndZeroAPIHits(t *testing.T) {
	ctx := context.Background()
	srv := newFakeDriveServer(t, "td-hydrate")
	srv.addFolder("d-media", "td-hydrate", "Media")
	srv.addFolder("d-movies", "d-media", "Movies")
	srv.addFolder("d-avatar", "d-movies", "Avatar (2009)")
	srv.addMediaFile("f-avatar", "d-avatar", "avatar.mkv", 4096, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")

	persistPath := filepath.Join(t.TempDir(), "hydrate.zst")
	f1 := newDirStoreTestFs(t, srv, "gdhyd", "", Options{
		DirCachePersistPath:     persistPath,
		DirCachePersistInterval: 0,
	}, nil)

	// Warm all levels.
	assert.Equal(t, []string{"Media"}, entryNames(listEntries(t, ctx, f1, "")))
	assert.Equal(t, []string{"Movies"}, entryNames(listEntries(t, ctx, f1, "Media")))
	assert.Equal(t, []string{"Avatar (2009)"}, entryNames(listEntries(t, ctx, f1, "Media/Movies")))
	assert.Equal(t, []string{"avatar.mkv"}, entryNames(listEntries(t, ctx, f1, "Media/Movies/Avatar (2009)")))
	require.NoError(t, f1.Shutdown(ctx))

	// Restart into brand new Fs instance: zero Files.List calls allowed!
	srv.resetCounters()
	f2 := newDirStoreTestFs(t, srv, "gdhyd", "", Options{
		DirCachePersistPath:     persistPath,
		DirCachePersistInterval: 0,
	}, nil)
	assert.Equal(t, 1, srv.changesHits, "startup must replay changes.list once")
	assert.Equal(t, 0, srv.getFilesListHits(), "startup hydration must not call files.list")

	// ListP, FindLeaf, NewObject all served from hydrated snapshot with 0 files.list calls.
	assert.Equal(t, []string{"Media"}, entryNames(listEntries(t, ctx, f2, "")))
	assert.Equal(t, []string{"avatar.mkv"}, entryNames(listEntries(t, ctx, f2, "Media/Movies/Avatar (2009)")))

	leafID, found, err := f2.FindLeaf(ctx, "d-movies", "Avatar (2009)")
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, "d-avatar", leafID)

	obj, err := f2.NewObject(ctx, "Media/Movies/Avatar (2009)/avatar.mkv")
	require.NoError(t, err)
	assert.Equal(t, int64(4096), obj.Size())
	md5Val, err := obj.Hash(ctx, hash.MD5)
	require.NoError(t, err)
	assert.Equal(t, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", md5Val)

	_, err = f2.NewObject(ctx, "Media/Movies/Avatar (2009)/missing.mkv")
	assert.ErrorIs(t, err, fs.ErrorObjectNotFound)

	assert.Equal(t, 0, srv.getFilesListHits(), "all post-restart lookups must hit cache with 0 files.list calls")
	assert.GreaterOrEqual(t, f2.dirStore.status().Hits, int64(5))
}

func TestDirStoreFieldParityAndDuplicates(t *testing.T) {
	ctx := context.Background()
	srv := newFakeDriveServer(t, "td-parity")
	srv.addFile(&drive.File{
		Id:           "d-sub",
		Name:         "Sub",
		MimeType:     driveFolderType,
		Parents:      []string{"td-parity"},
		ModifiedTime: "2026-02-01T08:30:00.000Z",
		CreatedTime:  "2026-01-01T08:30:00.000Z",
		ResourceKey:  "rk-dir-1",
	}, false)
	srv.addFile(&drive.File{
		Id:             "f-photo",
		Name:           "photo.jpg",
		MimeType:       "image/jpeg",
		Size:           2048,
		Md5Checksum:    "11111111111111111111111111111111",
		Sha1Checksum:   "2222222222222222222222222222222222222222",
		Sha256Checksum: "3333333333333333333333333333333333333333333333333333333333333333",
		ModifiedTime:   "2026-02-02T09:00:00.000Z",
		CreatedTime:    "2026-02-01T09:00:00.000Z",
		Parents:        []string{"td-parity"},
		ResourceKey:    "rk-file-1",
		Spaces:         []string{"photos"},
	}, false)
	// Duplicate filenames preserving order.
	srv.addMediaFile("f-dup-1", "td-parity", "dup.mkv", 100, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	srv.addMediaFile("f-dup-2", "td-parity", "dup.mkv", 200, "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")

	persistPath := filepath.Join(t.TempDir(), "parity.zst")
	opt := Options{
		DirCachePersistPath:     persistPath,
		DirCachePersistInterval: 0,
		SkipChecksumGphotos:     true,
	}
	f1 := newDirStoreTestFs(t, srv, "gdpar", "", opt, nil)
	liveEntries := listEntries(t, ctx, f1, "")
	require.Len(t, liveEntries, 4)

	// Second ListP hits cache.
	srv.resetCounters()
	cachedEntries := listEntries(t, ctx, f1, "")
	assert.Equal(t, 0, srv.getFilesListHits())
	require.Len(t, cachedEntries, len(liveEntries))

	for i := range liveEntries {
		assert.Equal(t, liveEntries[i].Remote(), cachedEntries[i].Remote())
		assert.Equal(t, liveEntries[i].Size(), cachedEntries[i].Size())
		assert.Equal(t, liveEntries[i].ModTime(ctx), cachedEntries[i].ModTime(ctx))
		liveID, ok1 := liveEntries[i].(fs.IDer)
		cachedID, ok2 := cachedEntries[i].(fs.IDer)
		require.Equal(t, ok1, ok2)
		if ok1 {
			assert.Equal(t, liveID.ID(), cachedID.ID())
		}
		if liveObj, ok := liveEntries[i].(fs.Object); ok {
			cachedObj := cachedEntries[i].(fs.Object)
			for _, ht := range []hash.Type{hash.MD5, hash.SHA1, hash.SHA256} {
				h1, err1 := liveObj.Hash(ctx, ht)
				h2, err2 := cachedObj.Hash(ctx, ht)
				assert.Equal(t, err1, err2)
				assert.Equal(t, h1, h2, "hash mismatch for %s (%v)", liveObj.Remote(), ht)
			}
			// Verify SkipChecksumGphotos returns empty hash for photo.jpg in both live and cached.
			if liveObj.Remote() == "photo.jpg" {
				h, err := cachedObj.Hash(ctx, hash.MD5)
				require.NoError(t, err)
				assert.Empty(t, h, "SkipChecksumGphotos must suppress MD5 for photos space entry")
			}
		}
	}
	// Verify resource key stored in dirResourceKeys after restart hydration + cached ListP.
	require.NoError(t, f1.Shutdown(ctx))
	f2 := newDirStoreTestFs(t, srv, "gdpar", "", opt, nil)
	_ = listEntries(t, ctx, f2, "")
	rk, ok := f2.dirResourceKeys.Load("d-sub")
	assert.True(t, ok)
	assert.Equal(t, "rk-dir-1", rk)
}

func TestDirStoreStartupAndOngoingChangesReplay(t *testing.T) {
	ctx := context.Background()
	srv := newFakeDriveServer(t, "td-changes")
	srv.addFolder("d-a", "td-changes", "DirA")
	srv.addFolder("d-b", "td-changes", "DirB")
	srv.addFolder("d-c", "td-changes", "DirC")
	srv.addFolder("d-sub", "d-a", "Sub")
	srv.addFolder("d-deep", "d-sub", "Deep")
	srv.addMediaFile("f-del", "d-a", "delete-me.mkv", 10, "")
	srv.addMediaFile("f-trash", "d-a", "trash-me.mkv", 20, "")
	srv.addMediaFile("f-move", "d-a", "move-me.mkv", 30, "")
	srv.addMediaFile("f-deep", "d-deep", "deep.mkv", 40, "")
	srv.addMediaFile("f-stay", "d-c", "stay.mkv", 50, "")

	persistPath := filepath.Join(t.TempDir(), "changes.zst")
	opt := Options{
		DirCachePersistPath:     persistPath,
		DirCachePersistInterval: 0,
	}
	f1 := newDirStoreTestFs(t, srv, "gdchg", "", opt, nil)
	_ = listEntries(t, ctx, f1, "")
	_ = listEntries(t, ctx, f1, "DirA")
	_ = listEntries(t, ctx, f1, "DirB")
	_ = listEntries(t, ctx, f1, "DirC")
	_ = listEntries(t, ctx, f1, "DirA/Sub")
	_ = listEntries(t, ctx, f1, "DirA/Sub/Deep")
	require.NoError(t, f1.Shutdown(ctx))

	// Offline changes across multiple pages:
	srv.changesPageSize = 2
	srv.addFile(&drive.File{
		Id: "f-new", Name: "new.mkv", MimeType: "video/x-matroska", Size: 99,
		Md5Checksum: "cccccccccccccccccccccccccccccccc", Parents: []string{"d-b"},
		ModifiedTime: "2026-01-03T00:00:00.000Z",
	}, true)
	srv.mutateRemoveChange("f-del")
	srv.mutateTrash("f-trash")
	srv.mutateMoveAndRename("f-move", "d-b", "moved.mkv")
	srv.mutateMoveAndRename("d-sub", "d-b", "SubMoved")

	srv.resetCounters()
	f2 := newDirStoreTestFs(t, srv, "gdchg", "", opt, nil)
	assert.GreaterOrEqual(t, srv.changesHits, 2, "must paginate multi-page changes.list")
	assert.Equal(t, int64(5), f2.dirStore.status().LastReplayChanges)

	// Unrelated DirC stays cached (0 files.list calls!).
	assert.Equal(t, []string{"stay.mkv"}, entryNames(listEntries(t, ctx, f2, "DirC")))
	assert.Equal(t, 0, srv.getParentListHits("d-c"), "unrelated DirC must remain cached after replay")

	// DirA and DirB reflect all offline mutations.
	assert.Empty(t, listEntries(t, ctx, f2, "DirA"))
	dirBNames := entryNames(listEntries(t, ctx, f2, "DirB"))
	assert.ElementsMatch(t, []string{"new.mkv", "moved.mkv", "SubMoved"}, dirBNames)

	// Old path DirA/Sub must have been flushed from dircache.
	_, err := f2.List(ctx, "DirA/Sub")
	assert.ErrorIs(t, err, fs.ErrorDirNotFound)
	assert.Equal(t, []string{"deep.mkv"}, entryNames(listEntries(t, ctx, f2, "DirB/SubMoved/Deep")))

	// Ongoing pollChanges notifies VFS paths and recovers cleanly from 410 expired token.
	srv.changesPageSize = 0
	srv.addFile(&drive.File{
		Id: "f-live", Name: "live.mkv", MimeType: "video/x-matroska", Size: 77,
		Md5Checksum: "dddddddddddddddddddddddddddddddd", Parents: []string{"d-c"},
		ModifiedTime: "2026-01-04T00:00:00.000Z",
	}, true)

	var notified []string
	n, err := f2.dirStore.pollChanges(ctx, f2, func(p string, et fs.EntryType) {
		notified = append(notified, fmt.Sprintf("%s:%d", p, et))
	})
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assert.Contains(t, notified, fmt.Sprintf("DirC/live.mkv:%d", fs.EntryObject))
	assert.ElementsMatch(t, []string{"stay.mkv", "live.mkv"}, entryNames(listEntries(t, ctx, f2, "DirC")))

	// Inject HTTP 410 Gone mid-run -> store resets cache, notifies cached paths, and re-syncs token.
	srv.mu.Lock()
	srv.changesErrOnce = &struct {
		status  int
		reason  string
		message string
	}{status: http.StatusGone, reason: "invalid", message: "pageToken expired"}
	srv.mu.Unlock()

	var resetNotified []string
	_, err = f2.dirStore.pollChanges(ctx, f2, func(p string, et fs.EntryType) {
		resetNotified = append(resetNotified, p)
	})
	require.NoError(t, err)
	assert.True(t, f2.dirStore.isReady())
	assert.Equal(t, 0, f2.dirStore.status().CachedDirs, "410 expired token must wipe cached dirs")
	assert.Contains(t, resetNotified, "")
	assert.Contains(t, resetNotified, "DirC")
}

func TestDirStoreShortcutsAndGoogleDocsFallback(t *testing.T) {
	ctx := context.Background()
	srv := newFakeDriveServer(t, "td-fallback")
	srv.addFolder("d-media", "td-fallback", "Media")
	srv.addFolder("d-gdoc", "td-fallback", "Docs")
	srv.addFolder("d-sc", "td-fallback", "Shortcuts")
	srv.addMediaFile("f-ok", "d-media", "film.mkv", 1024, "")
	// Google Doc (no md5Checksum)
	srv.addFile(&drive.File{
		Id: "f-doc", Name: "Notes", MimeType: "application/vnd.google-apps.document",
		Parents: []string{"d-gdoc"}, ModifiedTime: "2026-01-01T00:00:00.000Z",
	}, false)
	// Shortcut pointing to regular .mkv file (resolveShortcut rewrites it to regular file!).
	srv.addFile(&drive.File{
		Id: "sc-1", Name: "link-to-film.mkv", MimeType: shortcutMimeType,
		Parents:         []string{"d-sc"},
		ShortcutDetails: &drive.FileShortcutDetails{TargetId: "f-ok", TargetMimeType: "video/x-matroska"},
		ModifiedTime:    "2026-01-01T00:00:00.000Z",
	}, false)

	for _, skipShortcuts := range []bool{false, true} {
		t.Run(fmt.Sprintf("skipShortcuts=%v", skipShortcuts), func(t *testing.T) {
			persistPath := filepath.Join(t.TempDir(), fmt.Sprintf("fb-%v.zst", skipShortcuts))
			f := newDirStoreTestFs(t, srv, fmt.Sprintf("gdfb%v", skipShortcuts), "", Options{
				DirCachePersistPath:     persistPath,
				DirCachePersistInterval: 0,
				SkipShortcuts:           skipShortcuts,
				SkipGdocs:               false,
			}, nil)

			// List all three dirs once.
			_ = listEntries(t, ctx, f, "")
			_ = listEntries(t, ctx, f, "Media")
			_ = listEntries(t, ctx, f, "Docs")
			_ = listEntries(t, ctx, f, "Shortcuts")

			srv.resetCounters()
			// Media dir MUST hit cache (0 files.list calls).
			assert.Equal(t, []string{"film.mkv"}, entryNames(listEntries(t, ctx, f, "Media")))
			assert.Equal(t, 0, srv.getParentListHits("d-media"))

			// Docs dir MUST fall back to live listing.
			_ = listEntries(t, ctx, f, "Docs")
			assert.Equal(t, 1, srv.getParentListHits("d-gdoc"), "dir with Google Doc must not be cached")

			// Shortcuts dir MUST fall back to live listing even when SkipShortcuts=true or shortcut resolves to regular media file!
			_ = listEntries(t, ctx, f, "Shortcuts")
			assert.Equal(t, 1, srv.getParentListHits("d-sc"), "dir with raw shortcut must not be cached")

			require.NoError(t, f.Shutdown(ctx))
		})
	}
}

func TestDirStoreEncodedNamesAndBypassLiveResolve(t *testing.T) {
	ctx := context.Background()
	srv := newFakeDriveServer(t, "td-enc")
	// Use Drive's real default encoding plus EncodeColon so remote fullwidth
	// '：' decodes to standard ':' and encodes back to '：' bijectively.
	enc := encoder.EncodeInvalidUtf8 | encoder.EncodeColon
	rawA := enc.FromStandardName("Sci:Fi")
	rawB := enc.FromStandardName("Part:1")
	rawF1 := enc.FromStandardName("ep:01.mkv")
	rawF2 := enc.FromStandardName("ep:02.mkv")
	require.NotEqual(t, "Sci:Fi", rawA)

	srv.addFolder("d-a", "td-enc", rawA)
	srv.addFolder("d-b", "d-a", rawB)
	srv.addMediaFile("f-1", "d-b", rawF1, 512, "")

	persistPath := filepath.Join(t.TempDir(), "enc.zst")
	f := newDirStoreTestFs(t, srv, "gdenc", "", Options{
		DirCachePersistPath:     persistPath,
		DirCachePersistInterval: 0,
		Enc:                     enc,
	}, nil)

	stdA := enc.ToStandardName(rawA)
	stdB := enc.ToStandardName(rawB)
	stdF := enc.ToStandardName(rawF1)
	assert.Equal(t, "Sci:Fi", stdA)
	assert.Equal(t, "Part:1", stdB)
	assert.Equal(t, "ep:01.mkv", stdF)

	assert.Equal(t, []string{stdA}, entryNames(listEntries(t, ctx, f, "")))
	assert.Equal(t, []string{stdB}, entryNames(listEntries(t, ctx, f, stdA)))
	assert.Equal(t, []string{stdF}, entryNames(listEntries(t, ctx, f, stdA+"/"+stdB)))

	// Cached FindLeaf + NewObject must work without double-encoding (0 files.list hits).
	srv.resetCounters()
	idB, found, err := f.FindLeaf(ctx, "d-a", stdB)
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, "d-b", idB)
	obj, err := f.NewObject(ctx, stdA+"/"+stdB+"/"+stdF)
	require.NoError(t, err)
	assert.Equal(t, int64(512), obj.Size())
	assert.Equal(t, 0, srv.getFilesListHits())

	// Ongoing ChangeNotify emits standard-encoded path once (no double encoding).
	srv.addFile(&drive.File{
		Id: "f-2", Name: rawF2, MimeType: "video/x-matroska", Size: 640,
		Md5Checksum: "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee", Parents: []string{"d-b"},
		ModifiedTime: "2026-01-05T00:00:00.000Z",
	}, true)
	var notified []string
	_, err = f.dirStore.pollChanges(ctx, f, func(p string, _ fs.EntryType) {
		notified = append(notified, p)
	})
	require.NoError(t, err)
	assert.Contains(t, notified, stdA+"/"+stdB+"/ep:02.mkv")

	// Now replace folder d-b remotely WITHOUT polling changes.list:
	// Normal cached ListP still sees old d-b, but WithDirCacheBypass must resolve live via resolveDirLive!
	srv.mu.Lock()
	srv.files["d-b"].Trashed = true
	srv.mu.Unlock()
	srv.addFolder("d-b-new", "d-a", rawB)
	srv.addMediaFile("f-fresh", "d-b-new", "fresh.mkv", 999, "")

	bypassEntries := listEntries(t, fs.WithDirCacheBypass(ctx), f, stdA+"/"+stdB)
	assert.Equal(t, []string{"fresh.mkv"}, entryNames(bypassEntries))
	newID, ok := f.dirCache.Get(stdA + "/" + stdB)
	assert.True(t, ok)
	assert.Equal(t, "d-b-new", newID)
}

func TestDirStoreSharedMultiFsAndPathConflict(t *testing.T) {
	ctx := context.Background()
	srv := newFakeDriveServer(t, "td-shared")
	srv.addFolder("d-a", "td-shared", "DirA")
	srv.addMediaFile("f-1", "d-a", "one.mkv", 100, "")

	persistPath := filepath.Join(t.TempDir(), "shared.zst")
	opt := Options{
		DirCachePersistPath:     persistPath,
		DirCachePersistInterval: 0,
	}

	f1 := newDirStoreTestFs(t, srv, "gdsh", "", opt, nil)
	f2 := newDirStoreTestFs(t, srv, "gdsh", "", opt, nil)
	require.NotNil(t, f1.dirStore)
	assert.Same(t, f1.dirStore, f2.dirStore, "identical configs must share one driveDirStore")
	assert.Equal(t, 2, f1.dirStore.status().AttachedCount)

	// Listing via f1 populates shared store; f2 gets 0-API hit.
	_ = listEntries(t, ctx, f1, "")
	_ = listEntries(t, ctx, f1, "DirA")
	srv.resetCounters()
	assert.Equal(t, []string{"one.mkv"}, entryNames(listEntries(t, ctx, f2, "DirA")))
	assert.Equal(t, 0, srv.getFilesListHits())

	// FlushDirCachePath on f1 broadcasts dircache flush to f2 as well.
	_, ok := f2.dirCache.Get("DirA")
	assert.True(t, ok)
	f1.FlushDirCachePath("DirA", fs.EntryDirectory)
	_, ok = f2.dirCache.Get("DirA")
	assert.False(t, ok, "f1 FlushDirCachePath must broadcast dircache flush to f2")

	// Conflicting remote identity attempting to reuse persistPath must degrade
	// gracefully (no error from initDirStore, dirStore remains nil, normal live
	// listing still works, and owner's snapshot file is untouched).
	srvOther := newFakeDriveServer(t, "td-other")
	srvOther.addMediaFile("f-other", "td-other", "other.mkv", 256, "")
	otherClient := srvOther.server.Client()
	otherSvc, err := drive.NewService(ctx, option.WithHTTPClient(otherClient), option.WithEndpoint(srvOther.server.URL+"/"))
	require.NoError(t, err)
	fOther := &Fs{
		name:            "gdother",
		opt:             Options{TeamDriveID: "td-other", DirCachePersistPath: persistPath, Enc: encoder.Standard},
		client:          otherClient,
		svc:             otherSvc,
		pacer:           newTestPacer(),
		dirResourceKeys: new(sync.Map),
		isTeamDrive:     true,
		rootFolderID:    "td-other",
	}
	fOther.dirCache = dircache.New("", "td-other", fOther)
	require.NoError(t, fOther.dirCache.FindRoot(ctx, false))
	require.NoError(t, fOther.initDirStore(ctx))
	assert.Nil(t, fOther.dirStore)
	assert.Equal(t, []string{"other.mkv"}, entryNames(listEntries(t, ctx, fOther, "")))

	// Detaching f1 keeps shared store alive for f2.
	require.NoError(t, f1.Shutdown(ctx))
	assert.True(t, f2.dirStore.isReady())
	assert.Equal(t, 1, f2.dirStore.status().AttachedCount)
	_ = listEntries(t, ctx, f2, "DirA")

	// Detaching f2 closes and unregisters the store and saves snapshot.
	require.NoError(t, f2.Shutdown(ctx))
	assert.False(t, f2.dirStore.isReady())
	_, statErr := os.Stat(persistPath)
	assert.NoError(t, statErr)
}

func TestDirStoreSharedChangeNotifyBroadcast(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv := newFakeDriveServer(t, "td-notify")
	srv.addFolder("d-a", "td-notify", "DirA")

	persistPath := filepath.Join(t.TempDir(), "notify.zst")
	opt := Options{
		DirCachePersistPath:     persistPath,
		DirCachePersistInterval: 0,
	}
	f1 := newDirStoreTestFs(t, srv, "gdnot", "", opt, nil)
	f2 := newDirStoreTestFs(t, srv, "gdnot", "", opt, nil)
	require.Same(t, f1.dirStore, f2.dirStore)

	_ = listEntries(t, ctx, f1, "")
	_ = listEntries(t, ctx, f2, "")

	var mu1, mu2 sync.Mutex
	var got1, got2 []string
	ch1 := make(chan time.Duration, 1)
	ch2 := make(chan time.Duration, 1)
	f1.ChangeNotify(ctx, func(p string, _ fs.EntryType) {
		mu1.Lock()
		got1 = append(got1, p)
		mu1.Unlock()
	}, ch1)
	f2.ChangeNotify(ctx, func(p string, _ fs.EntryType) {
		mu2.Lock()
		got2 = append(got2, p)
		mu2.Unlock()
	}, ch2)

	// Wait for both subscribers to register, then activate polling only on f1
	// (f2 poll interval stays 0 so only f1 consumes changes.list).
	require.Eventually(t, func() bool {
		f1.dirStore.mu.RLock()
		n := len(f1.dirStore.notifySubs)
		f1.dirStore.mu.RUnlock()
		return n == 2
	}, time.Second, 5*time.Millisecond)

	srv.addFile(&drive.File{
		Id: "f-ev1", Name: "ev1.mkv", MimeType: "video/x-matroska", Size: 100,
		Md5Checksum: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", Parents: []string{"d-a"},
		ModifiedTime: "2026-01-05T00:00:00.000Z",
	}, true)

	ch1 <- 15 * time.Millisecond
	require.Eventually(t, func() bool {
		mu1.Lock()
		n1 := len(got1)
		mu1.Unlock()
		mu2.Lock()
		n2 := len(got2)
		mu2.Unlock()
		return n1 >= 1 && n2 >= 1
	}, 2*time.Second, 10*time.Millisecond)

	mu1.Lock()
	assert.Contains(t, got1, "DirA/ev1.mkv")
	mu1.Unlock()
	mu2.Lock()
	assert.Contains(t, got2, "DirA/ev1.mkv")
	mu2.Unlock()

	// Unsubscribe f1 by closing ch1, then enable polling on f2.
	close(ch1)
	require.Eventually(t, func() bool {
		f1.dirStore.mu.RLock()
		n := len(f1.dirStore.notifySubs)
		f1.dirStore.mu.RUnlock()
		return n == 1
	}, time.Second, 5*time.Millisecond)

	srv.addFile(&drive.File{
		Id: "f-ev2", Name: "ev2.mkv", MimeType: "video/x-matroska", Size: 200,
		Md5Checksum: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", Parents: []string{"d-a"},
		ModifiedTime: "2026-01-06T00:00:00.000Z",
	}, true)
	ch2 <- 15 * time.Millisecond
	require.Eventually(t, func() bool {
		mu2.Lock()
		defer mu2.Unlock()
		for _, p := range got2 {
			if p == "DirA/ev2.mkv" {
				return true
			}
		}
		return false
	}, 2*time.Second, 10*time.Millisecond)

	close(ch2)
	mu1.Lock()
	assert.NotContains(t, got1, "DirA/ev2.mkv", "unsubscribed f1 must not receive subsequent events")
	mu1.Unlock()
}

func TestDirStoreShutdownDrainsInFlightAndBlocksPostCloseWrites(t *testing.T) {
	ctx := context.Background()

	t.Run("drains in-flight ListP into final snapshot", func(t *testing.T) {
		srv := newFakeDriveServer(t, "td-drain")
		srv.addFolder("d-a", "td-drain", "DirA")
		srv.addMediaFile("f-1", "d-a", "drained.mkv", 512, "")

		persistPath := filepath.Join(t.TempDir(), "drain.zst")
		f := newDirStoreTestFs(t, srv, "gddrain", "", Options{
			DirCachePersistPath:     persistPath,
			DirCachePersistInterval: 0,
		}, nil)
		_ = listEntries(t, ctx, f, "")

		inList := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		srv.mu.Lock()
		srv.onFilesList = func(parentID, _ string) {
			if parentID == "d-a" {
				once.Do(func() {
					close(inList)
					<-release
				})
			}
		}
		srv.mu.Unlock()

		listDone := make(chan error, 1)
		go func() {
			_, err := f.List(ctx, "DirA")
			listDone <- err
		}()
		<-inList

		shutdownDone := make(chan error, 1)
		go func() {
			shutdownDone <- f.Shutdown(ctx)
		}()

		// Shutdown must wait for the in-flight ListP before closing/saving.
		select {
		case err := <-shutdownDone:
			t.Fatalf("Shutdown returned before in-flight ListP finished: %v", err)
		case <-time.After(40 * time.Millisecond):
		}

		close(release)
		require.NoError(t, <-listDone)
		require.NoError(t, <-shutdownDone)

		// Final persisted snapshot must contain the drained DirA listing.
		snap, err := readDirStoreSnapshot(persistPath)
		require.NoError(t, err)
		require.Contains(t, snap.Dirs, "d-a")
		assert.Equal(t, "drained.mkv", snap.Dirs["d-a"].Entries[0].Name)
	})

	t.Run("timed-out shutdown blocks late putDir and pollChanges writes", func(t *testing.T) {
		srv := newFakeDriveServer(t, "td-late")
		srv.addFolder("d-a", "td-late", "DirA")
		srv.addMediaFile("f-1", "d-a", "late.mkv", 256, "")

		persistPath := filepath.Join(t.TempDir(), "late.zst")
		f := newDirStoreTestFs(t, srv, "gdlate", "", Options{
			DirCachePersistPath:     persistPath,
			DirCachePersistInterval: 0,
		}, nil)
		_ = listEntries(t, ctx, f, "")

		inList := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		srv.mu.Lock()
		srv.onFilesList = func(parentID, _ string) {
			if parentID == "d-a" {
				once.Do(func() {
					close(inList)
					<-release
				})
			}
		}
		srv.mu.Unlock()

		listDone := make(chan error, 1)
		go func() {
			_, err := f.List(ctx, "DirA")
			listDone <- err
		}()
		<-inList

		shortCtx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
		defer cancel()
		_ = f.Shutdown(shortCtx)

		s := f.dirStore
		s.mu.RLock()
		seqAfterClose := s.dirtySeq
		dirsAfterClose := len(s.dirs)
		s.mu.RUnlock()

		// Release the stalled ListP after close: putDir must NOT mutate store.
		close(release)
		require.NoError(t, <-listDone)

		// Direct pollChanges after close must also be a no-op.
		n, err := s.pollChanges(ctx, f, nil)
		require.NoError(t, err)
		assert.Zero(t, n)

		s.mu.RLock()
		assert.Equal(t, seqAfterClose, s.dirtySeq, "late putDir/pollChanges must not bump dirtySeq after close")
		assert.Equal(t, dirsAfterClose, len(s.dirs), "late putDir must not add dirs after close")
		s.mu.RUnlock()
	})
}

func TestDirStoreClearSuppressesPeriodicAndShutdownSave(t *testing.T) {
	ctx := context.Background()
	srv := newFakeDriveServer(t, "td-clear")
	srv.addFolder("d-a", "td-clear", "DirA")
	srv.addMediaFile("f-1", "d-a", "a.mkv", 100, "")

	persistPath := filepath.Join(t.TempDir(), "clear.zst")
	f := newDirStoreTestFs(t, srv, "gdclear", "", Options{
		DirCachePersistPath:     persistPath,
		DirCachePersistInterval: fs.Duration(20 * time.Millisecond),
	}, nil)
	_ = listEntries(t, ctx, f, "")
	require.NoError(t, f.dirStore.Save(ctx))
	_, err := os.Stat(persistPath)
	require.NoError(t, err)

	// Clear via RC removes snapshot; neither periodic saves nor Shutdown may recreate it.
	clearCall := rc.Calls.Get("drive/dircache/clear")
	require.NotNil(t, clearCall)
	_, err = clearCall.Fn(ctx, rc.Params{"remote": "gdclear"})
	require.NoError(t, err)
	_, err = os.Stat(persistPath)
	require.True(t, errors.Is(err, os.ErrNotExist))

	time.Sleep(80 * time.Millisecond)
	_, err = os.Stat(persistPath)
	assert.True(t, errors.Is(err, os.ErrNotExist), "periodic saver must not recreate cleared snapshot")

	require.NoError(t, f.Shutdown(ctx))
	_, err = os.Stat(persistPath)
	assert.True(t, errors.Is(err, os.ErrNotExist), "Shutdown must not recreate cleared snapshot")

	// New listings after clear re-enable persistence cleanly.
	persistPath2 := filepath.Join(t.TempDir(), "clear-rewarm.zst")
	f2 := newDirStoreTestFs(t, srv, "gdclear2", "", Options{
		DirCachePersistPath:     persistPath2,
		DirCachePersistInterval: 0,
	}, nil)
	_ = listEntries(t, ctx, f2, "")
	require.NoError(t, f2.dirStore.Save(ctx))
	_, err = clearCall.Fn(ctx, rc.Params{"remote": "gdclear2"})
	require.NoError(t, err)
	_, err = os.Stat(persistPath2)
	require.True(t, errors.Is(err, os.ErrNotExist))

	_ = listEntries(t, ctx, f2, "DirA")
	require.NoError(t, f2.Shutdown(ctx))
	snap, err := readDirStoreSnapshot(persistPath2)
	require.NoError(t, err)
	assert.Contains(t, snap.Dirs, "d-a")
}

func TestDirStoreReopenAfterTimedOutShutdownPreventsStaleOverwrite(t *testing.T) {
	ctx := context.Background()
	srv := newFakeDriveServer(t, "td-reopen")
	srv.addFolder("d-old", "td-reopen", "OldDir")
	srv.addMediaFile("f-old", "d-old", "old.mkv", 10, "")
	srv.addFolder("d-new", "td-reopen", "NewDir")
	srv.addMediaFile("f-new", "d-new", "new.mkv", 20, "")

	persistPath := filepath.Join(t.TempDir(), "reopen.zst")
	opt := Options{
		DirCachePersistPath:     persistPath,
		DirCachePersistInterval: 0,
	}

	// 1. Warm store #1 with OldDir.
	f1 := newDirStoreTestFs(t, srv, "gdreopen", "", opt, nil)
	_ = listEntries(t, ctx, f1, "")
	_ = listEntries(t, ctx, f1, "OldDir")
	s1 := f1.dirStore

	// 2. Hold s1's pathState mutex so s1's final saveSync goroutine blocks while
	// Shutdown times out and unregisters s1 from dirStoreRegistry.
	ps := dirStorePathLock(persistPath)
	ps.mu.Lock()
	shortCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancel()
	err := f1.Shutdown(shortCtx)
	assert.ErrorIs(t, err, context.DeadlineExceeded)

	// 3. Reopen same persistPath into store #2 in a goroutine BEFORE releasing
	// ps.mu so store #2 deterministically claims a strictly newer pathGen while
	// s1's timed-out background saveSync goroutine is still queued on ps.mu.
	f2Ch := make(chan *Fs, 1)
	go func() {
		f2Ch <- newDirStoreTestFs(t, srv, "gdreopen", "", opt, nil)
	}()
	require.Eventually(t, func() bool {
		return ps.gen.Load() > s1.pathGen
	}, 2*time.Second, 2*time.Millisecond)
	ps.mu.Unlock()

	f2 := <-f2Ch
	require.NotSame(t, s1, f2.dirStore)
	assert.Greater(t, f2.dirStore.pathGen, s1.pathGen)
	_ = listEntries(t, ctx, f2, "")
	_ = listEntries(t, ctx, f2, "NewDir")
	require.NoError(t, f2.dirStore.Save(ctx))

	// 4. Even if s1's delayed saveSync (or resetAll) runs AFTER f2 saved,
	// pathGen guard must prevent s1 from overwriting or deleting f2's snapshot!
	require.NoError(t, s1.saveSync(true))
	require.NoError(t, s1.resetAll(true))

	snap, err := readDirStoreSnapshot(persistPath)
	require.NoError(t, err)
	assert.Contains(t, snap.Dirs, "d-new", "new store snapshot must not be overwritten by old store")
	assert.NotContains(t, snap.Dirs, "d-old", "stale old store dirs must not replace new store snapshot")
}

func TestDirStoreRegisterNotifyAfterCloseAndCallbackSyncShutdown(t *testing.T) {
	ctx := context.Background()

	t.Run("registerNotify during and after close never panics", func(t *testing.T) {
		srv := newFakeDriveServer(t, "td-regclose")
		persistPath := filepath.Join(t.TempDir(), "regclose.zst")
		f := newDirStoreTestFs(t, srv, "gdregclose", "", Options{
			DirCachePersistPath:     persistPath,
			DirCachePersistInterval: 0,
		}, nil)
		s := f.dirStore

		var wg sync.WaitGroup
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < 50; j++ {
					id := s.registerNotify(func(string, fs.EntryType) {})
					if id != 0 {
						s.unregisterNotify(id)
					}
				}
			}()
		}
		require.NoError(t, f.Shutdown(ctx))
		wg.Wait()

		assert.Zero(t, s.registerNotify(func(string, fs.EntryType) {}), "registerNotify after close must return 0 without panicking")
	})

	t.Run("callback synchronously shutting down last Fs does not deadlock", func(t *testing.T) {
		srv := newFakeDriveServer(t, "td-cbshut")
		srv.addFolder("d-a", "td-cbshut", "DirA")
		persistPath := filepath.Join(t.TempDir(), "cbshut.zst")
		f := newDirStoreTestFs(t, srv, "gdcbshut", "", Options{
			DirCachePersistPath:     persistPath,
			DirCachePersistInterval: 0,
		}, nil)
		_ = listEntries(t, ctx, f, "")

		srv.addFile(&drive.File{
			Id: "f-cb1", Name: "cb1.mkv", MimeType: "video/x-matroska", Size: 100,
			Md5Checksum: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", Parents: []string{"d-a"},
			ModifiedTime: "2026-01-05T00:00:00.000Z",
		}, true)

		done := make(chan error, 1)
		go func() {
			_, err := f.dirStore.pollChanges(ctx, f, func(_ string, _ fs.EntryType) {
				_ = f.Shutdown(context.Background())
			})
			done <- err
		}()

		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(2 * time.Second):
			t.Fatal("deadlock: pollChanges blocked when callback synchronously called Shutdown")
		}
	})

	t.Run("410 reset callback synchronously shutting down last Fs does not deadlock", func(t *testing.T) {
		srv := newFakeDriveServer(t, "td-cb410")
		srv.addFolder("d-a", "td-cb410", "DirA")
		persistPath := filepath.Join(t.TempDir(), "cb410.zst")
		f := newDirStoreTestFs(t, srv, "gdcb410", "", Options{
			DirCachePersistPath:     persistPath,
			DirCachePersistInterval: 0,
		}, nil)
		_ = listEntries(t, ctx, f, "")

		srv.mu.Lock()
		srv.changesErrOnce = &struct {
			status  int
			reason  string
			message string
		}{status: http.StatusGone, reason: "invalid", message: "pageToken expired"}
		srv.mu.Unlock()

		var shutOnce sync.Once
		done := make(chan error, 1)
		go func() {
			_, err := f.dirStore.pollChanges(ctx, f, func(_ string, _ fs.EntryType) {
				shutOnce.Do(func() {
					_ = f.Shutdown(context.Background())
				})
			})
			done <- err
		}()

		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(2 * time.Second):
			t.Fatal("deadlock: 410 pollChanges blocked when callback synchronously called Shutdown")
		}
	})
}

func TestDirStoreClearPropagatesRemoveError(t *testing.T) {
	ctx := context.Background()
	srv := newFakeDriveServer(t, "td-rmerr")
	srv.addMediaFile("f1", "td-rmerr", "a.mkv", 10, "")

	// Point persistPath at a non-empty directory so os.Remove deterministically fails.
	nonEmptyDir := filepath.Join(t.TempDir(), "cannot-remove.zst")
	require.NoError(t, os.MkdirAll(nonEmptyDir, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(nonEmptyDir, "blocker"), []byte("x"), 0o600))

	f := newDirStoreTestFs(t, srv, "gdrmerr", "", Options{
		DirCachePersistPath:     nonEmptyDir,
		DirCachePersistInterval: 0,
	}, nil)
	_ = listEntries(t, ctx, f, "")

	clearCall := rc.Calls.Get("drive/dircache/clear")
	require.NotNil(t, clearCall)
	_, err := clearCall.Fn(ctx, rc.Params{"remote": "gdrmerr"})
	require.Error(t, err, "drive/dircache/clear must propagate os.Remove error")

	f.dirStore.mu.RLock()
	assert.False(t, f.dirStore.cleared, "failed os.Remove must not suppress subsequent saves")
	f.dirStore.mu.RUnlock()
}

func TestDirStoreGenerationGuardConcurrencyRace(t *testing.T) {
	ctx := context.Background()
	srv := newFakeDriveServer(t, "td-race")
	srv.addFolder("d-a", "td-race", "DirA")
	srv.addMediaFile("f-old", "d-a", "old.mkv", 10, "")

	persistPath := filepath.Join(t.TempDir(), "race.zst")
	f := newDirStoreTestFs(t, srv, "gdrace", "", Options{
		DirCachePersistPath:     persistPath,
		DirCachePersistInterval: 0,
	}, nil)
	_ = listEntries(t, ctx, f, "")

	// Deterministic mid-flight invalidation test: pause ListP("DirA") inside
	// Files.List, mutate DirA and invalidate while paused, then release.
	inList := make(chan struct{})
	release := make(chan struct{})
	var hooked atomic.Bool
	srv.mu.Lock()
	srv.onFilesList = func(parentID, _ string) {
		if parentID == "d-a" && hooked.CompareAndSwap(false, true) {
			close(inList)
			<-release
		}
	}
	srv.mu.Unlock()

	errCh := make(chan error, 1)
	go func() {
		_, err := f.List(ctx, "DirA")
		errCh <- err
	}()

	<-inList
	// While ListP("DirA") is mid-flight, add a new file and invalidate DirA.
	srv.addMediaFile("f-new", "d-a", "new.mkv", 20, "")
	f.invalidateDirStoreIDs("d-a")
	close(release)
	require.NoError(t, <-errCh)

	// Stale mid-flight listing MUST have been rejected by dirGen guard!
	_, stillCached := f.dirStore.getDir("d-a")
	assert.False(t, stillCached, "stale in-flight listing must not poison cache after concurrent invalidation")

	// Next ListP sees both old.mkv and new.mkv and caches cleanly.
	assert.ElementsMatch(t, []string{"old.mkv", "new.mkv"}, entryNames(listEntries(t, ctx, f, "DirA")))

	// Out-of-root invalidations must NOT leak dirGen entries.
	for i := 0; i < 50; i++ {
		f.invalidateDirStoreIDs(fmt.Sprintf("unrelated-folder-%d", i))
	}
	f.dirStore.mu.RLock()
	assert.Empty(t, f.dirStore.inFlightDirs)
	for i := 0; i < 50; i++ {
		_, leaked := f.dirStore.dirGen[fmt.Sprintf("unrelated-folder-%d", i)]
		assert.False(t, leaked, "uncached unrelated folder IDs must not accumulate in dirGen")
	}
	f.dirStore.mu.RUnlock()

	// Concurrent stress test under -race across multiple Fs instances sharing
	// the same driveDirStore (each worker uses its own Fs to avoid upstream's
	// unsynchronized Fs.lastQuery test-only field while hammering the shared
	// driveDirStore, dircache broadcast, changes.list, Save, and flush paths).
	workers := make([]*Fs, 6)
	workers[0] = f
	for i := 1; i < len(workers); i++ {
		workers[i] = newDirStoreTestFs(t, srv, "gdrace", "", Options{
			DirCachePersistPath:     persistPath,
			DirCachePersistInterval: 0,
		}, nil)
		require.Same(t, f.dirStore, workers[i].dirStore)
	}
	var wg sync.WaitGroup
	for g := 0; g < len(workers); g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			wf := workers[id]
			for i := 0; i < 25; i++ {
				switch (id + i) % 6 {
				case 0:
					_, _ = wf.List(ctx, "DirA")
				case 1:
					_, _, _ = wf.FindLeaf(ctx, "td-race", "DirA")
				case 2:
					_, _ = wf.NewObject(ctx, "DirA/new.mkv")
				case 3:
					_, _ = wf.dirStore.pollChanges(ctx, wf, func(string, fs.EntryType) {})
				case 4:
					_ = wf.dirStore.Save(ctx)
				case 5:
					wf.FlushDirCachePath("DirA", fs.EntryObject)
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestDirStoreAllLocalMutations(t *testing.T) {
	ctx := context.Background()
	srv := newFakeDriveServer(t, "td-mut")
	srv.addFolder("d-work", "td-mut", "Work")
	srv.addFolder("d-other", "td-mut", "Other")
	srv.addMediaFile("f-stay", "d-other", "stay.mkv", 128, "")

	persistPath := filepath.Join(t.TempDir(), "mut.zst")
	f := newDirStoreTestFs(t, srv, "gdmut", "", Options{
		DirCachePersistPath:     persistPath,
		DirCachePersistInterval: 0,
		UseTrash:                true,
		UploadCutoff:            fs.SizeSuffix(64), // small cutoff to exercise chunked upload too
		ChunkSize:               fs.SizeSuffix(minChunkSize),
	}, nil)

	warm := func(dirs ...string) {
		for _, d := range dirs {
			_ = listEntries(t, ctx, f, d)
		}
	}
	assertOtherStaysCached := func(t *testing.T) {
		t.Helper()
		srv.resetCounters()
		assert.Equal(t, []string{"stay.mkv"}, entryNames(listEntries(t, ctx, f, "Other")))
		assert.Equal(t, 0, srv.getParentListHits("d-other"), "unrelated Other dir must stay cached")
	}

	warm("", "Work", "Other")

	// 1. Put (small multipart -> PutUnchecked).
	smallData := []byte("hello small")
	srcSmall := object.NewStaticObjectInfo("Work/small.txt", time.Now(), int64(len(smallData)), true, nil, nil)
	objSmall, err := f.Put(ctx, bytes.NewReader(smallData), srcSmall)
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"small.txt"}, entryNames(listEntries(t, ctx, f, "Work")))
	assertOtherStaysCached(t)

	// 2. PutUnchecked (chunked resumable > UploadCutoff).
	chunkData := bytes.Repeat([]byte("A"), 128)
	srcChunk := object.NewStaticObjectInfo("Work/chunk.bin", time.Now(), int64(len(chunkData)), true, nil, nil)
	objChunk, err := f.PutUnchecked(ctx, bytes.NewReader(chunkData), srcChunk)
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"small.txt", "chunk.bin"}, entryNames(listEntries(t, ctx, f, "Work")))

	// 3. Update (small + chunked).
	updatedSmall := []byte("updated-small-12345")
	srcUpd := object.NewStaticObjectInfo("Work/small.txt", time.Now(), int64(len(updatedSmall)), true, nil, nil)
	require.NoError(t, objSmall.Update(ctx, bytes.NewReader(updatedSmall), srcUpd))
	warm("Work")
	gotObj, err := f.NewObject(ctx, "Work/small.txt")
	require.NoError(t, err)
	assert.Equal(t, int64(len(updatedSmall)), gotObj.Size())

	updatedChunk := bytes.Repeat([]byte("B"), 200)
	srcUpdChunk := object.NewStaticObjectInfo("Work/chunk.bin", time.Now(), int64(len(updatedChunk)), true, nil, nil)
	require.NoError(t, objChunk.Update(ctx, bytes.NewReader(updatedChunk), srcUpdChunk))
	gotChunk, err := f.NewObject(ctx, "Work/chunk.bin")
	require.NoError(t, err)
	assert.Equal(t, int64(200), gotChunk.Size())

	// 4. SetModTime on object.
	warm("Work")
	newMT := time.Date(2026, 6, 15, 10, 20, 30, 0, time.UTC)
	require.NoError(t, gotObj.SetModTime(ctx, newMT))
	gotObj2, err := f.NewObject(ctx, "Work/small.txt")
	require.NoError(t, err)
	assert.True(t, gotObj2.ModTime(ctx).Equal(newMT))

	// 5. Copy.
	warm("Work")
	_, err = f.Copy(ctx, gotObj2, "Work/copied.txt")
	require.NoError(t, err)
	assert.Contains(t, entryNames(listEntries(t, ctx, f, "Work")), "copied.txt")

	// 6. Mkdir + MkdirMetadata (existing) + DirSetModTime.
	warm("Work")
	require.NoError(t, f.Mkdir(ctx, "Work/Sub1"))
	assert.Contains(t, entryNames(listEntries(t, ctx, f, "Work")), "Sub1")

	_, err = f.MkdirMetadata(ctx, "Work/Sub1", fs.Metadata{"mtime": "2026-07-01T00:00:00Z"})
	require.NoError(t, err)
	dirMT := time.Date(2026, 7, 2, 12, 0, 0, 0, time.UTC)
	require.NoError(t, f.DirSetModTime(ctx, "Work/Sub1", dirMT))
	workEntries := listEntries(t, ctx, f, "Work")
	for _, e := range workEntries {
		if e.Remote() == "Work/Sub1" {
			assert.True(t, e.ModTime(ctx).Equal(dirMT))
		}
	}

	// 7. Move across directories invalidates both src and dst.
	warm("Work", "Work/Sub1")
	movedObj, err := f.Move(ctx, gotObj2, "Work/Sub1/moved.txt")
	require.NoError(t, err)
	assert.NotContains(t, entryNames(listEntries(t, ctx, f, "Work")), "small.txt")
	assert.Contains(t, entryNames(listEntries(t, ctx, f, "Work/Sub1")), "moved.txt")

	// 8. Remove invalidates parent.
	warm("Work/Sub1")
	require.NoError(t, movedObj.Remove(ctx))
	assert.Empty(t, listEntries(t, ctx, f, "Work/Sub1"))

	// 9. DirMove (same Fs AND cross Fs).
	require.NoError(t, f.Mkdir(ctx, "Work/SubMove"))
	_, err = f.Put(ctx, bytes.NewReader([]byte("x")), object.NewStaticObjectInfo("Work/SubMove/x.txt", time.Now(), 1, true, nil, nil))
	require.NoError(t, err)
	warm("Work", "Work/SubMove")
	require.NoError(t, f.DirMove(ctx, f, "Work/SubMove", "Work/SubMoved"))
	assert.NotContains(t, entryNames(listEntries(t, ctx, f, "Work")), "SubMove")
	assert.Contains(t, entryNames(listEntries(t, ctx, f, "Work")), "SubMoved")
	assert.Equal(t, []string{"x.txt"}, entryNames(listEntries(t, ctx, f, "Work/SubMoved")))

	// Cross-Fs DirMove (second Fs with separate dirStore on a separate persistPath).
	fCross := newDirStoreTestFs(t, srv, "gdmut-cross", "", Options{
		DirCachePersistPath:     filepath.Join(t.TempDir(), "mut-cross.zst"),
		DirCachePersistInterval: 0,
	}, nil)
	_ = listEntries(t, ctx, fCross, "")
	_ = listEntries(t, ctx, fCross, "Work")
	require.NoError(t, f.DirMove(ctx, fCross, "Work/SubMoved", "Work/SubMoved2"))
	assert.Contains(t, entryNames(listEntries(t, ctx, fCross, "Work")), "SubMoved2")
	assert.NotContains(t, entryNames(listEntries(t, ctx, fCross, "Work")), "SubMoved")
	require.NoError(t, fCross.Shutdown(ctx))

	// 10. Purge & Rmdir invalidate subtree and parent.
	warm("Work", "Work/SubMoved2")
	require.NoError(t, f.Purge(ctx, "Work/SubMoved2"))
	assert.NotContains(t, entryNames(listEntries(t, ctx, f, "Work")), "SubMoved2")
	require.NoError(t, f.Rmdir(ctx, "Work/Sub1"))
	assert.NotContains(t, entryNames(listEntries(t, ctx, f, "Work")), "Sub1")

	// 11. MergeDirs including mid-loop failure invalidating already-moved items.
	require.NoError(t, f.Mkdir(ctx, "Work/MergeDst"))
	require.NoError(t, f.Mkdir(ctx, "Work/MergeSrc"))
	_, err = f.Put(ctx, bytes.NewReader([]byte("1")), object.NewStaticObjectInfo("Work/MergeSrc/m1.txt", time.Now(), 1, true, nil, nil))
	require.NoError(t, err)
	m2Obj, err := f.Put(ctx, bytes.NewReader([]byte("2")), object.NewStaticObjectInfo("Work/MergeSrc/m2.txt", time.Now(), 1, true, nil, nil))
	require.NoError(t, err)
	m2ID := m2Obj.(fs.IDer).ID()

	warm("Work", "Work/MergeDst", "Work/MergeSrc")
	// Fail on 2nd item m2.txt mid-loop: m1.txt moved -> both MergeSrc & MergeDst MUST still be invalidated!
	srv.mu.Lock()
	srv.failPatchID = m2ID
	srv.mu.Unlock()
	var dstDirObj, srcDirObj fs.Directory
	for _, e := range listEntries(t, ctx, f, "Work") {
		if e.Remote() == "Work/MergeDst" {
			dstDirObj = e.(fs.Directory)
		}
		if e.Remote() == "Work/MergeSrc" {
			srcDirObj = e.(fs.Directory)
		}
	}
	require.NotNil(t, dstDirObj)
	require.NotNil(t, srcDirObj)
	err = f.MergeDirs(ctx, []fs.Directory{dstDirObj, srcDirObj})
	require.Error(t, err)
	assert.Equal(t, []string{"m1.txt"}, entryNames(listEntries(t, ctx, f, "Work/MergeDst")))
	assert.Equal(t, []string{"m2.txt"}, entryNames(listEntries(t, ctx, f, "Work/MergeSrc")))

	// Clear injected error and finish MergeDirs cleanly.
	srv.mu.Lock()
	srv.failPatchID = ""
	srv.mu.Unlock()
	require.NoError(t, f.MergeDirs(ctx, []fs.Directory{dstDirObj, srcDirObj}))
	assert.ElementsMatch(t, []string{"m1.txt", "m2.txt"}, entryNames(listEntries(t, ctx, f, "Work/MergeDst")))
	assert.NotContains(t, entryNames(listEntries(t, ctx, f, "Work")), "MergeSrc")

	// 12. P1 writePool PutUnchecked + Update invalidation.
	ledgerPath := filepath.Join(t.TempDir(), "wp-ledger.json")
	f.opt.WritePoolRemotes = "gdmut,m2"
	f.opt.WritePoolStrategy = writePoolStrategyLeastUsed
	f.opt.WritePoolDailySoftLimit = fs.SizeSuffix(1 << 20)
	f.opt.WritePoolCooldown = fs.Duration(time.Hour)
	f.opt.WritePoolProbeInterval = fs.Duration(time.Minute)
	f.opt.WritePoolRateLimitRetries = 2
	f.opt.WritePoolLedgerPath = ledgerPath
	m2Svc, err := drive.NewService(ctx, option.WithHTTPClient(srv.server.Client()), option.WithEndpoint(srv.server.URL+"/"))
	require.NoError(t, err)
	wp, err := newWritePoolWithHooks(ctx, f, func(wp *writePool) {
		wp.memberLoader = staticLoader(f, map[string]*writePoolMemberSpec{
			"m2": {
				name:        "m2",
				fingerprint: "fp-m2",
				opt:         &Options{TeamDriveID: srv.teamDriveID},
				client:      srv.server.Client(),
				svc:         m2Svc,
				pacer:       newTestPacer(),
			},
		})
		wp.reloadConfigFn = func() error { return nil }
	})
	require.NoError(t, err)
	f.writePool = wp
	t.Cleanup(func() { unregisterWritePool(wp) })

	warm("Work")
	wpData := []byte("via write pool")
	wpObj, err := f.PutUnchecked(ctx, bytes.NewReader(wpData), object.NewStaticObjectInfo("Work/wp.txt", time.Now(), int64(len(wpData)), true, nil, nil))
	require.NoError(t, err)
	assert.Contains(t, entryNames(listEntries(t, ctx, f, "Work")), "wp.txt")

	wpData2 := []byte("via write pool updated!!")
	require.NoError(t, wpObj.Update(ctx, bytes.NewReader(wpData2), object.NewStaticObjectInfo("Work/wp.txt", time.Now(), int64(len(wpData2)), true, nil, nil)))
	gotWP, err := f.NewObject(ctx, "Work/wp.txt")
	require.NoError(t, err)
	assert.Equal(t, int64(len(wpData2)), gotWP.Size())

	// 13. makeShortcut invalidates destination parent so it won't stay falsely cached.
	warm("Work")
	_, err = f.makeShortcut(ctx, "Work/wp.txt", f, "Work/wp-link")
	require.NoError(t, err)
	srv.resetCounters()
	_ = listEntries(t, ctx, f, "Work")
	assert.Equal(t, 1, srv.getParentListHits("d-work"), "makeShortcut must invalidate parent dir")

	// 14. unTrash invalidates restored directory.
	warm("Other")
	srv.addFile(&drive.File{
		Id: "f-trashed", Name: "restored.mkv", MimeType: "video/x-matroska", Size: 50,
		Md5Checksum: "ffffffffffffffffffffffffffffffff", Parents: []string{"d-other"},
		Trashed: true, ExplicitlyTrashed: true, ModifiedTime: "2026-01-01T00:00:00.000Z",
	}, false)
	_, err = f.unTrash(ctx, "Other", "d-other", false)
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"stay.mkv", "restored.mkv"}, entryNames(listEntries(t, ctx, f, "Other")))
}

func TestDirStoreMaxEntriesEvictionAndSingleEdgeCleanup(t *testing.T) {
	ctx := context.Background()
	clock := newFakeClock()
	srv := newFakeDriveServer(t, "td-evict")
	srv.addFolder("d1", "td-evict", "D1")
	srv.addFolder("d2", "td-evict", "D2")
	srv.addFolder("d3", "td-evict", "D3")
	// Multi-parent file in both d1 and d2 to test single-edge fileParents cleanup.
	srv.addFile(&drive.File{
		Id: "f-multi", Name: "shared.mkv", MimeType: "video/x-matroska", Size: 10,
		Md5Checksum: "11111111111111111111111111111111", Parents: []string{"d1", "d2"},
		ModifiedTime: "2026-01-01T00:00:00.000Z",
	}, false)
	srv.addMediaFile("f-1b", "d1", "d1b.mkv", 10, "")
	srv.addMediaFile("f-2b", "d2", "d2b.mkv", 10, "")
	srv.addMediaFile("f-3a", "d3", "d3a.mkv", 10, "")
	srv.addMediaFile("f-3b", "d3", "d3b.mkv", 10, "")

	persistPath := filepath.Join(t.TempDir(), "evict.zst")
	f := newDirStoreTestFs(t, srv, "gdevict", "", Options{
		DirCachePersistPath:       persistPath,
		DirCachePersistInterval:   0,
		DirCachePersistMaxEntries: 4,
	}, clock)

	// Load d1 (2 entries) at t=0, d2 (2 entries) at t=1m -> total 4 entries.
	_ = listEntries(t, ctx, f, "")
	// Clear root so d1, d2, d3 test is crisp.
	f.invalidateDirStoreIDs("td-evict")
	_ = listEntries(t, ctx, f, "D1")
	clock.Advance(time.Minute)
	_ = listEntries(t, ctx, f, "D2")
	assert.Equal(t, 4, f.dirStore.status().CachedEntries)

	// Load d3 (2 entries) at t=2m -> must evict oldest d1 while preserving f-multi's d2 edge!
	clock.Advance(time.Minute)
	_ = listEntries(t, ctx, f, "D3")
	st := f.dirStore.status()
	assert.LessOrEqual(t, st.CachedEntries, 4)

	f.dirStore.mu.RLock()
	_, d1Cached := f.dirStore.dirs["d1"]
	_, d2Cached := f.dirStore.dirs["d2"]
	_, d3Cached := f.dirStore.dirs["d3"]
	multiParents := append([]string(nil), f.dirStore.fileParents["f-multi"]...)
	f.dirStore.mu.RUnlock()

	assert.False(t, d1Cached, "oldest dir d1 must be evicted")
	assert.True(t, d2Cached, "newer dir d2 must remain cached")
	assert.True(t, d3Cached, "just-loaded dir d3 must remain cached")
	assert.Equal(t, []string{"d2"}, multiParents, "evicting d1 must remove only d1 edge from fileParents")
}

func TestDirStoreRCAndIneligibleModes(t *testing.T) {
	ctx := context.Background()
	srv := newFakeDriveServer(t, "td-rc")
	srv.addMediaFile("f1", "td-rc", "a.mkv", 10, "")
	persistPath := filepath.Join(t.TempDir(), "rc.zst")

	// 1. Ineligible modes must leave dirStore nil without failing.
	ineligibleCases := []struct {
		name        string
		isTeamDrive bool
		opt         Options
		metadata    bool
	}{
		{"no team drive", false, Options{DirCachePersistPath: persistPath}, false},
		{"off sentinel", true, Options{TeamDriveID: "td-rc", DirCachePersistPath: "off"}, false},
		{"trashed_only", true, Options{TeamDriveID: "td-rc", DirCachePersistPath: persistPath, TrashedOnly: true}, false},
		{"shared_with_me", true, Options{TeamDriveID: "td-rc", DirCachePersistPath: persistPath, SharedWithMe: true}, false},
		{"size_as_quota", true, Options{TeamDriveID: "td-rc", DirCachePersistPath: persistPath, SizeAsQuota: true}, false},
		{"global metadata", true, Options{TeamDriveID: "td-rc", DirCachePersistPath: persistPath}, true},
	}
	for _, tc := range ineligibleCases {
		t.Run(tc.name, func(t *testing.T) {
			runCtx := ctx
			if tc.metadata {
				var ci *fs.ConfigInfo
				runCtx, ci = fs.AddConfig(ctx)
				ci.Metadata = true
			}
			f := &Fs{
				name:         "gdinelig",
				opt:          tc.opt,
				isTeamDrive:  tc.isTeamDrive,
				rootFolderID: tc.opt.TeamDriveID,
			}
			f.dirCache = dircache.New("", f.rootFolderID, f)
			require.NoError(t, f.initDirStore(runCtx))
			assert.Nil(t, f.dirStore)
		})
	}

	// 2. RC status / save / clear endpoints.
	f := newDirStoreTestFs(t, srv, "gdrc", "", Options{
		DirCachePersistPath:     persistPath,
		DirCachePersistInterval: 0,
	}, nil)
	_ = listEntries(t, ctx, f, "")

	statusCall := rc.Calls.Get("drive/dircache/status")
	saveCall := rc.Calls.Get("drive/dircache/save")
	clearCall := rc.Calls.Get("drive/dircache/clear")
	require.NotNil(t, statusCall)
	require.NotNil(t, saveCall)
	require.NotNil(t, clearCall)

	out, err := statusCall.Fn(ctx, rc.Params{"remote": "gdrc"})
	require.NoError(t, err)
	assert.Equal(t, "gdrc", out["remote"])
	assert.Equal(t, true, out["ready"])
	assert.Equal(t, 1, out["cachedDirs"])
	assert.Equal(t, 1, out["cachedEntries"])
	// Verify credential-free output.
	encoded, err := json.Marshal(out)
	require.NoError(t, err)
	lower := strings.ToLower(string(encoded))
	assert.NotContains(t, lower, `"token":`)
	assert.NotContains(t, lower, "access_token")
	assert.NotContains(t, lower, "refresh_token")
	assert.NotContains(t, lower, "secret")
	assert.NotContains(t, lower, "password")

	// Save writes snapshot file on disk.
	out, err = saveCall.Fn(ctx, rc.Params{"fs": "gdrc:"})
	require.NoError(t, err)
	assert.NotEmpty(t, out["lastSavedAt"])
	_, err = os.Stat(persistPath)
	require.NoError(t, err)

	// Clear wipes RAM cache and removes on-disk snapshot.
	out, err = clearCall.Fn(ctx, rc.Params{"remote": "gdrc"})
	require.NoError(t, err)
	assert.Equal(t, 0, out["cachedDirs"])
	assert.Equal(t, 0, out["cachedEntries"])
	_, err = os.Stat(persistPath)
	assert.True(t, errors.Is(err, os.ErrNotExist), "drive/dircache/clear must delete on-disk snapshot")
}
