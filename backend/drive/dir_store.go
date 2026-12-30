// Persistent Shared Drive directory cache with startPageToken incremental replay.
//
// When enabled via dir_cache_persist_path, driveDirStore caches complete raw
// Google Drive directory listings keyed by folder ID, persists them as an
// atomic zstd-compressed gob snapshot with SHA-256 verification, and replays
// offline changes on startup via changes.list before serving cache hits.

package drive

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/gob"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/lib/atexit"
	"google.golang.org/api/drive/v3"
	"google.golang.org/api/googleapi"
)

const (
	dirStoreMagic   = "RCMDDC01"
	dirStoreVersion = uint32(1)

	dirStoreOff                    = "off"
	defaultDirStorePersistMaxAge   = 168 * time.Hour
	defaultDirStorePersistInterval = 5 * time.Minute
	defaultDirStoreMaxEntries      = 500000
	dirStoreStartupReplayTimeout   = 15 * time.Second

	dirStoreChangeFields = "nextPageToken,newStartPageToken,changes(fileId,removed,file(id,name,parents,mimeType,trashed,explicitlyTrashed,size,md5Checksum,sha1Checksum,sha256Checksum,modifiedTime,createdTime,shortcutDetails,resourceKey))"
)

// dirStoreKey uniquely identifies a shared persistent directory store.
type dirStoreKey struct {
	primaryName       string
	teamDriveID       string
	rootPath          string
	rootFolderID      string
	configFingerprint string
	persistPath       string
}

var dirStoreRegistry = struct {
	mu         sync.Mutex
	stores     map[dirStoreKey]*driveDirStore
	pathOwners map[string]dirStoreKey
}{
	stores:     make(map[dirStoreKey]*driveDirStore),
	pathOwners: make(map[string]dirStoreKey),
}

type dirStorePathState struct {
	mu  sync.Mutex
	gen atomic.Uint64
}

var dirStorePathLocks = struct {
	mu    sync.Mutex
	locks map[string]*dirStorePathState
}{
	locks: make(map[string]*dirStorePathState),
}

func dirStorePathLock(p string) *dirStorePathState {
	cleaned := filepath.Clean(p)
	dirStorePathLocks.mu.Lock()
	defer dirStorePathLocks.mu.Unlock()
	st, ok := dirStorePathLocks.locks[cleaned]
	if !ok {
		st = new(dirStorePathState)
		dirStorePathLocks.locks[cleaned] = st
	}
	return st
}

// cachedDriveFile stores the minimal Drive metadata required to reconstruct
// regular file and directory DirEntries identically to direct Files.List.
//
// Name is always stored in rclone standard form (after Enc.ToStandardName).
type cachedDriveFile struct {
	ID             string
	Name           string
	MimeType       string
	Size           int64
	Md5Checksum    string
	Sha1Checksum   string
	Sha256Checksum string
	ModifiedTime   string
	CreatedTime    string
	Parents        []string
	ResourceKey    string
	Spaces         []string
}

type cachedDir struct {
	Entries  []cachedDriveFile
	LoadedAt int64 // unix seconds
}

type persistedCachedDir struct {
	Entries  []cachedDriveFile
	LoadedAt int64
}

type persistedDirSnapshot struct {
	Version           uint32
	TeamDriveID       string
	RootPath          string
	RootFolderID      string
	ConfigFingerprint string
	StartPageToken    string
	SavedAt           time.Time
	Dirs              map[string]*persistedCachedDir
	DirPaths          map[string]string
}

// dirStoreStatus is a credential-free snapshot of driveDirStore state.
type dirStoreStatus struct {
	Remote             string
	TeamDrive          string
	RootPath           string
	RootFolderID       string
	PersistPath        string
	Ready              bool
	AttachedCount      int
	HasStartPageToken  bool
	CachedDirs         int
	CachedEntries      int
	MaxEntries         int
	Hits               int64
	Misses             int64
	Bypasses           int64
	Invalidations      int64
	LastReplayChanges  int64
	ReplayChangesTotal int64
	LastSavedAt        string
}

// driveDirStore owns the persistent Shared Drive directory cache and single
// changes.list consumer shared by all identically configured *Fs instances.
//
// Lock hierarchy (strictly acyclic):
//  1. dirStoreRegistry.mu -> s.mu
//  2. s.changeMu -> s.mu
//  3. s.saveMu -> s.mu (brief RLock copy only; never hold s.mu across I/O)
type driveDirStore struct {
	key               dirStoreKey
	primaryName       string
	teamDriveID       string
	rootPath          string
	rootFolderID      string
	configFingerprint string
	persistPath       string
	pathState         *dirStorePathState
	pathGen           uint64
	persistInterval   time.Duration
	persistMaxAge     time.Duration
	maxEntries        int
	nowFn             func() time.Time

	ready     atomic.Bool
	closing   atomic.Bool
	closed    atomic.Bool
	stopCh    chan struct{}
	bgDone    chan struct{}
	bgStarted atomic.Bool
	opWg      sync.WaitGroup

	changeMu sync.Mutex

	mu             sync.RWMutex
	attached       map[*Fs]struct{}
	exitHandles    map[*Fs]atexit.FnHandle
	notifySubs     map[uint64]func(string, fs.EntryType)
	nextSubID      uint64
	startPageToken string
	globalGen      uint64
	dirGen         map[string]uint64
	inFlightDirs   map[string]int
	dirs           map[string]*cachedDir
	fileParents    map[string][]string
	childDirs      map[string]map[string]struct{}
	totalEntries   int
	dirtySeq       uint64
	savedSeq       uint64
	cleared        bool

	hits               atomic.Int64
	misses             atomic.Int64
	bypasses           atomic.Int64
	invalidations      atomic.Int64
	lastReplayChanges  atomic.Int64
	replayChangesTotal atomic.Int64
	lastSavedAt        atomic.Int64

	saveMu sync.Mutex
}

func (s *driveDirStore) now() time.Time {
	if s != nil && s.nowFn != nil {
		return s.nowFn()
	}
	return time.Now()
}

func (s *driveDirStore) isReady() bool {
	return s != nil && !s.closed.Load() && s.ready.Load()
}

func resolveDirStorePersistPath(configured string) string {
	p := strings.TrimSpace(configured)
	if p == "" || strings.EqualFold(p, dirStoreOff) {
		return ""
	}
	return filepath.Clean(p)
}

func (f *Fs) dirStoreCachedRootID() string {
	if f == nil {
		return ""
	}
	if f.dirCache != nil && f.dirCache.FoundRoot() {
		if id, ok := f.dirCache.Get(""); ok && id != "" {
			return actualID(id)
		}
	}
	return actualID(f.rootFolderID)
}

func computeDirStoreConfigFingerprint(f *Fs, effectiveRootID string) string {
	h := sha256.New()
	add := func(k, v string) {
		fmt.Fprintf(h, "%s=%d:%s;", k, len(v), v)
	}
	add("team_drive", f.opt.TeamDriveID)
	add("root", f.root)
	add("root_folder_id", actualID(effectiveRootID))
	add("enc", f.opt.Enc.String())
	add("skip_gdocs", strconv.FormatBool(f.opt.SkipGdocs))
	add("show_all_gdocs", strconv.FormatBool(f.opt.ShowAllGdocs))
	add("skip_shortcuts", strconv.FormatBool(f.opt.SkipShortcuts))
	add("skip_dangling_shortcuts", strconv.FormatBool(f.opt.SkipDanglingShortcuts))
	add("skip_checksum_gphotos", strconv.FormatBool(f.opt.SkipChecksumGphotos))
	add("use_created_date", strconv.FormatBool(f.opt.UseCreatedDate))
	add("v2_download_min_size", f.opt.V2DownloadMinSize.String())
	add("export_formats", f.opt.ExportExtensions)
	return hex.EncodeToString(h.Sum(nil))
}

// dirStoreIneligibleReason returns a non-empty reason if f cannot safely use
// the V1 persistent directory cache.
func dirStoreIneligibleReason(ctx context.Context, f *Fs) string {
	if !f.isTeamDrive || f.opt.TeamDriveID == "" {
		return "requires a Shared Drive (team_drive)"
	}
	if f.rootFolderID == "appDataFolder" {
		return "appDataFolder is not supported"
	}
	if f.opt.TrashedOnly {
		return "trashed_only is enabled"
	}
	if f.opt.SharedWithMe {
		return "shared_with_me is enabled"
	}
	if f.opt.StarredOnly {
		return "starred_only is enabled"
	}
	if f.opt.AuthOwnerOnly {
		return "auth_owner_only is enabled"
	}
	if f.opt.UseSharedDate {
		return "use_shared_date is enabled"
	}
	if f.opt.SizeAsQuota {
		return "size_as_quota is enabled"
	}
	if fs.GetConfig(ctx).Metadata {
		return "global --metadata is enabled"
	}
	return ""
}

// isDriveItemCacheable reports whether item can be safely stored in the V1
// directory snapshot. Directories containing shortcuts or Google Docs /
// non-blob items fall back to live Drive listings on a per-directory basis.
func isDriveItemCacheable(item *drive.File, rawWasShortcut bool) bool {
	if item == nil {
		return false
	}
	if rawWasShortcut || isShortcut(item) || item.MimeType == shortcutMimeTypeDangling || item.ShortcutDetails != nil || isShortcutID(item.Id) {
		return false
	}
	if item.MimeType != driveFolderType && item.Md5Checksum == "" {
		return false
	}
	return true
}

func toCachedDriveFile(item *drive.File) cachedDriveFile {
	parents := make([]string, 0, len(item.Parents))
	for _, p := range item.Parents {
		if id := actualID(p); id != "" {
			parents = append(parents, id)
		}
	}
	var spaces []string
	if len(item.Spaces) > 0 {
		spaces = append([]string(nil), item.Spaces...)
	}
	return cachedDriveFile{
		ID:             actualID(item.Id),
		Name:           item.Name,
		MimeType:       item.MimeType,
		Size:           item.Size,
		Md5Checksum:    item.Md5Checksum,
		Sha1Checksum:   item.Sha1Checksum,
		Sha256Checksum: item.Sha256Checksum,
		ModifiedTime:   item.ModifiedTime,
		CreatedTime:    item.CreatedTime,
		Parents:        parents,
		ResourceKey:    item.ResourceKey,
		Spaces:         spaces,
	}
}

func fromCachedDriveFile(c cachedDriveFile) *drive.File {
	var parents []string
	if len(c.Parents) > 0 {
		parents = append([]string(nil), c.Parents...)
	}
	var spaces []string
	if len(c.Spaces) > 0 {
		spaces = append([]string(nil), c.Spaces...)
	}
	return &drive.File{
		Id:             c.ID,
		Name:           c.Name,
		MimeType:       c.MimeType,
		Size:           c.Size,
		Md5Checksum:    c.Md5Checksum,
		Sha1Checksum:   c.Sha1Checksum,
		Sha256Checksum: c.Sha256Checksum,
		ModifiedTime:   c.ModifiedTime,
		CreatedTime:    c.CreatedTime,
		Parents:        parents,
		ResourceKey:    c.ResourceKey,
		Spaces:         spaces,
	}
}

// initDirStore attaches f to a shared or newly created driveDirStore when
// dir_cache_persist_path is configured and eligible.
func (f *Fs) initDirStore(ctx context.Context) error {
	persistPath := resolveDirStorePersistPath(f.opt.DirCachePersistPath)
	if persistPath == "" {
		return nil
	}
	if reason := dirStoreIneligibleReason(ctx, f); reason != "" {
		fs.Logf(f, "drive dir cache persistence disabled: %s", reason)
		return nil
	}
	if f.dirCache == nil {
		return nil
	}
	effectiveRootID := f.dirStoreCachedRootID()
	if effectiveRootID == "" {
		return nil
	}

	maxAge := time.Duration(f.opt.DirCachePersistMaxAge)
	if maxAge <= 0 {
		maxAge = defaultDirStorePersistMaxAge
	}
	interval := time.Duration(f.opt.DirCachePersistInterval)
	if interval < 0 {
		interval = 0
	}
	maxEntries := f.opt.DirCachePersistMaxEntries
	if maxEntries <= 0 {
		maxEntries = defaultDirStoreMaxEntries
	}

	key := dirStoreKey{
		primaryName:       baseRemoteName(f.name),
		teamDriveID:       f.opt.TeamDriveID,
		rootPath:          f.root,
		rootFolderID:      effectiveRootID,
		configFingerprint: computeDirStoreConfigFingerprint(f, effectiveRootID),
		persistPath:       persistPath,
	}

	dirStoreRegistry.mu.Lock()
	if existing, ok := dirStoreRegistry.stores[key]; ok && existing != nil && !existing.closing.Load() && !existing.closed.Load() {
		existing.attach(f)
		dirStoreRegistry.mu.Unlock()
		f.dirStore = existing
		f.registerDirStoreAtExit()
		if existing.isReady() {
			existing.hydrateDirCache(f)
		}
		return nil
	}
	if ownerKey, occupied := dirStoreRegistry.pathOwners[persistPath]; occupied && ownerKey != key {
		dirStoreRegistry.mu.Unlock()
		fs.Errorf(f, "drive dir cache persist path %q is already owned by remote %q (team_drive=%q, root=%q); disabling persistence for this instance",
			persistPath, ownerKey.primaryName, ownerKey.teamDriveID, ownerKey.rootPath)
		return nil
	}

	pathState := dirStorePathLock(persistPath)
	pathGen := pathState.gen.Add(1)

	s := &driveDirStore{
		key:               key,
		primaryName:       key.primaryName,
		teamDriveID:       key.teamDriveID,
		rootPath:          key.rootPath,
		rootFolderID:      key.rootFolderID,
		configFingerprint: key.configFingerprint,
		persistPath:       persistPath,
		pathState:         pathState,
		pathGen:           pathGen,
		persistInterval:   interval,
		persistMaxAge:     maxAge,
		maxEntries:        maxEntries,
		stopCh:            make(chan struct{}),
		bgDone:            make(chan struct{}),
		attached:          make(map[*Fs]struct{}),
		exitHandles:       make(map[*Fs]atexit.FnHandle),
		notifySubs:        make(map[uint64]func(string, fs.EntryType)),
		dirGen:            make(map[string]uint64),
		inFlightDirs:      make(map[string]int),
		dirs:              make(map[string]*cachedDir),
		fileParents:       make(map[string][]string),
		childDirs:         make(map[string]map[string]struct{}),
	}
	s.attached[f] = struct{}{}
	dirStoreRegistry.stores[key] = s
	dirStoreRegistry.pathOwners[persistPath] = key
	dirStoreRegistry.mu.Unlock()

	f.dirStore = s
	f.registerDirStoreAtExit()

	s.bootstrap(ctx, f)
	s.startBackgroundSaver()
	return nil
}

func (f *Fs) registerDirStoreAtExit() {
	s := f.dirStore
	if s == nil {
		return
	}
	s.mu.Lock()
	if _, exists := s.exitHandles[f]; exists {
		s.mu.Unlock()
		return
	}
	handle := atexit.Register(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = f.Shutdown(ctx)
	})
	s.exitHandles[f] = handle
	s.mu.Unlock()
}

func (s *driveDirStore) attach(f *Fs) {
	s.mu.Lock()
	s.attached[f] = struct{}{}
	s.mu.Unlock()
}

func (s *driveDirStore) registerNotify(fn func(string, fs.EntryType)) uint64 {
	if s == nil || fn == nil {
		return 0
	}
	s.mu.Lock()
	if s.closing.Load() || s.closed.Load() || s.notifySubs == nil {
		s.mu.Unlock()
		return 0
	}
	s.nextSubID++
	id := s.nextSubID
	s.notifySubs[id] = fn
	s.mu.Unlock()
	return id
}

func (s *driveDirStore) unregisterNotify(id uint64) {
	if s == nil || id == 0 {
		return
	}
	s.mu.Lock()
	delete(s.notifySubs, id)
	s.mu.Unlock()
}

func (s *driveDirStore) snapshotNotifySubs(extra func(string, fs.EntryType)) []func(string, fs.EntryType) {
	s.mu.RLock()
	out := make([]func(string, fs.EntryType), 0, len(s.notifySubs)+1)
	for _, fn := range s.notifySubs {
		if fn != nil {
			out = append(out, fn)
		}
	}
	s.mu.RUnlock()
	if len(out) == 0 && extra != nil {
		out = append(out, extra)
	}
	return out
}

func (s *driveDirStore) attachedList() []*Fs {
	s.mu.RLock()
	out := make([]*Fs, 0, len(s.attached))
	for af := range s.attached {
		out = append(out, af)
	}
	s.mu.RUnlock()
	return out
}

func (s *driveDirStore) broadcastFlushDir(relPath string) {
	relPath = fs.NormalizeDirCachePath(relPath)
	for _, af := range s.attachedList() {
		if af.dirCache == nil {
			continue
		}
		if relPath == "" {
			af.dirCache.ResetRoot()
		} else {
			af.dirCache.FlushDir(relPath)
		}
	}
}

func (s *driveDirStore) broadcastResetRoot() {
	for _, af := range s.attachedList() {
		if af.dirCache != nil {
			af.dirCache.ResetRoot()
		}
	}
}

func (s *driveDirStore) broadcastPutDirPath(relPath, id string) {
	relPath = fs.NormalizeDirCachePath(relPath)
	id = actualID(id)
	if relPath == "" || id == "" {
		return
	}
	for _, af := range s.attachedList() {
		if af.dirCache != nil {
			af.dirCache.Put(relPath, id)
		}
	}
}

// bootstrap loads any valid persisted snapshot, replays offline changes via
// changes.list before marking the store ready, or starts fresh with a current
// startPageToken.
func (s *driveDirStore) bootstrap(ctx context.Context, f *Fs) {
	var snap *persistedDirSnapshot
	var loadErr error
	if s.pathState != nil {
		s.pathState.mu.Lock()
		snap, loadErr = readDirStoreSnapshot(s.persistPath)
		s.pathState.mu.Unlock()
	} else {
		snap, loadErr = readDirStoreSnapshot(s.persistPath)
	}
	if loadErr != nil && !errors.Is(loadErr, os.ErrNotExist) {
		fs.Logf(f, "drive dir cache: ignoring unreadable snapshot %q: %v", s.persistPath, loadErr)
	}

	if snap != nil {
		if reason := s.validateSnapshot(snap); reason != "" {
			fs.Logf(f, "drive dir cache: discarding incompatible snapshot %q (%s)", s.persistPath, reason)
			snap = nil
		}
	}

	if snap != nil {
		s.loadSnapshotLocked(snap)
		// Hydrate dircache temporarily so changes.list can resolve old paths
		// cleanly; moved/deleted dirs will be flushed during replay.
		s.hydrateDirCacheFromSnapshot(f, snap.DirPaths)

		replayCtx, cancel := context.WithTimeout(ctx, dirStoreStartupReplayTimeout)
		replayed, err := s.pollChanges(replayCtx, f, nil)
		cancel()
		if err == nil {
			s.hydrateAllAttachedDirCaches()
			s.ready.Store(true)
			s.mu.RLock()
			dirs, entries := len(s.dirs), s.totalEntries
			s.mu.RUnlock()
			fs.Logf(f, "drive dir cache: restored %d dirs (%d entries) from %q, replayed %d offline change(s)",
				dirs, entries, s.persistPath, replayed)
			return
		}
		fs.Logf(f, "drive dir cache: offline replay failed (%v); discarding snapshot and rebuilding fresh", err)
		_ = s.resetAll(false)
	}

	// Start fresh from a live startPageToken.
	tokenCtx, cancel := context.WithTimeout(ctx, dirStoreStartupReplayTimeout)
	token, err := f.changeNotifyStartPageToken(tokenCtx)
	cancel()
	if err != nil {
		fs.Infof(f, "drive dir cache: failed to get initial startPageToken (will activate on next poll): %v", err)
		return
	}
	s.mu.Lock()
	s.startPageToken = token
	s.mu.Unlock()
	s.ready.Store(true)
}

func (s *driveDirStore) validateSnapshot(snap *persistedDirSnapshot) string {
	if snap.Version != dirStoreVersion {
		return fmt.Sprintf("version %d != %d", snap.Version, dirStoreVersion)
	}
	if snap.TeamDriveID != s.teamDriveID {
		return "team_drive mismatch"
	}
	if snap.RootPath != s.rootPath {
		return "root path mismatch"
	}
	if snap.RootFolderID != s.rootFolderID {
		return "root_folder_id mismatch"
	}
	if snap.ConfigFingerprint != s.configFingerprint {
		return "config fingerprint changed"
	}
	if strings.TrimSpace(snap.StartPageToken) == "" {
		return "missing startPageToken"
	}
	if s.persistMaxAge > 0 && !snap.SavedAt.IsZero() && s.now().Sub(snap.SavedAt) > s.persistMaxAge {
		return fmt.Sprintf("snapshot age %s exceeds max age %s", s.now().Sub(snap.SavedAt).Round(time.Second), s.persistMaxAge)
	}
	return ""
}

func (s *driveDirStore) loadSnapshotLocked(snap *persistedDirSnapshot) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.startPageToken = snap.StartPageToken
	s.dirs = make(map[string]*cachedDir, len(snap.Dirs))
	s.fileParents = make(map[string][]string)
	s.childDirs = make(map[string]map[string]struct{})
	s.totalEntries = 0

	for folderID, pcd := range snap.Dirs {
		if pcd == nil {
			continue
		}
		fid := actualID(folderID)
		if fid == "" {
			continue
		}
		entries := make([]cachedDriveFile, len(pcd.Entries))
		copy(entries, pcd.Entries)
		s.dirs[fid] = &cachedDir{
			Entries:  entries,
			LoadedAt: pcd.LoadedAt,
		}
		s.indexDirEntriesLocked(fid, entries)
		s.totalEntries += len(entries)
	}
	if s.maxEntries > 0 && s.totalEntries > s.maxEntries {
		s.evictIfNeededLocked("")
	}
	s.lastSavedAt.Store(snap.SavedAt.UTC().UnixNano())
}

func (s *driveDirStore) hydrateDirCacheFromSnapshot(f *Fs, dirPaths map[string]string) {
	if f == nil || f.dirCache == nil || len(dirPaths) == 0 {
		return
	}
	for relPath, id := range dirPaths {
		relPath = fs.NormalizeDirCachePath(relPath)
		id = actualID(id)
		if relPath != "" && id != "" {
			f.dirCache.Put(relPath, id)
		}
	}
}

func (s *driveDirStore) hydrateAllAttachedDirCaches() {
	for _, af := range s.attachedList() {
		s.hydrateDirCache(af)
	}
}

// hydrateDirCache walks cached directories reachable from rootFolderID and
// populates f.dirCache so path lookups hit RAM immediately after restart.
func (s *driveDirStore) hydrateDirCache(f *Fs) {
	if f == nil || f.dirCache == nil {
		return
	}
	type pair struct {
		relPath string
		id      string
	}
	var pairs []pair

	s.mu.RLock()
	type node struct {
		id      string
		relPath string
	}
	queue := []node{{id: s.rootFolderID, relPath: ""}}
	visited := map[string]struct{}{s.rootFolderID: {}}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		cd := s.dirs[cur.id]
		if cd == nil {
			continue
		}
		for _, entry := range cd.Entries {
			if entry.MimeType != driveFolderType || entry.ID == "" || entry.Name == "" {
				continue
			}
			childPath := entry.Name
			if cur.relPath != "" {
				childPath = path.Join(cur.relPath, entry.Name)
			}
			pairs = append(pairs, pair{relPath: childPath, id: entry.ID})
			if _, seen := visited[entry.ID]; !seen {
				visited[entry.ID] = struct{}{}
				if _, cached := s.dirs[entry.ID]; cached {
					queue = append(queue, node{id: entry.ID, relPath: childPath})
				}
			}
		}
	}
	s.mu.RUnlock()

	for _, p := range pairs {
		f.dirCache.Put(p.relPath, p.id)
	}
}

func (s *driveDirStore) startBackgroundSaver() {
	if s.persistInterval <= 0 {
		close(s.bgDone)
		return
	}
	if !s.bgStarted.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer close(s.bgDone)
		ticker := time.NewTicker(s.persistInterval)
		defer ticker.Stop()
		for {
			select {
			case <-s.stopCh:
				return
			case <-ticker.C:
				if s.hasUnsavedChanges() {
					if err := s.saveAuto(context.Background()); err != nil {
						fs.Errorf(nil, "drive dir cache: periodic save failed for %q: %v", s.persistPath, err)
					}
				}
			}
		}
	}()
}

func (s *driveDirStore) hasUnsavedChanges() bool {
	s.mu.RLock()
	dirty := !s.cleared && s.dirtySeq > s.savedSeq && s.startPageToken != ""
	s.mu.RUnlock()
	return dirty
}

func (s *driveDirStore) indexDirEntriesLocked(folderID string, entries []cachedDriveFile) {
	var children map[string]struct{}
	for _, e := range entries {
		if e.ID == "" {
			continue
		}
		parents := s.fileParents[e.ID]
		found := false
		for _, p := range parents {
			if p == folderID {
				found = true
				break
			}
		}
		if !found {
			s.fileParents[e.ID] = append(parents, folderID)
		}
		if e.MimeType == driveFolderType {
			if children == nil {
				children = make(map[string]struct{})
			}
			children[e.ID] = struct{}{}
		}
	}
	if len(children) > 0 {
		s.childDirs[folderID] = children
	} else {
		delete(s.childDirs, folderID)
	}
}

// removeDirLocked removes folderID from s.dirs, deletes only this folder's edge
// from fileParents and cleans childDirs. s.dirGen[folderID] is incremented
// whenever any live listing for folderID is in flight, and pruned once neither
// cached nor in flight to keep memory bounded without ABA races.
// Caller must hold s.mu.
func (s *driveDirStore) removeDirLocked(folderID string) bool {
	folderID = actualID(folderID)
	if folderID == "" {
		return false
	}
	cd, ok := s.dirs[folderID]
	if s.inFlightDirs[folderID] > 0 {
		s.dirGen[folderID]++
	} else {
		delete(s.dirGen, folderID)
	}
	if !ok {
		return false
	}
	for _, e := range cd.Entries {
		if e.ID == "" {
			continue
		}
		parents := s.fileParents[e.ID]
		if len(parents) == 0 {
			continue
		}
		kept := parents[:0]
		for _, p := range parents {
			if p != folderID {
				kept = append(kept, p)
			}
		}
		if len(kept) == 0 {
			delete(s.fileParents, e.ID)
		} else {
			s.fileParents[e.ID] = kept
		}
	}
	delete(s.childDirs, folderID)
	s.totalEntries -= len(cd.Entries)
	if s.totalEntries < 0 {
		s.totalEntries = 0
	}
	delete(s.dirs, folderID)
	s.dirtySeq++
	return true
}

func (s *driveDirStore) invalidateDirLocked(folderID string) {
	folderID = actualID(folderID)
	if folderID == "" {
		return
	}
	inFlight := s.inFlightDirs[folderID] > 0
	removed := s.removeDirLocked(folderID)
	if removed || inFlight {
		s.invalidations.Add(1)
	}
}

// invalidateSubtreeLocked invalidates rootID and all cached descendants via
// childDirs BFS. Caller must hold s.mu.
func (s *driveDirStore) invalidateSubtreeLocked(rootID string) {
	rootID = actualID(rootID)
	if rootID == "" {
		return
	}
	queue := []string{rootID}
	visited := map[string]struct{}{rootID: {}}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if children := s.childDirs[cur]; len(children) > 0 {
			for childID := range children {
				if _, seen := visited[childID]; !seen {
					visited[childID] = struct{}{}
					queue = append(queue, childID)
				}
			}
		}
		s.invalidateDirLocked(cur)
	}
}

func (s *driveDirStore) evictIfNeededLocked(keepFolderID string) {
	for s.maxEntries > 0 && s.totalEntries > s.maxEntries && len(s.dirs) > 1 {
		var oldestID string
		var oldestAt int64
		for id, cd := range s.dirs {
			if id == keepFolderID {
				continue
			}
			if oldestID == "" || cd.LoadedAt < oldestAt || (cd.LoadedAt == oldestAt && id < oldestID) {
				oldestID = id
				oldestAt = cd.LoadedAt
			}
		}
		if oldestID == "" {
			break
		}
		s.removeDirLocked(oldestID)
	}
}

// beginDirList registers an in-flight live listing for folderID and captures
// the current global and per-folder generations. Callers must invoke
// endDirList(folderID) when ok is true.
func (s *driveDirStore) beginDirList(folderID string) (globalGen, dirGen uint64, ok bool) {
	if !s.isReady() || s.closing.Load() {
		return 0, 0, false
	}
	folderID = actualID(folderID)
	if folderID == "" {
		return 0, 0, false
	}
	s.mu.Lock()
	if s.startPageToken == "" || !s.isReady() || s.closing.Load() || s.closed.Load() {
		s.mu.Unlock()
		return 0, 0, false
	}
	s.inFlightDirs[folderID]++
	s.opWg.Add(1)
	globalGen = s.globalGen
	dirGen = s.dirGen[folderID]
	s.mu.Unlock()
	return globalGen, dirGen, true
}

// endDirList balances a successful beginDirList call and prunes dirGen for
// uncached folders once no listing remains in flight.
func (s *driveDirStore) endDirList(folderID string) {
	folderID = actualID(folderID)
	if folderID == "" {
		return
	}
	s.mu.Lock()
	if n := s.inFlightDirs[folderID]; n > 1 {
		s.inFlightDirs[folderID] = n - 1
	} else {
		delete(s.inFlightDirs, folderID)
		if _, cached := s.dirs[folderID]; !cached {
			delete(s.dirGen, folderID)
		}
	}
	s.mu.Unlock()
	s.opWg.Done()
}

// getDir returns a shallow copy of cached entries for folderID if present.
func (s *driveDirStore) getDir(folderID string) ([]cachedDriveFile, bool) {
	if !s.isReady() {
		return nil, false
	}
	folderID = actualID(folderID)
	if folderID == "" {
		return nil, false
	}
	s.mu.RLock()
	cd, ok := s.dirs[folderID]
	if !ok {
		s.mu.RUnlock()
		s.misses.Add(1)
		return nil, false
	}
	entries := make([]cachedDriveFile, len(cd.Entries))
	copy(entries, cd.Entries)
	s.mu.RUnlock()
	s.hits.Add(1)
	return entries, true
}

// putDir stores a complete directory listing if no invalidation/change
// occurred since snapshotGen was captured. If cacheable is false, any stale
// cached listing for folderID is removed instead.
func (s *driveDirStore) putDir(folderID string, gGen, dGen uint64, entries []cachedDriveFile, cacheable bool) {
	if !s.isReady() {
		return
	}
	folderID = actualID(folderID)
	if folderID == "" {
		return
	}
	nowSec := s.now().Unix()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() || !s.ready.Load() {
		return
	}
	if !cacheable {
		s.removeDirLocked(folderID)
		return
	}
	if s.globalGen != gGen || s.dirGen[folderID] != dGen {
		return
	}
	if _, existed := s.dirs[folderID]; existed {
		// Replace existing entry without breaking generation guard for others.
		s.removeDirLocked(folderID)
	}
	copied := make([]cachedDriveFile, len(entries))
	copy(copied, entries)
	s.dirs[folderID] = &cachedDir{
		Entries:  copied,
		LoadedAt: nowSec,
	}
	s.indexDirEntriesLocked(folderID, copied)
	s.totalEntries += len(copied)
	s.cleared = false
	s.dirtySeq++
	if s.maxEntries > 0 && s.totalEntries > s.maxEntries {
		s.evictIfNeededLocked(folderID)
	}
}

// invalidateDirIDs invalidates one or more parent folder IDs after a local mutation.
func (s *driveDirStore) invalidateDirIDs(ids ...string) {
	if s == nil || len(ids) == 0 {
		return
	}
	s.mu.Lock()
	seen := make(map[string]struct{}, len(ids))
	for _, raw := range ids {
		id := actualID(raw)
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		s.invalidateDirLocked(id)
	}
	s.mu.Unlock()
}

// invalidateSubtree invalidates targetID and its cached descendants, plus any
// optional parent folder IDs and broadcasts dircache path flushes.
func (s *driveDirStore) invalidateSubtree(targetID string, flushPaths []string, parentIDs ...string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	if targetID != "" {
		s.invalidateSubtreeLocked(targetID)
	}
	for _, pid := range parentIDs {
		if pid != "" {
			s.invalidateDirLocked(pid)
		}
	}
	s.mu.Unlock()

	for _, p := range flushPaths {
		if p != "" {
			s.broadcastFlushDir(p)
		}
	}
}

// lookupCachedDirIDLocked resolves a normalized relative directory path by
// walking s.dirs from s.rootFolderID. Caller must hold s.mu (read or write).
func (s *driveDirStore) lookupCachedDirIDLocked(relPath string) string {
	relPath = fs.NormalizeDirCachePath(relPath)
	if relPath == "" {
		return s.rootFolderID
	}
	curID := s.rootFolderID
	for _, seg := range strings.Split(relPath, "/") {
		if seg == "" {
			continue
		}
		cd := s.dirs[curID]
		if cd == nil {
			return ""
		}
		nextID := ""
		for _, entry := range cd.Entries {
			if entry.MimeType == driveFolderType && entry.Name == seg && entry.ID != "" {
				nextID = entry.ID
				break
			}
		}
		if nextID == "" {
			return ""
		}
		curID = nextID
	}
	return curID
}

// collectReachableDirPathsLocked collects all cached directory relative paths
// reachable from s.rootFolderID. Caller must hold s.mu (read or write).
func (s *driveDirStore) collectReachableDirPathsLocked() map[string]string {
	dirPaths := make(map[string]string)
	type node struct {
		id      string
		relPath string
	}
	queue := []node{{id: s.rootFolderID, relPath: ""}}
	visited := map[string]struct{}{s.rootFolderID: {}}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		cd := s.dirs[cur.id]
		if cd == nil {
			continue
		}
		for _, entry := range cd.Entries {
			if entry.MimeType != driveFolderType || entry.ID == "" || entry.Name == "" {
				continue
			}
			childPath := entry.Name
			if cur.relPath != "" {
				childPath = path.Join(cur.relPath, entry.Name)
			}
			dirPaths[childPath] = entry.ID
			if _, seen := visited[entry.ID]; !seen {
				visited[entry.ID] = struct{}{}
				if _, cached := s.dirs[entry.ID]; cached {
					queue = append(queue, node{id: entry.ID, relPath: childPath})
				}
			}
		}
	}
	return dirPaths
}

// flushPath implements targeted vfs/forget invalidation.
func (s *driveDirStore) flushPath(f *Fs, relPath string, entryType fs.EntryType) {
	if s == nil {
		return
	}
	relPath = fs.NormalizeDirCachePath(relPath)
	resolveID := func(p string) string {
		if p == "" {
			return s.rootFolderID
		}
		if f != nil && f.dirCache != nil {
			if id, ok := f.dirCache.Get(p); ok {
				return actualID(id)
			}
		}
		for _, af := range s.attachedList() {
			if af != f && af.dirCache != nil {
				if id, ok := af.dirCache.Get(p); ok {
					return actualID(id)
				}
			}
		}
		s.mu.RLock()
		id := s.lookupCachedDirIDLocked(p)
		s.mu.RUnlock()
		return id
	}
	if entryType == fs.EntryObject {
		// Only invalidate the single parent folder's cached listing.
		if folderID := resolveID(relPath); folderID != "" {
			s.invalidateDirIDs(folderID)
		}
		return
	}

	// EntryDirectory: flush dir and its subtree.
	if relPath == "" {
		_ = s.resetAll(false)
		return
	}
	targetID := resolveID(relPath)
	parentPath := fs.NormalizeDirCachePath(path.Dir(relPath))
	parentID := resolveID(parentPath)
	s.mu.Lock()
	if targetID != "" {
		s.invalidateSubtreeLocked(targetID)
	}
	if parentID != "" {
		s.invalidateDirLocked(parentID)
	}
	s.mu.Unlock()
	s.broadcastFlushDir(relPath)
}

// resetAll wipes all cached directory listings and resets attached dircaches.
// When removeFile is true, the on-disk snapshot file is also deleted and
// automatic saves remain suppressed until new entries are cached. Any file
// removal error (other than os.ErrNotExist) is returned without suppressing
// future saves.
func (s *driveDirStore) resetAll(removeFile bool) error {
	if s == nil {
		return nil
	}
	wipeLocked := func(markCleared bool) {
		s.globalGen++
		for fid := range s.dirGen {
			if s.inFlightDirs[fid] == 0 {
				delete(s.dirGen, fid)
			}
		}
		s.dirs = make(map[string]*cachedDir)
		s.fileParents = make(map[string][]string)
		s.childDirs = make(map[string]map[string]struct{})
		s.totalEntries = 0
		if markCleared {
			s.cleared = true
			s.savedSeq = s.dirtySeq
		} else {
			s.dirtySeq++
		}
		s.invalidations.Add(1)
	}

	var removeErr error
	if removeFile && s.persistPath != "" {
		// Hold pathState.mu -> saveMu -> s.mu in the exact same order as
		// saveSync so clear cannot race with an in-flight save recreating the
		// file, and never remove a file owned by a newer store generation.
		ps := s.pathState
		if ps == nil {
			ps = dirStorePathLock(s.persistPath)
		}
		ps.mu.Lock()
		s.saveMu.Lock()
		if s.pathGen == 0 || ps.gen.Load() == s.pathGen {
			if err := os.Remove(s.persistPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				removeErr = err
			}
		}
		s.mu.Lock()
		wipeLocked(removeErr == nil)
		s.mu.Unlock()
		s.saveMu.Unlock()
		ps.mu.Unlock()
	} else {
		s.mu.Lock()
		wipeLocked(removeFile)
		s.mu.Unlock()
	}

	s.broadcastResetRoot()
	return removeErr
}

func isInvalidChangeTokenError(err error) bool {
	var gerr *googleapi.Error
	if !errors.As(err, &gerr) {
		return false
	}
	if gerr.Code == http.StatusGone {
		return true
	}
	if gerr.Code == http.StatusBadRequest {
		msg := strings.ToLower(gerr.Message)
		if strings.Contains(msg, "pagetoken") || strings.Contains(msg, "page token") || strings.Contains(msg, "invalid value") {
			return true
		}
		for _, item := range gerr.Errors {
			r := strings.ToLower(item.Reason)
			m := strings.ToLower(item.Message)
			if r == "invalid" || strings.Contains(m, "pagetoken") || strings.Contains(m, "page token") {
				return true
			}
		}
	}
	return false
}

// pollChanges is the single changes.list consumer for both startup offline
// replay and ongoing ChangeNotify polling.
func (s *driveDirStore) pollChanges(ctx context.Context, f *Fs, notifyFunc func(string, fs.EntryType)) (int, error) {
	s.mu.Lock()
	if s.closing.Load() || s.closed.Load() {
		s.mu.Unlock()
		return 0, nil
	}
	s.opWg.Add(1)
	s.mu.Unlock()
	opActive := true
	releaseOp := func() {
		if opActive {
			opActive = false
			s.opWg.Done()
		}
	}
	defer releaseOp()

	s.changeMu.Lock()
	changeLocked := true
	releaseChange := func() {
		if changeLocked {
			changeLocked = false
			s.changeMu.Unlock()
		}
	}
	defer releaseChange()

	if s.closed.Load() {
		return 0, nil
	}

	s.mu.RLock()
	pageToken := s.startPageToken
	s.mu.RUnlock()

	if pageToken == "" {
		token, err := f.changeNotifyStartPageToken(ctx)
		if err != nil {
			return 0, err
		}
		s.mu.Lock()
		if s.closed.Load() {
			s.mu.Unlock()
			return 0, nil
		}
		s.startPageToken = token
		s.mu.Unlock()
		if !s.closing.Load() && !s.closed.Load() {
			s.ready.Store(true)
		}
		return 0, nil
	}

	var allChanges []*drive.Change
	var newStartToken string

	for {
		var changeList *drive.ChangeList
		err := f.pacer.Call(func() (bool, error) {
			changesCall := f.svc.Changes.List(pageToken).
				Fields(googleapi.Field(dirStoreChangeFields))
			if f.opt.ListChunk > 0 {
				changesCall.PageSize(f.opt.ListChunk)
			}
			changesCall.SupportsAllDrives(true)
			changesCall.IncludeItemsFromAllDrives(true)
			if f.isTeamDrive {
				changesCall.DriveId(f.opt.TeamDriveID)
			}
			if f.rootFolderID == "appDataFolder" {
				changesCall.Spaces("appDataFolder")
			}
			changesCall.RestrictToMyDrive(!f.opt.SharedWithMe)
			var callErr error
			changeList, callErr = changesCall.Context(ctx).Do()
			return f.shouldRetry(ctx, callErr)
		})
		if err != nil {
			if notifyFunc != nil && isInvalidChangeTokenError(err) {
				if s.closed.Load() {
					return 0, nil
				}
				s.mu.RLock()
				stalePaths := s.collectReachableDirPathsLocked()
				s.mu.RUnlock()

				s.ready.Store(false)
				s.mu.Lock()
				if s.closed.Load() {
					s.mu.Unlock()
					return 0, nil
				}
				s.startPageToken = ""
				s.mu.Unlock()
				_ = s.resetAll(false)

				subs := s.snapshotNotifySubs(notifyFunc)

				freshToken, tokErr := f.changeNotifyStartPageToken(ctx)
				if tokErr == nil {
					s.mu.Lock()
					if !s.closed.Load() {
						s.startPageToken = freshToken
					}
					s.mu.Unlock()
					if !s.closing.Load() && !s.closed.Load() {
						s.ready.Store(true)
					}
					fs.Logf(f, "drive dir cache: change token expired/invalid (%v); reset cache and re-synced startPageToken", err)
				} else {
					fs.Logf(f, "drive dir cache: change token expired/invalid (%v) and re-sync failed: %v", err, tokErr)
				}

				// Release locks and opWg before invoking user callbacks so a
				// callback that synchronously calls Shutdown cannot deadlock.
				releaseChange()
				releaseOp()
				for _, sub := range subs {
					sub("", fs.EntryDirectory)
					for p := range stalePaths {
						sub(p, fs.EntryDirectory)
					}
				}
				if tokErr != nil {
					return 0, tokErr
				}
				return 0, nil
			}
			return 0, err
		}
		allChanges = append(allChanges, changeList.Changes...)
		switch {
		case changeList.NewStartPageToken != "":
			newStartToken = changeList.NewStartPageToken
		case changeList.NextPageToken != "":
			pageToken = changeList.NextPageToken
			continue
		default:
			return 0, errors.New("drive changes.list returned neither nextPageToken nor newStartPageToken")
		}
		break
	}

	type notifyItem struct {
		relPath   string
		entryType fs.EntryType
	}
	var toNotify []notifyItem
	flushDirPaths := make(map[string]struct{})
	attached := s.attachedList()

	s.mu.Lock()
	if s.closed.Load() {
		s.mu.Unlock()
		return 0, nil
	}
	for _, change := range allChanges {
		if change == nil {
			continue
		}
		fid := actualID(change.FileId)
		if fid == "" {
			continue
		}

		// Collect old cached paths from all attached dircaches before flushing.
		oldPathSet := make(map[string]struct{})
		for _, af := range attached {
			if af.dirCache == nil {
				continue
			}
			if p, ok := af.dirCache.GetInv(fid); ok && p != "" {
				oldPathSet[p] = struct{}{}
			}
		}

		changeIsFile := !change.Removed && change.File != nil && change.File.MimeType != driveFolderType
		for p := range oldPathSet {
			if changeIsFile {
				toNotify = append(toNotify, notifyItem{relPath: p, entryType: fs.EntryObject})
			} else {
				toNotify = append(toNotify, notifyItem{relPath: p, entryType: fs.EntryDirectory})
			}
		}

		// Compute new path notifications using ToStandardName exactly once.
		var newParents []string
		if !change.Removed && change.File != nil {
			stdName := f.opt.Enc.ToStandardName(change.File.Name)
			changeType := fs.EntryDirectory
			if change.File.MimeType != driveFolderType {
				changeType = fs.EntryObject
			}
			if len(change.File.Parents) > 0 {
				for _, rawParent := range change.File.Parents {
					pid := actualID(rawParent)
					if pid == "" {
						continue
					}
					newParents = append(newParents, pid)
					for _, af := range attached {
						if af.dirCache == nil {
							continue
						}
						if parentPath, ok := af.dirCache.GetInv(pid); ok {
							newPath := stdName
							if parentPath != "" {
								newPath = path.Join(parentPath, stdName)
							}
							toNotify = append(toNotify, notifyItem{relPath: newPath, entryType: changeType})
						}
					}
				}
			} else if stdName != "" {
				toNotify = append(toNotify, notifyItem{relPath: stdName, entryType: changeType})
			}
		}

		// Snapshot old parents before invalidating.
		oldParents := append([]string(nil), s.fileParents[fid]...)

		// Invalidate all affected parent folders (old and new).
		for _, pid := range oldParents {
			s.invalidateDirLocked(pid)
		}
		for _, pid := range newParents {
			s.invalidateDirLocked(pid)
		}

		// If the changed item is or may have been a directory, invalidate its
		// cached subtree and schedule dircache prefix flush.
		_, wasCachedDir := s.dirs[fid]
		_, hadCachedChildren := s.childDirs[fid]
		isDirChange := wasCachedDir || hadCachedChildren || len(oldPathSet) > 0 ||
			change.Removed || change.File == nil || change.File.MimeType == driveFolderType
		if isDirChange {
			s.invalidateSubtreeLocked(fid)
			for p := range oldPathSet {
				flushDirPaths[p] = struct{}{}
			}
		}
	}

	s.startPageToken = newStartToken
	if len(allChanges) > 0 && !s.cleared {
		s.dirtySeq++
	}
	s.mu.Unlock()

	for p := range flushDirPaths {
		s.broadcastFlushDir(p)
	}

	n := len(allChanges)
	s.lastReplayChanges.Store(int64(n))
	s.replayChangesTotal.Add(int64(n))

	var subs []func(string, fs.EntryType)
	if notifyFunc != nil && len(toNotify) > 0 {
		subs = s.snapshotNotifySubs(notifyFunc)
	}

	// End store-mutation lifecycle before invoking external callbacks so a
	// callback synchronously calling Shutdown cannot deadlock on opWg/changeMu.
	releaseChange()
	releaseOp()

	if len(subs) > 0 {
		visited := make(map[string]struct{}, len(toNotify))
		for _, item := range toNotify {
			if _, seen := visited[item.relPath]; seen {
				continue
			}
			visited[item.relPath] = struct{}{}
			for _, sub := range subs {
				sub(item.relPath, item.entryType)
			}
		}
	}

	return n, nil
}

// buildSnapshotCopy copies a consistent point-in-time snapshot under a brief
// RLock so gob/zstd encoding and disk I/O never block directory lookups.
// When force is false, automatic saves skip when the store was cleared or has
// no unsaved mutations.
func (s *driveDirStore) buildSnapshotCopy(force bool) (*persistedDirSnapshot, uint64) {
	s.mu.RLock()
	if s.startPageToken == "" {
		s.mu.RUnlock()
		return nil, 0
	}
	if !force && (s.cleared || s.dirtySeq <= s.savedSeq) {
		s.mu.RUnlock()
		return nil, 0
	}
	seq := s.dirtySeq
	dirs := make(map[string]*persistedCachedDir, len(s.dirs))
	for fid, cd := range s.dirs {
		entries := make([]cachedDriveFile, len(cd.Entries))
		copy(entries, cd.Entries)
		dirs[fid] = &persistedCachedDir{
			Entries:  entries,
			LoadedAt: cd.LoadedAt,
		}
	}

	// Build reachable DirPaths map from rootFolderID via BFS so persisted paths
	// are guaranteed consistent with dirs and free of stale moved paths.
	dirPaths := s.collectReachableDirPathsLocked()

	snap := &persistedDirSnapshot{
		Version:           dirStoreVersion,
		TeamDriveID:       s.teamDriveID,
		RootPath:          s.rootPath,
		RootFolderID:      s.rootFolderID,
		ConfigFingerprint: s.configFingerprint,
		StartPageToken:    s.startPageToken,
		SavedAt:           s.now().UTC(),
		Dirs:              dirs,
		DirPaths:          dirPaths,
	}
	s.mu.RUnlock()
	return snap, seq
}

// Save atomically persists the current snapshot to disk even if clear was
// previously requested (used by explicit drive/dircache/save). waitCtx bounds
// only how long the caller waits; an in-flight atomic write is never aborted
// mid-rename.
func (s *driveDirStore) Save(waitCtx context.Context) error {
	return s.saveWithMode(waitCtx, true)
}

// saveAuto persists the snapshot for periodic and shutdown flushes, respecting
// drive/dircache/clear suppression and dirtySeq tracking.
func (s *driveDirStore) saveAuto(waitCtx context.Context) error {
	return s.saveWithMode(waitCtx, false)
}

func (s *driveDirStore) saveWithMode(waitCtx context.Context, force bool) error {
	if s == nil || s.persistPath == "" {
		return nil
	}
	done := make(chan error, 1)
	go func() {
		done <- s.saveSync(force)
	}()
	if waitCtx == nil {
		return <-done
	}
	select {
	case err := <-done:
		return err
	case <-waitCtx.Done():
		return waitCtx.Err()
	}
}

func (s *driveDirStore) saveSync(force bool) error {
	ps := s.pathState
	if ps == nil {
		ps = dirStorePathLock(s.persistPath)
	}
	ps.mu.Lock()
	defer ps.mu.Unlock()
	s.saveMu.Lock()
	defer s.saveMu.Unlock()

	// Refuse to overwrite persistPath if a newer store generation has already
	// taken ownership of this path (e.g. after a timed-out Shutdown).
	if s.pathGen != 0 && ps.gen.Load() != s.pathGen {
		return nil
	}

	snap, seq := s.buildSnapshotCopy(force)
	if snap == nil {
		return nil
	}
	if err := writeDirStoreSnapshot(s.persistPath, snap); err != nil {
		return err
	}
	s.mu.Lock()
	if force {
		s.cleared = false
	}
	if seq > s.savedSeq {
		s.savedSeq = seq
	}
	s.mu.Unlock()
	s.lastSavedAt.Store(snap.SavedAt.UnixNano())
	return nil
}

func waitGroupWithContext(wg *sync.WaitGroup, ctx context.Context) {
	if ctx == nil {
		wg.Wait()
		return
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
}

// detach removes f from the shared store. Only when the last attached *Fs
// detaches is the store unregistered, background saver stopped, in-flight
// listings/polls drained, closed under s.mu, and finally saved.
func (s *driveDirStore) detach(f *Fs, ctx context.Context) error {
	if s == nil {
		return nil
	}
	dirStoreRegistry.mu.Lock()
	s.mu.Lock()
	delete(s.attached, f)
	exitHandle, hasExit := s.exitHandles[f]
	if hasExit {
		delete(s.exitHandles, f)
	}
	remaining := len(s.attached)
	shouldClose := remaining == 0 && !s.closing.Load() && !s.closed.Load()
	if shouldClose {
		s.closing.Store(true)
	}
	s.mu.Unlock()
	if shouldClose {
		if current, ok := dirStoreRegistry.stores[s.key]; ok && current == s {
			delete(dirStoreRegistry.stores, s.key)
		}
		if owner, ok := dirStoreRegistry.pathOwners[s.persistPath]; ok && owner == s.key {
			delete(dirStoreRegistry.pathOwners, s.persistPath)
		}
	}
	dirStoreRegistry.mu.Unlock()

	if hasExit && exitHandle != nil {
		atexit.Unregister(exitHandle)
	}

	if !shouldClose {
		// Another Fs instance still owns the store; flush if dirty without stopping.
		if s.hasUnsavedChanges() {
			return s.saveAuto(ctx)
		}
		return nil
	}

	close(s.stopCh)
	if ctx != nil {
		select {
		case <-s.bgDone:
		case <-ctx.Done():
		}
	} else {
		<-s.bgDone
	}

	// Drain in-flight ListP and pollChanges operations before taking the final
	// closed barrier so completed work is included and nothing mutates after Save.
	waitGroupWithContext(&s.opWg, ctx)

	s.mu.Lock()
	s.closed.Store(true)
	s.ready.Store(false)
	clear(s.notifySubs)
	s.mu.Unlock()

	return s.saveAuto(ctx)
}

func (s *driveDirStore) status() dirStoreStatus {
	if s == nil {
		return dirStoreStatus{}
	}
	s.mu.RLock()
	st := dirStoreStatus{
		Remote:             s.primaryName,
		TeamDrive:          s.teamDriveID,
		RootPath:           s.rootPath,
		RootFolderID:       s.rootFolderID,
		PersistPath:        s.persistPath,
		Ready:              s.ready.Load(),
		AttachedCount:      len(s.attached),
		HasStartPageToken:  s.startPageToken != "",
		CachedDirs:         len(s.dirs),
		CachedEntries:      s.totalEntries,
		MaxEntries:         s.maxEntries,
		Hits:               s.hits.Load(),
		Misses:             s.misses.Load(),
		Bypasses:           s.bypasses.Load(),
		Invalidations:      s.invalidations.Load(),
		LastReplayChanges:  s.lastReplayChanges.Load(),
		ReplayChangesTotal: s.replayChangesTotal.Load(),
	}
	s.mu.RUnlock()
	if ts := s.lastSavedAt.Load(); ts > 0 {
		st.LastSavedAt = time.Unix(0, ts).UTC().Format(time.RFC3339)
	}
	return st
}

func writeDirStoreSnapshot(targetPath string, snap *persistedDirSnapshot) error {
	var rawBuf bytes.Buffer
	if err := gob.NewEncoder(&rawBuf).Encode(snap); err != nil {
		return fmt.Errorf("encode snapshot gob: %w", err)
	}

	var out bytes.Buffer
	out.WriteString(dirStoreMagic)
	var ver [4]byte
	binary.BigEndian.PutUint32(ver[:], dirStoreVersion)
	out.Write(ver[:])

	zw, err := zstd.NewWriter(&out, zstd.WithEncoderLevel(zstd.SpeedFastest))
	if err != nil {
		return fmt.Errorf("create zstd encoder: %w", err)
	}
	if _, err := zw.Write(rawBuf.Bytes()); err != nil {
		_ = zw.Close()
		return fmt.Errorf("compress snapshot: %w", err)
	}
	if err := zw.Close(); err != nil {
		return fmt.Errorf("finish snapshot compression: %w", err)
	}

	sum := sha256.Sum256(out.Bytes())
	out.Write(sum[:])

	dir := filepath.Dir(targetPath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".dircache-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	ok := false
	defer func() {
		if !ok {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(out.Bytes()); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Chmod(0o600); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, targetPath); err != nil {
		return err
	}
	ok = true
	return nil
}

func readDirStoreSnapshot(targetPath string) (*persistedDirSnapshot, error) {
	data, err := os.ReadFile(targetPath)
	if err != nil {
		return nil, err
	}
	const headerLen = len(dirStoreMagic) + 4
	if len(data) < headerLen+sha256.Size {
		return nil, errors.New("snapshot truncated")
	}
	if string(data[:len(dirStoreMagic)]) != dirStoreMagic {
		return nil, errors.New("snapshot magic mismatch")
	}
	ver := binary.BigEndian.Uint32(data[len(dirStoreMagic):headerLen])
	if ver != dirStoreVersion {
		return nil, fmt.Errorf("unsupported snapshot version %d", ver)
	}
	payloadEnd := len(data) - sha256.Size
	wantSum := sha256.Sum256(data[:payloadEnd])
	if !bytes.Equal(wantSum[:], data[payloadEnd:]) {
		return nil, errors.New("snapshot checksum mismatch")
	}

	zr, err := zstd.NewReader(bytes.NewReader(data[headerLen:payloadEnd]))
	if err != nil {
		return nil, fmt.Errorf("create zstd decoder: %w", err)
	}
	defer zr.Close()

	uncompressed, err := io.ReadAll(zr)
	if err != nil {
		return nil, fmt.Errorf("decompress snapshot: %w", err)
	}
	var snap persistedDirSnapshot
	if err := gob.NewDecoder(bytes.NewReader(uncompressed)).Decode(&snap); err != nil {
		return nil, fmt.Errorf("decode snapshot gob: %w", err)
	}
	return &snap, nil
}

func listActiveDirStores() []*driveDirStore {
	dirStoreRegistry.mu.Lock()
	defer dirStoreRegistry.mu.Unlock()
	out := make([]*driveDirStore, 0, len(dirStoreRegistry.stores))
	for _, s := range dirStoreRegistry.stores {
		if s != nil && !s.closed.Load() {
			out = append(out, s)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].primaryName != out[j].primaryName {
			return out[i].primaryName < out[j].primaryName
		}
		if out[i].teamDriveID != out[j].teamDriveID {
			return out[i].teamDriveID < out[j].teamDriveID
		}
		return out[i].rootPath < out[j].rootPath
	})
	return out
}

// resolveDirLive resolves dir directly against Google Drive by walking each
// path segment from rootFolderID via live FindLeaf calls. Used when
// fs.IsDirCacheBypass(ctx) is set so moved or replaced ancestor folders never
// resolve through stale lib/dircache entries.
func (f *Fs) resolveDirLive(ctx context.Context, dir string) (string, error) {
	dir = fs.NormalizeDirCachePath(dir)
	if f.dirCache == nil {
		return "", errors.New("dirCache not initialized")
	}
	curID, err := f.dirCache.RootID(ctx, false)
	if err != nil {
		return "", err
	}
	if dir == "" {
		return curID, nil
	}
	segments := strings.Split(dir, "/")
	prefix := ""
	for _, seg := range segments {
		if seg == "" {
			continue
		}
		if prefix == "" {
			prefix = seg
		} else {
			prefix = path.Join(prefix, seg)
		}
		nextID, found, err := f.FindLeaf(ctx, curID, seg)
		if err != nil {
			return "", err
		}
		if !found {
			if oldID, hadOld := f.dirCache.Get(prefix); hadOld {
				if f.dirStore != nil {
					f.dirStore.invalidateSubtree(actualID(oldID), []string{prefix}, actualID(curID))
				} else {
					f.dirCache.FlushDir(prefix)
				}
			}
			return "", fs.ErrorDirNotFound
		}
		if oldID, hadOld := f.dirCache.Get(prefix); hadOld && actualID(oldID) != actualID(nextID) {
			if f.dirStore != nil {
				f.dirStore.invalidateSubtree(actualID(oldID), []string{prefix}, actualID(curID))
			} else {
				f.dirCache.FlushDir(prefix)
			}
		}
		if f.dirStore != nil {
			f.dirStore.broadcastPutDirPath(prefix, nextID)
		} else {
			f.dirCache.Put(prefix, nextID)
		}
		curID = nextID
	}
	return curID, nil
}

func (f *Fs) invalidateDirStoreIDs(ids ...string) {
	if f == nil || f.dirStore == nil || len(ids) == 0 {
		return
	}
	f.dirStore.invalidateDirIDs(ids...)
}

func (f *Fs) dirStoreParentForPath(relPath string) string {
	if f == nil || f.dirCache == nil {
		return ""
	}
	relPath = fs.NormalizeDirCachePath(relPath)
	if relPath == "" {
		return f.dirStoreCachedRootID()
	}
	parent := fs.NormalizeDirCachePath(path.Dir(relPath))
	if parent == "" {
		return f.dirStoreCachedRootID()
	}
	if id, ok := f.dirCache.Get(parent); ok {
		return actualID(id)
	}
	return ""
}

func (f *Fs) dirStoreParentsForObject(o *baseObject) []string {
	if f == nil || o == nil {
		return nil
	}
	out := make([]string, 0, len(o.parents)+1)
	for _, p := range o.parents {
		if id := actualID(p); id != "" {
			out = append(out, id)
		}
	}
	if pid := f.dirStoreParentForPath(o.remote); pid != "" {
		out = append(out, pid)
	}
	return out
}

// Shutdown flushes and detaches this Fs instance from any shared persistent
// directory cache.
func (f *Fs) Shutdown(ctx context.Context) error {
	if f == nil || f.dirStore == nil {
		return nil
	}
	return f.dirStore.detach(f, ctx)
}

// FlushDirCachePath implements fs.DirCachePathFlusher so targeted vfs/forget
// invalidations clear both the persistent directory store and lib/dircache.
func (f *Fs) FlushDirCachePath(dir string, entryType fs.EntryType) {
	if f == nil {
		return
	}
	dir = fs.NormalizeDirCachePath(dir)
	if f.dirStore != nil {
		f.dirStore.flushPath(f, dir, entryType)
		return
	}
	if f.dirCache == nil || entryType != fs.EntryDirectory {
		return
	}
	if dir == "" {
		f.dirCache.ResetRoot()
	} else {
		f.dirCache.FlushDir(dir)
	}
}
