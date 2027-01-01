// Native Shared Drive upload write pool for multiple Drive accounts.
//
// The primary Fs keeps owning all reads, listings, directory cache,
// ChangeNotify, deletes and moves. The write pool only distributes file
// data uploads (Files.Create / Files.Update and resumable chunk uploads)
// across a configured set of Drive remotes which must all point at the
// same Shared Drive as the primary remote.

package drive

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/config/configstruct"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/rclone/rclone/lib/env"
	libpacer "github.com/rclone/rclone/lib/pacer"
	"google.golang.org/api/drive/v3"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
)

const (
	writePoolStrategyLeastUsed    = "least_used"
	writePoolStrategyFillThenNext = "fill_then_next"

	writePoolLedgerOff     = "off"
	writePoolLedgerVersion = 1

	writePoolWindow         = 24 * time.Hour
	writePoolLedgerMaxItems = 24 * 60
)

// writePoolSnapshot is the immutable routing snapshot swapped atomically.
type writePoolSnapshot struct {
	generation       uint64
	members          []*writePoolMember
	strategy         string
	dailySoftLimit   int64
	cooldown         time.Duration
	probeInterval    time.Duration
	rateLimitRetries int
}

// writePoolLedgerEntry is upload bytes and count aggregated into one UTC minute bucket.
type writePoolLedgerEntry struct {
	BucketUnixMin int64 `json:"bucket_unix_min"`
	Bytes         int64 `json:"bytes"`
	Uploads       int64 `json:"uploads,omitempty"`
}

// writePoolLedgerMember is the persisted runtime state of one member.
type writePoolLedgerMember struct {
	Entries       []writePoolLedgerEntry `json:"entries,omitempty"`
	Disabled      bool                   `json:"disabled,omitempty"`
	BlockedAt     time.Time              `json:"blocked_at,omitempty"`
	CooldownUntil time.Time              `json:"cooldown_until,omitempty"`
	LastProbeAt   time.Time              `json:"last_probe_at,omitempty"`
	LastError     string                 `json:"last_error,omitempty"`
	CooldownCount int64                  `json:"cooldown_count,omitempty"`
	FailureCount  int64                  `json:"failure_count,omitempty"`
}

// writePoolLedgerFile is the JSON ledger persisted to disk.
type writePoolLedgerFile struct {
	Version   int                               `json:"version"`
	UpdatedAt time.Time                         `json:"updated_at"`
	Members   map[string]*writePoolLedgerMember `json:"members"`
}

// writePoolMember is one upload target in the write pool.
type writePoolMember struct {
	name        string
	isPrimary   bool
	fingerprint string
	client      *http.Client
	svc         *drive.Service
	pacer       *fs.Pacer

	// All fields below are protected by writePool.mu.
	inFlight                     int
	inFlightBytes                int64
	disabled                     bool
	draining                     bool
	cooldownUntil                time.Time
	blockedAt                    time.Time
	lastProbeAt                  time.Time
	probeInFlight                bool
	consecutiveUserRateLimitHits int
	lastError                    string
	cooldownCount                int64
	failureCount                 int64
	entries                      []writePoolLedgerEntry
	replacement                  *writePoolMember
}

// writePool owns a set of member runtimes and their scheduling state.
type writePool struct {
	primary     *Fs
	primaryName string
	teamDriveID string
	ledgerPath  string // "" means persistence disabled
	nowFn       func() time.Time

	memberLoader   writePoolMemberLoaderFunc
	reloadConfigFn func() error

	snapshot atomic.Pointer[writePoolSnapshot]

	reloadMu        sync.Mutex // serialises hot reloads
	mu              sync.Mutex // protects member runtime state and drainingMembers
	drainingMembers []*writePoolMember
	retiredHistory  map[string]*writePoolLedgerMember
	saveMu          sync.Mutex // serialises ledger file writes
}

// writePoolMemberSpec describes a resolved and validated member remote before
// its upload runtime is materialised. Tests may supply a memberLoader which
// fills client/svc/pacer directly.
type writePoolMemberSpec struct {
	name        string
	isPrimary   bool
	fingerprint string
	opt         *Options
	mapper      configmap.Mapper
	client      *http.Client
	svc         *drive.Service
	pacer       *fs.Pacer
}

// writePoolMemberLoaderFunc resolves and validates one member remote.
type writePoolMemberLoaderFunc func(ctx context.Context, wp *writePool, name string) (*writePoolMemberSpec, error)

// writePoolMemberLoaderHook is the default member loader. Tests can replace it
// or set wp.memberLoader directly through newWritePoolWithHooks.
var writePoolMemberLoaderHook writePoolMemberLoaderFunc = loadWritePoolMemberSpec

// reloadWritePoolConfigFromDisk reloads rclone.conf before a hot reload.
var reloadWritePoolConfigFromDisk = func() error {
	data := config.Data()
	if data == nil {
		return nil
	}
	err := data.Load()
	if errors.Is(err, config.ErrorConfigFileNotFound) {
		return nil
	}
	return err
}

// writeTarget carries the upload runtime and retry policy for one upload.
type writeTarget struct {
	svc    *drive.Service
	client *http.Client
	pacer  *fs.Pacer
	lease  *writeLease
}

// writeLease is one acquired reservation on a pool member.
type writeLease struct {
	pool          *writePool
	member        *writePoolMember
	probe         bool
	reservedBytes int64

	tripped      atomic.Bool
	completeOnce sync.Once
}

// writePoolStatus is the read-only status of a pool.
type writePoolStatus struct {
	Remote         string
	TeamDrive      string
	Strategy       string
	DailySoftLimit int64
	Cooldown       string
	ProbeInterval  string
	Generation     uint64
	Members        []writePoolMemberStatus
	Draining       []writePoolMemberStatus
}

// writePoolMemberStatus is the read-only status of one member.
type writePoolMemberStatus struct {
	Name                     string
	State                    string
	IsPrimary                bool
	Enabled                  bool
	InFlight                 int
	InFlightBytes            int64
	Uploaded24hBytes         int64
	Uploaded24hCount         int64
	Effective24hBytes        int64
	RemainingSoftBytes       int64
	BlockedAt                string
	CooldownUntil            string
	CooldownRemainingSeconds int64
	CooldownCount            int64
	FailureCount             int64
	LastError                string
}

// initWritePool constructs or attaches to the shared write pool for f.
// It returns created=true only when a brand-new pool was registered.
func (f *Fs) initWritePool(ctx context.Context) (created bool, err error) {
	primaryName := baseRemoteName(f.name)
	ledgerPath := resolveWritePoolLedgerPath(f.name, f.opt.WritePoolLedgerPath)
	if existing := findSharedWritePool(primaryName, f.opt.TeamDriveID, ledgerPath); existing != nil {
		f.writePool = existing
		return false, nil
	}
	wp, err := newWritePool(ctx, f)
	if err != nil {
		return false, fmt.Errorf("drive: failed to initialize write pool: %w", err)
	}
	actual, created := registerOrGetWritePool(wp)
	f.writePool = actual
	return created, nil
}

// newWritePool builds a write pool from the primary Fs options without
// registering it until the caller registers or deduplicates it.
func newWritePool(ctx context.Context, f *Fs) (*writePool, error) {
	return newWritePoolWithHooks(ctx, f, nil)
}

// newWritePoolWithHooks builds a write pool and lets tests inject hooks before
// members are resolved.
func newWritePoolWithHooks(ctx context.Context, f *Fs, configure func(*writePool)) (*writePool, error) {
	if f == nil {
		return nil, errors.New("write pool requires a primary drive Fs")
	}
	wp := &writePool{
		primary:        f,
		primaryName:    baseRemoteName(f.name),
		teamDriveID:    f.opt.TeamDriveID,
		ledgerPath:     resolveWritePoolLedgerPath(f.name, f.opt.WritePoolLedgerPath),
		memberLoader:   writePoolMemberLoaderHook,
		reloadConfigFn: reloadWritePoolConfigFromDisk,
		retiredHistory: make(map[string]*writePoolLedgerMember),
	}
	if configure != nil {
		configure(wp)
	}
	if wp.memberLoader == nil {
		wp.memberLoader = loadWritePoolMemberSpec
	}
	if wp.reloadConfigFn == nil {
		wp.reloadConfigFn = reloadWritePoolConfigFromDisk
	}

	if wp.teamDriveID == "" {
		return nil, fmt.Errorf("write_pool_remotes requires team_drive to be set on the primary remote %q", f.name)
	}
	strategy, err := parseWritePoolStrategy(f.opt.WritePoolStrategy)
	if err != nil {
		return nil, err
	}
	names, err := parseWritePoolRemotes(f.opt.WritePoolRemotes)
	if err != nil {
		return nil, err
	}
	if len(names) == 0 {
		return nil, errors.New("write_pool_remotes is empty")
	}
	if time.Duration(f.opt.WritePoolCooldown) <= 0 {
		return nil, errors.New("write_pool_cooldown must be greater than 0")
	}
	if time.Duration(f.opt.WritePoolProbeInterval) < 0 {
		return nil, errors.New("write_pool_probe_interval must be >= 0")
	}
	if f.opt.WritePoolRateLimitRetries < 1 {
		return nil, errors.New("write_pool_rate_limit_retries must be >= 1")
	}

	ledger, ledgerErr := loadWritePoolLedger(wp.ledgerPath)
	if ledgerErr != nil {
		fs.Errorf(nil, "drive write pool: ignoring unreadable ledger %q: %v", wp.ledgerPath, ledgerErr)
	}

	snap := &writePoolSnapshot{
		generation:       1,
		strategy:         strategy,
		dailySoftLimit:   int64(f.opt.WritePoolDailySoftLimit),
		cooldown:         time.Duration(f.opt.WritePoolCooldown),
		probeInterval:    time.Duration(f.opt.WritePoolProbeInterval),
		rateLimitRetries: f.opt.WritePoolRateLimitRetries,
	}
	if ledger != nil {
		for name, rec := range ledger.Members {
			if rec != nil {
				wp.retiredHistory[name] = cloneWritePoolLedgerMember(rec)
			}
		}
	}
	for _, name := range names {
		spec, err := wp.memberLoader(ctx, wp, name)
		if err != nil {
			return nil, fmt.Errorf("write pool member %q: %w", name, err)
		}
		if spec == nil {
			return nil, fmt.Errorf("write pool member %q: loader returned nil spec", name)
		}
		if spec.name == "" {
			spec.name = name
		}
		if err := wp.validateMemberSpec(spec); err != nil {
			return nil, fmt.Errorf("write pool member %q: %w", name, err)
		}
		member, err := wp.materializeMember(ctx, spec, false)
		if err != nil {
			return nil, fmt.Errorf("write pool member %q: %w", name, err)
		}
		if rec := wp.retiredHistory[member.name]; rec != nil {
			applyWritePoolLedgerMember(member, rec)
			delete(wp.retiredHistory, member.name)
		}
		snap.members = append(snap.members, member)
	}
	wp.snapshot.Store(snap)
	return wp, nil
}

func cloneWritePoolLedgerMember(rec *writePoolLedgerMember) *writePoolLedgerMember {
	if rec == nil {
		return nil
	}
	return &writePoolLedgerMember{
		Entries:       append([]writePoolLedgerEntry(nil), rec.Entries...),
		Disabled:      rec.Disabled,
		BlockedAt:     rec.BlockedAt,
		CooldownUntil: rec.CooldownUntil,
		LastProbeAt:   rec.LastProbeAt,
		LastError:     rec.LastError,
		CooldownCount: rec.CooldownCount,
		FailureCount:  rec.FailureCount,
	}
}

func snapshotWritePoolLedgerMemberLocked(m *writePoolMember) *writePoolLedgerMember {
	return &writePoolLedgerMember{
		Entries:       append([]writePoolLedgerEntry(nil), m.entries...),
		Disabled:      m.disabled,
		BlockedAt:     m.blockedAt,
		CooldownUntil: m.cooldownUntil,
		LastProbeAt:   m.lastProbeAt,
		LastError:     m.lastError,
		CooldownCount: m.cooldownCount,
		FailureCount:  m.failureCount,
	}
}

func applyWritePoolLedgerMember(m *writePoolMember, rec *writePoolLedgerMember) {
	m.entries = append([]writePoolLedgerEntry(nil), rec.Entries...)
	m.disabled = rec.Disabled
	m.blockedAt = rec.BlockedAt
	m.cooldownUntil = rec.CooldownUntil
	m.lastProbeAt = rec.LastProbeAt
	m.lastError = rec.LastError
	m.cooldownCount = rec.CooldownCount
	m.failureCount = rec.FailureCount
}

func (wp *writePool) validateMemberSpec(spec *writePoolMemberSpec) error {
	if spec.opt != nil {
		if spec.opt.TeamDriveID == "" {
			return fmt.Errorf("remote has no team_drive set")
		}
		if spec.opt.TeamDriveID != wp.teamDriveID {
			return fmt.Errorf("team_drive %q does not match primary team_drive %q", spec.opt.TeamDriveID, wp.teamDriveID)
		}
	}
	return nil
}

func (wp *writePool) materializeMember(ctx context.Context, spec *writePoolMemberSpec, forceFresh bool) (*writePoolMember, error) {
	m := &writePoolMember{
		name:        spec.name,
		isPrimary:   spec.isPrimary || spec.name == wp.primaryName,
		fingerprint: spec.fingerprint,
	}
	switch {
	case spec.svc != nil:
		m.client = spec.client
		m.svc = spec.svc
		m.pacer = spec.pacer
		if m.pacer == nil {
			return nil, errors.New("member loader returned a service without a pacer")
		}
	case m.isPrimary && !forceFresh:
		m.client = wp.primary.client
		m.svc = wp.primary.svc
		m.pacer = wp.primary.pacer
		if m.svc == nil || m.client == nil || m.pacer == nil {
			return nil, errors.New("primary drive runtime is not initialized")
		}
	default:
		if spec.opt == nil || spec.mapper == nil {
			return nil, errors.New("member loader did not provide a runtime or drive options")
		}
		client, err := createOAuthClient(ctx, spec.opt, spec.name, spec.mapper)
		if err != nil {
			return nil, fmt.Errorf("failed to create oauth client: %w", err)
		}
		svc, err := drive.NewService(context.Background(), option.WithHTTPClient(client))
		if err != nil {
			return nil, fmt.Errorf("couldn't create Drive client: %w", err)
		}
		m.client = client
		m.svc = svc
		m.pacer = fs.NewPacer(ctx, libpacer.NewGoogleDrive(libpacer.MinSleep(spec.opt.PacerMinSleep), libpacer.Burst(spec.opt.PacerBurst)))
	}
	return m, nil
}

// loadWritePoolMemberSpec is the default memberLoader. It resolves the member
// remote through rclone's config system, validates that it is a drive remote on
// the same Shared Drive and computes its configuration fingerprint without
// creating credentials or clients yet.
func loadWritePoolMemberSpec(_ context.Context, wp *writePool, name string) (*writePoolMemberSpec, error) {
	fsInfo, _, _, m, err := fs.ConfigFs(name + ":")
	if err != nil {
		return nil, err
	}
	if fsInfo == nil || fsInfo.Name != "drive" {
		fsName := ""
		if fsInfo != nil {
			fsName = fsInfo.Name
		}
		return nil, fmt.Errorf("remote %q is type %q, want %q", name, fsName, "drive")
	}
	opt := new(Options)
	if err := configstruct.Set(m, opt); err != nil {
		return nil, fmt.Errorf("failed to parse member options: %w", err)
	}
	if opt.TeamDriveID == "" {
		return nil, fmt.Errorf("remote %q has no team_drive set", name)
	}
	if opt.TeamDriveID != wp.teamDriveID {
		return nil, fmt.Errorf("remote %q team_drive %q does not match primary team_drive %q", name, opt.TeamDriveID, wp.teamDriveID)
	}
	return &writePoolMemberSpec{
		name:        name,
		isPrimary:   name == wp.primaryName,
		fingerprint: writePoolMemberFingerprint(m, opt),
		opt:         opt,
		mapper:      m,
	}, nil
}

// writePoolMemberFingerprint hashes the configuration fields that require a
// new client/runtime when changed on hot reload. Volatile OAuth access_token
// and expiry fields are ignored so routine hourly token refreshes do not
// trigger unnecessary member rebuilds.
func writePoolMemberFingerprint(m configmap.Getter, opt *Options) string {
	h := sha256.New()
	add := func(key, value string) {
		fmt.Fprintf(h, "%s=%d:%s;", key, len(value), value)
	}
	for _, key := range []string{
		config.ConfigClientID,
		config.ConfigClientSecret,
		"service_account_file",
		"service_account_credentials",
	} {
		value, _ := m.Get(key)
		add(key, value)
	}
	if opt.ServiceAccountCredentials == "" && opt.ServiceAccountFile != "" {
		saPath := env.ShellExpand(opt.ServiceAccountFile)
		if data, err := os.ReadFile(saPath); err == nil {
			sum := sha256.Sum256(data)
			add("service_account_file_sha256", hex.EncodeToString(sum[:]))
		} else {
			add("service_account_file_err", err.Error())
		}
	}
	tokenRaw, _ := m.Get(config.ConfigToken)
	add(config.ConfigToken, stableOAuthTokenFingerprint(tokenRaw))
	add("team_drive", opt.TeamDriveID)
	add("scope", opt.Scope)
	add("impersonate", opt.Impersonate)
	add("env_auth", strconv.FormatBool(opt.EnvAuth))
	add("disable_http2", strconv.FormatBool(opt.DisableHTTP2))
	add("pacer_min_sleep", time.Duration(opt.PacerMinSleep).String())
	add("pacer_burst", strconv.Itoa(opt.PacerBurst))
	return hex.EncodeToString(h.Sum(nil))
}

func stableOAuthTokenFingerprint(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	var tok struct {
		RefreshToken string `json:"refresh_token"`
		TokenType    string `json:"token_type"`
	}
	if err := json.Unmarshal([]byte(raw), &tok); err == nil && (tok.RefreshToken != "" || tok.TokenType != "") {
		return tok.TokenType + ":" + tok.RefreshToken
	}
	return raw
}

func parseWritePoolStrategy(strategy string) (string, error) {
	switch strings.TrimSpace(strategy) {
	case "", writePoolStrategyLeastUsed:
		return writePoolStrategyLeastUsed, nil
	case writePoolStrategyFillThenNext:
		return writePoolStrategyFillThenNext, nil
	default:
		return "", fmt.Errorf("unsupported write_pool_strategy %q (must be %q or %q)", strategy, writePoolStrategyLeastUsed, writePoolStrategyFillThenNext)
	}
}

func parseWritePoolRemotes(remotes string) ([]string, error) {
	parts := strings.Split(remotes, ",")
	names := make([]string, 0, len(parts))
	seen := make(map[string]bool, len(parts))
	for _, part := range parts {
		name := strings.TrimSpace(part)
		if name == "" || seen[name] {
			continue
		}
		seen[name] = true
		names = append(names, name)
	}
	return names, nil
}

func baseRemoteName(name string) string {
	if open := strings.IndexRune(name, '{'); open >= 0 && strings.HasSuffix(name, "}") {
		return name[:open]
	}
	return name
}

func sanitizeWritePoolName(name string) string {
	var b strings.Builder
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_', r == '.':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "remote"
	}
	return b.String()
}

func resolveWritePoolLedgerPath(primaryName, configured string) string {
	path := strings.TrimSpace(configured)
	if strings.EqualFold(path, writePoolLedgerOff) {
		return ""
	}
	if path != "" {
		return path
	}
	return filepath.Join(config.GetCacheDir(), "drive-writepool", sanitizeWritePoolName(baseRemoteName(primaryName))+".json")
}

func loadWritePoolLedger(path string) (*writePoolLedgerFile, error) {
	if path == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var ledger writePoolLedgerFile
	if err := json.Unmarshal(data, &ledger); err != nil {
		return nil, err
	}
	if ledger.Members == nil {
		ledger.Members = make(map[string]*writePoolLedgerMember)
	}
	return &ledger, nil
}

func writeWritePoolLedger(path string, ledger *writePoolLedgerFile) error {
	data, err := json.MarshalIndent(ledger, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".writepool-*.tmp")
	if err != nil {
		return err
	}
	tmpName := f.Name()
	ok := false
	defer func() {
		if !ok {
			_ = f.Close()
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := f.Write(data); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Chmod(0o600); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	ok = true
	return nil
}

func (wp *writePool) now() time.Time {
	if wp.nowFn != nil {
		return wp.nowFn()
	}
	return time.Now()
}

func entriesBytes(entries []writePoolLedgerEntry) int64 {
	var total int64
	for _, entry := range entries {
		total += entry.Bytes
	}
	return total
}

func entriesUploads(entries []writePoolLedgerEntry) int64 {
	var total int64
	for _, entry := range entries {
		total += entry.Uploads
	}
	return total
}

func writePoolBucketMinute(t time.Time) int64 {
	return t.Unix() / 60
}

// pruneLocked trims ledger entries older than 24 hours and clears expired
// cooldowns. wp.mu must be held.
func (wp *writePool) pruneLocked(snap *writePoolSnapshot, now time.Time) {
	if snap == nil {
		return
	}
	cutoffMin := writePoolBucketMinute(now.Add(-writePoolWindow))
	pruneMember := func(m *writePoolMember) {
		if len(m.entries) > 0 {
			kept := m.entries[:0]
			for _, entry := range m.entries {
				if (entry.Bytes != 0 || entry.Uploads != 0) && entry.BucketUnixMin >= cutoffMin {
					kept = append(kept, entry)
				}
			}
			for i := len(kept); i < len(m.entries); i++ {
				m.entries[i] = writePoolLedgerEntry{}
			}
			m.entries = kept
			if len(m.entries) > writePoolLedgerMaxItems {
				trimOldestEntries(m)
			}
		}
		if !m.cooldownUntil.IsZero() && !now.Before(m.cooldownUntil) {
			m.cooldownUntil = time.Time{}
			m.blockedAt = time.Time{}
			m.lastError = ""
		}
	}
	for _, m := range snap.members {
		pruneMember(m)
	}
	for _, m := range wp.drainingMembers {
		pruneMember(m)
	}
}

func trimOldestEntries(m *writePoolMember) {
	for len(m.entries) > writePoolLedgerMaxItems {
		oldest := 0
		for i := 1; i < len(m.entries); i++ {
			if m.entries[i].BucketUnixMin < m.entries[oldest].BucketUnixMin {
				oldest = i
			}
		}
		copy(m.entries[oldest:], m.entries[oldest+1:])
		m.entries = m.entries[:len(m.entries)-1]
	}
}

func addLedgerEntryLocked(m *writePoolMember, now time.Time, bytes int64) {
	if bytes < 0 {
		bytes = 0
	}
	bucket := writePoolBucketMinute(now)
	for i := range m.entries {
		if m.entries[i].BucketUnixMin == bucket {
			m.entries[i].Bytes += bytes
			m.entries[i].Uploads++
			return
		}
	}
	m.entries = append(m.entries, writePoolLedgerEntry{BucketUnixMin: bucket, Bytes: bytes, Uploads: 1})
	if len(m.entries) > writePoolLedgerMaxItems {
		trimOldestEntries(m)
	}
}

// cleanupDrainingLocked removes drained members whose last in-flight upload
// finished. wp.mu must be held.
func (wp *writePool) cleanupDrainingLocked() {
	if len(wp.drainingMembers) == 0 {
		return
	}
	kept := wp.drainingMembers[:0]
	for _, m := range wp.drainingMembers {
		if m.inFlight > 0 {
			kept = append(kept, m)
		}
	}
	for i := len(kept); i < len(wp.drainingMembers); i++ {
		wp.drainingMembers[i] = nil
	}
	wp.drainingMembers = kept
}

func appendDrainingMember(list []*writePoolMember, m *writePoolMember) []*writePoolMember {
	for _, existing := range list {
		if existing == m {
			return list
		}
	}
	return append(list, m)
}

func memberInCooldown(m *writePoolMember, now time.Time) bool {
	return !m.cooldownUntil.IsZero() && now.Before(m.cooldownUntil)
}

type writePoolCandidate struct {
	member    *writePoolMember
	effective int64
	inFlight  int
}

func selectWritePoolCandidate(strategy string, dailySoftLimit int64, healthy []writePoolCandidate) *writePoolMember {
	if len(healthy) == 0 {
		return nil
	}
	if strategy == writePoolStrategyFillThenNext {
		for _, c := range healthy {
			if c.effective < dailySoftLimit {
				return c.member
			}
		}
		best := healthy[0]
		for _, c := range healthy[1:] {
			if c.effective < best.effective {
				best = c
			}
		}
		return best.member
	}
	// least_used: prefer healthy members below the soft limit, picking the
	// smallest effective bytes with in-flight count and config order tie breaks.
	best := -1
	for i, c := range healthy {
		if c.effective >= dailySoftLimit {
			continue
		}
		if best < 0 || c.effective < healthy[best].effective ||
			(c.effective == healthy[best].effective && c.inFlight < healthy[best].inFlight) {
			best = i
		}
	}
	if best >= 0 {
		return healthy[best].member
	}
	best = 0
	for i := 1; i < len(healthy); i++ {
		c := healthy[i]
		if c.effective < healthy[best].effective ||
			(c.effective == healthy[best].effective && c.inFlight < healthy[best].inFlight) {
			best = i
		}
	}
	return healthy[best].member
}

// acquireWriteLease selects a member before the upload consumes its reader and
// reserves in-flight bytes so concurrent uploads do not pile onto one member.
func (wp *writePool) acquireWriteLease(ctx context.Context, size int64) (*writeTarget, *writeLease, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	now := wp.now()
	wp.mu.Lock()
	snap := wp.snapshot.Load()
	if snap == nil {
		wp.mu.Unlock()
		return nil, nil, errors.New("drive write pool is not initialized")
	}
	wp.pruneLocked(snap, now)
	wp.cleanupDrainingLocked()

	healthy := make([]writePoolCandidate, 0, len(snap.members))
	allDisabled := len(snap.members) > 0
	for _, m := range snap.members {
		if !m.disabled {
			allDisabled = false
		}
		if m.disabled || m.draining || memberInCooldown(m, now) {
			continue
		}
		used := entriesBytes(m.entries)
		healthy = append(healthy, writePoolCandidate{
			member:    m,
			effective: used + m.inFlightBytes,
			inFlight:  m.inFlight,
		})
	}

	var chosen *writePoolMember
	probe := false
	if len(healthy) > 0 {
		chosen = selectWritePoolCandidate(snap.strategy, snap.dailySoftLimit, healthy)
	} else {
		if allDisabled {
			wp.mu.Unlock()
			return nil, nil, fserrors.NoRetryError(errors.New("drive write pool: all members are disabled"))
		}
		if snap.probeInterval > 0 {
			var probeCandidate *writePoolMember
			var probeBase time.Time
			for _, m := range snap.members {
				if m.disabled || m.draining || !memberInCooldown(m, now) || m.probeInFlight {
					continue
				}
				base := m.blockedAt
				if m.lastProbeAt.After(base) {
					base = m.lastProbeAt
				}
				if now.Sub(base) < snap.probeInterval {
					continue
				}
				if probeCandidate == nil || base.Before(probeBase) {
					probeCandidate = m
					probeBase = base
				}
			}
			if probeCandidate != nil {
				chosen = probeCandidate
				probe = true
				probeCandidate.probeInFlight = true
				probeCandidate.lastProbeAt = now
			}
		}
		if chosen == nil {
			var earliest time.Time
			for _, m := range snap.members {
				if m.disabled || m.draining || !memberInCooldown(m, now) {
					continue
				}
				if earliest.IsZero() || m.cooldownUntil.Before(earliest) {
					earliest = m.cooldownUntil
				}
			}
			wp.mu.Unlock()
			stop := wp.primary != nil && wp.primary.opt.StopOnUploadLimit
			if earliest.IsZero() {
				if stop {
					return nil, nil, fserrors.FatalError(errors.New("drive write pool: no healthy members available"))
				}
				return nil, nil, fserrors.RetryErrorf("drive write pool: no healthy members available")
			}
			msg := fmt.Sprintf("drive write pool: all members are cooling down, earliest recovery %s (%s)",
				earliest.UTC().Format(time.RFC3339), earliest.Sub(now).Round(time.Second))
			if stop {
				return nil, nil, fserrors.FatalError(errors.New(msg))
			}
			return nil, nil, fserrors.RetryErrorf("%s", msg)
		}
	}

	reserve := size
	if reserve < 0 {
		reserve = 0
	}
	chosen.inFlight++
	chosen.inFlightBytes += reserve
	wp.mu.Unlock()

	lease := &writeLease{
		pool:          wp,
		member:        chosen,
		probe:         probe,
		reservedBytes: reserve,
	}
	target := &writeTarget{
		svc:    chosen.svc,
		client: chosen.client,
		pacer:  chosen.pacer,
		lease:  lease,
	}
	return target, lease, nil
}

// hasHealthyMember reports whether any enabled current member is not cooling.
func (wp *writePool) hasHealthyMember() bool {
	now := wp.now()
	wp.mu.Lock()
	defer wp.mu.Unlock()
	snap := wp.snapshot.Load()
	if snap == nil {
		return false
	}
	wp.pruneLocked(snap, now)
	for _, m := range snap.members {
		if !m.disabled && !m.draining && !memberInCooldown(m, now) {
			return true
		}
	}
	return false
}

func (l *writeLease) Tripped() bool {
	return l != nil && l.tripped.Load()
}

func (l *writeLease) resetUserRateLimitHits() {
	if l == nil || l.pool == nil || l.member == nil {
		return
	}
	l.pool.mu.Lock()
	target := terminalReplacementLocked(l.member)
	l.member.consecutiveUserRateLimitHits = 0
	if target != l.member {
		target.consecutiveUserRateLimitHits = 0
	}
	l.pool.mu.Unlock()
}

func (l *writeLease) onChunkSuccess() {
	l.resetUserRateLimitHits()
}

// recordUserRateLimitHit increments the member's consecutive userRateLimitExceeded
// counter and reports whether it should trip cooldown now.
func (l *writeLease) recordUserRateLimitHit(snap *writePoolSnapshot) bool {
	if l == nil || l.pool == nil || l.member == nil {
		return false
	}
	wp := l.pool
	now := wp.now()
	wp.mu.Lock()
	defer wp.mu.Unlock()
	wp.pruneLocked(snap, now)
	if snap != nil && entriesBytes(l.member.entries) >= snap.dailySoftLimit {
		l.member.consecutiveUserRateLimitHits = 0
		return true
	}
	l.member.consecutiveUserRateLimitHits++
	retries := 3
	if snap != nil && snap.rateLimitRetries > 0 {
		retries = snap.rateLimitRetries
	}
	if l.member.consecutiveUserRateLimitHits >= retries {
		l.member.consecutiveUserRateLimitHits = 0
		return true
	}
	return false
}

// shouldRetry classifies upload errors and separates transient rate limits
// from confirmed daily upload quota exhaustion.
func (l *writeLease) shouldRetry(ctx context.Context, err error) (bool, error) {
	if fserrors.ContextError(ctx, &err) {
		l.resetUserRateLimitHits()
		return false, err
	}
	if err == nil {
		l.resetUserRateLimitHits()
		return false, nil
	}
	snap := l.pool.snapshot.Load()
	var gerr *googleapi.Error
	if errors.As(err, &gerr) {
		reason := ""
		if len(gerr.Errors) > 0 {
			reason = gerr.Errors[0].Reason
		}
		switch reason {
		case "uploadLimitExceeded", "dailyLimitExceeded", "quotaExceeded", "storageQuotaExceeded":
			l.tripped.Store(true)
			return false, err
		case "teamDriveFileLimitExceeded":
			l.resetUserRateLimitHits()
			if l.pool.primary != nil && l.pool.primary.opt.StopOnUploadLimit {
				return false, fserrors.FatalError(err)
			}
			return false, fserrors.NoRetryError(err)
		case "userRateLimitExceeded":
			if l.recordUserRateLimitHit(snap) {
				l.tripped.Store(true)
				return false, err
			}
			return true, err
		case "rateLimitExceeded":
			l.resetUserRateLimitHits()
			return true, err
		}
		if gerr.Code >= 500 && gerr.Code < 600 {
			l.resetUserRateLimitHits()
			return true, err
		}
		l.resetUserRateLimitHits()
		if l.pool.primary != nil {
			return l.pool.primary.shouldRetry(ctx, err)
		}
		return false, err
	}
	l.resetUserRateLimitHits()
	if l.pool.primary != nil {
		return l.pool.primary.shouldRetry(ctx, err)
	}
	return fserrors.ShouldRetry(err), err
}

// Abort releases an incomplete lease if Complete has not yet been called
// (for example, on panic unwinding or pre-upload metadata failure).
func (l *writeLease) Abort() {
	if l == nil {
		return
	}
	l.complete(0, errors.New("upload aborted"), true)
}

// terminalReplacementLocked walks the replacement chain to the latest member
// representing the same remote name. Caller must hold wp.mu.
func terminalReplacementLocked(m *writePoolMember) *writePoolMember {
	seen := 0
	cur := m
	for cur != nil && cur.replacement != nil {
		cur = cur.replacement
		seen++
		if seen > 1024 {
			break
		}
	}
	return cur
}

// Complete releases the lease reservation and updates the member state.
// Safe to call more than once; only the first call takes effect.
func (l *writeLease) Complete(uploadedBytes int64, uploadErr error) {
	l.complete(uploadedBytes, uploadErr, false)
}

func (l *writeLease) complete(uploadedBytes int64, uploadErr error, aborted bool) {
	if l == nil {
		return
	}
	wp := l.pool
	if wp == nil {
		return
	}
	l.completeOnce.Do(func() {
		now := wp.now()
		wp.mu.Lock()
		snap := wp.snapshot.Load()
		wp.pruneLocked(snap, now)
		m := l.member
		if m.inFlight > 0 {
			m.inFlight--
		}
		if l.reservedBytes > 0 {
			m.inFlightBytes -= l.reservedBytes
			if m.inFlightBytes < 0 {
				m.inFlightBytes = 0
			}
		}
		if l.probe {
			m.probeInFlight = false
		}
		target := terminalReplacementLocked(m)
		tripped := l.tripped.Load()
		switch {
		case uploadErr == nil:
			m.consecutiveUserRateLimitHits = 0
			addLedgerEntryLocked(m, now, uploadedBytes)
			if l.probe {
				m.cooldownUntil = time.Time{}
				m.blockedAt = time.Time{}
				m.lastError = ""
			}
			if target != m {
				target.consecutiveUserRateLimitHits = 0
				addLedgerEntryLocked(target, now, uploadedBytes)
				if l.probe {
					target.cooldownUntil = time.Time{}
					target.blockedAt = time.Time{}
					target.lastError = ""
				}
			}
		case tripped:
			m.consecutiveUserRateLimitHits = 0
			m.failureCount++
			m.cooldownCount++
			if snap != nil {
				m.blockedAt = now
				m.cooldownUntil = now.Add(snap.cooldown)
			} else {
				m.blockedAt = now
				m.cooldownUntil = now.Add(writePoolWindow)
			}
			m.lastError = uploadErr.Error()
			m.probeInFlight = false
			if target != m {
				target.consecutiveUserRateLimitHits = 0
				target.failureCount++
				target.cooldownCount++
				if target.cooldownUntil.Before(m.cooldownUntil) {
					target.blockedAt = m.blockedAt
					target.cooldownUntil = m.cooldownUntil
					target.lastError = m.lastError
				}
			}
		case !aborted && !errors.Is(uploadErr, context.Canceled):
			// Caller-initiated cancellations (such as VFS aborting a temp file upload)
			// are not member failures.
			m.failureCount++
			if target != m {
				target.failureCount++
			}
		}
		// Keep retired history in sync when the terminal member has been
		// removed from the active snapshot so re-adding preserves its ledger.
		if target.draining && target.replacement == nil {
			wp.retiredHistory[target.name] = snapshotWritePoolLedgerMemberLocked(target)
		}
		wp.cleanupDrainingLocked()
		wp.mu.Unlock()
		wp.persist()
	})
}

// withWriteTarget returns a shallow copy of f using target's Drive service,
// client and pacer for post-upload metadata operations (owner/permissions/labels).
func (f *Fs) withWriteTarget(target *writeTarget) *Fs {
	if target == nil || (target.svc == nil && target.pacer == nil && target.client == nil) {
		return f
	}
	clone := *f
	if target.svc != nil {
		clone.svc = target.svc
	}
	if target.pacer != nil {
		clone.pacer = target.pacer
	}
	if target.client != nil {
		clone.client = target.client
	}
	return &clone
}

// acquireWriteLease returns nil target/lease when no write pool is enabled.
func (f *Fs) acquireWriteLease(ctx context.Context, size int64) (*writeTarget, *writeLease, error) {
	if f.writePool == nil {
		return nil, nil, nil
	}
	return f.writePool.acquireWriteLease(ctx, size)
}

// completeWriteLease finalises an upload lease and converts quota trips into
// retryable errors so the upper VFS/copy layer reopens the file and lets the
// pool choose the next healthy member with a fresh reader.
func (f *Fs) completeWriteLease(ctx context.Context, lease *writeLease, remote string, info *drive.File, size int64, err error) error {
	if lease == nil {
		return err
	}
	if err != nil {
		tripped := lease.Tripped()
		if !tripped && ctx != nil && errors.Is(ctx.Err(), context.Canceled) {
			lease.Abort()
			return err
		}
		lease.Complete(0, err)
		if !tripped {
			return err
		}
		cooldown := writePoolWindow
		if snap := lease.pool.snapshot.Load(); snap != nil && snap.cooldown > 0 {
			cooldown = snap.cooldown
		}
		fs.Logf(remote, "drive write pool: member %q entered cooldown (%s): %v", lease.member.name, cooldown, err)
		wrapped := fmt.Errorf("drive write pool member %q reached upload quota, switched to cooldown: %w", lease.member.name, err)
		if f.opt.StopOnUploadLimit && !lease.pool.hasHealthyMember() {
			return fserrors.FatalError(wrapped)
		}
		return fserrors.RetryError(wrapped)
	}
	actual := int64(0)
	if info != nil {
		actual = info.Size
	}
	if actual == 0 && size > 0 {
		actual = size
	}
	lease.Complete(actual, nil)
	if lease.probe {
		fs.Logf(remote, "drive write pool: probe upload succeeded via member %q (%d bytes), cleared cooldown", lease.member.name, actual)
	} else {
		fs.Infof(remote, "drive write pool: uploaded via member %q (%d bytes)", lease.member.name, actual)
	}
	return nil
}

var ledgerPathLocks = struct {
	mu    sync.Mutex
	locks map[string]*sync.Mutex
}{
	locks: make(map[string]*sync.Mutex),
}

func ledgerFileMutex(path string) *sync.Mutex {
	cleaned := filepath.Clean(path)
	ledgerPathLocks.mu.Lock()
	defer ledgerPathLocks.mu.Unlock()
	m, ok := ledgerPathLocks.locks[cleaned]
	if !ok {
		m = new(sync.Mutex)
		ledgerPathLocks.locks[cleaned] = m
	}
	return m
}

// persist copies the ledger under wp.mu and writes it atomically without
// holding wp.mu during disk I/O. A process-wide lock per ledger path prevents
// distinct pools configured with the same ledger file from clobbering each other.
func (wp *writePool) persist() {
	if wp == nil || wp.ledgerPath == "" {
		return
	}
	fileLock := ledgerFileMutex(wp.ledgerPath)
	fileLock.Lock()
	defer fileLock.Unlock()
	wp.saveMu.Lock()
	defer wp.saveMu.Unlock()
	ledger := wp.copyLedger()
	if existing, err := loadWritePoolLedger(wp.ledgerPath); err == nil && existing != nil {
		for name, rec := range existing.Members {
			if _, ok := ledger.Members[name]; !ok && rec != nil {
				ledger.Members[name] = rec
			}
		}
	}
	if err := writeWritePoolLedger(wp.ledgerPath, ledger); err != nil {
		fs.Errorf(nil, "drive write pool: failed to write ledger %q: %v", wp.ledgerPath, err)
	}
}

func (wp *writePool) copyLedger() *writePoolLedgerFile {
	now := wp.now()
	wp.mu.Lock()
	defer wp.mu.Unlock()
	snap := wp.snapshot.Load()
	if snap != nil {
		wp.pruneLocked(snap, now)
	}
	ledger := &writePoolLedgerFile{
		Version:   writePoolLedgerVersion,
		UpdatedAt: now.UTC(),
		Members:   make(map[string]*writePoolLedgerMember),
	}
	add := func(m *writePoolMember) {
		entries := append([]writePoolLedgerEntry(nil), m.entries...)
		ledger.Members[m.name] = &writePoolLedgerMember{
			Entries:       entries,
			Disabled:      m.disabled,
			BlockedAt:     m.blockedAt,
			CooldownUntil: m.cooldownUntil,
			LastProbeAt:   m.lastProbeAt,
			LastError:     m.lastError,
			CooldownCount: m.cooldownCount,
			FailureCount:  m.failureCount,
		}
	}
	if snap != nil {
		for _, m := range snap.members {
			add(m)
		}
	}
	for _, m := range wp.drainingMembers {
		if _, ok := ledger.Members[m.name]; !ok {
			add(m)
		}
	}
	cutoffMin := writePoolBucketMinute(now.Add(-writePoolWindow))
	for name, rec := range wp.retiredHistory {
		if _, ok := ledger.Members[name]; ok || rec == nil {
			continue
		}
		cloned := cloneWritePoolLedgerMember(rec)
		kept := cloned.Entries[:0]
		for _, entry := range cloned.Entries {
			if (entry.Bytes != 0 || entry.Uploads != 0) && entry.BucketUnixMin >= cutoffMin {
				kept = append(kept, entry)
			}
		}
		cloned.Entries = kept
		if !cloned.CooldownUntil.IsZero() && !now.Before(cloned.CooldownUntil) {
			cloned.CooldownUntil = time.Time{}
			cloned.BlockedAt = time.Time{}
			cloned.LastError = ""
		}
		if len(cloned.Entries) == 0 && cloned.CooldownUntil.IsZero() && !cloned.Disabled {
			delete(wp.retiredHistory, name)
			continue
		}
		ledger.Members[name] = cloned
	}
	return ledger
}

func copyWritePoolMemberStateLocked(dst, src *writePoolMember) {
	dst.entries = append([]writePoolLedgerEntry(nil), src.entries...)
	dst.disabled = src.disabled
	dst.blockedAt = src.blockedAt
	dst.cooldownUntil = src.cooldownUntil
	dst.lastProbeAt = src.lastProbeAt
	dst.lastError = src.lastError
	dst.cooldownCount = src.cooldownCount
	dst.failureCount = src.failureCount
}

func (wp *writePool) loadPrimaryOptions() (*Options, error) {
	if wp.primary != nil && wp.primary.m != nil {
		opt := new(Options)
		if err := configstruct.Set(wp.primary.m, opt); err != nil {
			return nil, err
		}
		return opt, nil
	}
	if !fs.ConfigFileHasSection(wp.primaryName) {
		return nil, nil
	}
	ri, err := fs.Find("drive")
	if err != nil {
		return nil, err
	}
	m := fs.ConfigMap(ri.Prefix, ri.Options, wp.primaryName, nil)
	opt := new(Options)
	if err := configstruct.Set(m, opt); err != nil {
		return nil, err
	}
	return opt, nil
}

// Reload rebuilds the pool configuration with a two-phase switch: every new or
// changed member is validated and materialised before the live snapshot is
// swapped. Unchanged members keep their runtime state; removed or replaced
// members become draining until their in-flight uploads finish.
func (wp *writePool) Reload(ctx context.Context, overrideRemotes string) error {
	wp.reloadMu.Lock()
	defer wp.reloadMu.Unlock()

	if wp.reloadConfigFn != nil {
		if err := wp.reloadConfigFn(); err != nil {
			return fmt.Errorf("drive write pool reload: loading config: %w", err)
		}
	}
	primaryOpt, err := wp.loadPrimaryOptions()
	if err != nil {
		return fmt.Errorf("drive write pool reload: reading primary config: %w", err)
	}
	cur := wp.snapshot.Load()
	if cur == nil {
		return errors.New("drive write pool reload: pool is not initialized")
	}

	remotes := strings.TrimSpace(overrideRemotes)
	if remotes == "" {
		if primaryOpt == nil {
			return errors.New("drive write pool reload: write_pool_remotes is not available in config; supply remotes")
		}
		remotes = primaryOpt.WritePoolRemotes
	}
	names, err := parseWritePoolRemotes(remotes)
	if err != nil {
		return fmt.Errorf("drive write pool reload: %w", err)
	}
	if len(names) == 0 {
		return errors.New("drive write pool reload: write_pool_remotes is empty")
	}

	hasPrimaryOpt := primaryOpt != nil
	strategy := cur.strategy
	dailySoftLimit := cur.dailySoftLimit
	cooldown := cur.cooldown
	probeInterval := cur.probeInterval
	rateLimitRetries := cur.rateLimitRetries
	if hasPrimaryOpt {
		if primaryOpt.TeamDriveID == "" {
			return fmt.Errorf("drive write pool reload: primary remote %q has no team_drive set", wp.primaryName)
		}
		if primaryOpt.TeamDriveID != wp.teamDriveID {
			return fmt.Errorf("drive write pool reload: primary team_drive %q does not match running team_drive %q", primaryOpt.TeamDriveID, wp.teamDriveID)
		}
		newStrategy, err := parseWritePoolStrategy(primaryOpt.WritePoolStrategy)
		if err != nil {
			return fmt.Errorf("drive write pool reload: %w", err)
		}
		if time.Duration(primaryOpt.WritePoolCooldown) <= 0 {
			return errors.New("drive write pool reload: write_pool_cooldown must be greater than 0")
		}
		if time.Duration(primaryOpt.WritePoolProbeInterval) < 0 {
			return errors.New("drive write pool reload: write_pool_probe_interval must be >= 0")
		}
		if primaryOpt.WritePoolRateLimitRetries < 1 {
			return errors.New("drive write pool reload: write_pool_rate_limit_retries must be >= 1")
		}
		strategy = newStrategy
		dailySoftLimit = int64(primaryOpt.WritePoolDailySoftLimit)
		cooldown = time.Duration(primaryOpt.WritePoolCooldown)
		probeInterval = time.Duration(primaryOpt.WritePoolProbeInterval)
		rateLimitRetries = primaryOpt.WritePoolRateLimitRetries
	}

	existing := make(map[string]*writePoolMember, len(cur.members))
	for _, m := range cur.members {
		existing[m.name] = m
	}

	type reloadEntry struct {
		member   *writePoolMember
		replaced *writePoolMember
	}
	entries := make([]reloadEntry, 0, len(names))
	newNames := make(map[string]bool, len(names))
	for _, name := range names {
		newNames[name] = true
		old := existing[name]
		spec, err := wp.memberLoader(ctx, wp, name)
		if err != nil {
			return fmt.Errorf("drive write pool reload: member %q: %w", name, err)
		}
		if spec == nil {
			return fmt.Errorf("drive write pool reload: member %q: loader returned nil spec", name)
		}
		spec.name = name
		if err := wp.validateMemberSpec(spec); err != nil {
			return fmt.Errorf("drive write pool reload: member %q: %w", name, err)
		}
		if old != nil && old.fingerprint == spec.fingerprint {
			entries = append(entries, reloadEntry{member: old})
			continue
		}
		forceFresh := old != nil && old.fingerprint != spec.fingerprint
		member, err := wp.materializeMember(ctx, spec, forceFresh)
		if err != nil {
			return fmt.Errorf("drive write pool reload: member %q: %w", name, err)
		}
		entries = append(entries, reloadEntry{member: member, replaced: old})
	}

	wp.mu.Lock()
	// Re-read the current snapshot under wp.mu so concurrent setStrategy calls
	// do not lose their strategy or generation bump.
	latest := wp.snapshot.Load()
	if !hasPrimaryOpt && latest != nil {
		strategy = latest.strategy
	}
	now := wp.now()
	nextDraining := make([]*writePoolMember, 0, len(wp.drainingMembers))
	drainingByName := make(map[string]*writePoolMember, len(wp.drainingMembers))
	for _, m := range wp.drainingMembers {
		if m.inFlight > 0 {
			nextDraining = append(nextDraining, m)
			drainingByName[m.name] = m
		}
	}
	nextMembers := make([]*writePoolMember, 0, len(entries))
	for _, entry := range entries {
		if entry.replaced != nil {
			copyWritePoolMemberStateLocked(entry.member, entry.replaced)
			old := entry.replaced
			old.draining = true
			old.replacement = entry.member
			// Compress replacement chains on older draining members so
			// multiple consecutive reloads propagate completion straight to
			// the newest active member.
			for _, dm := range nextDraining {
				if dm.name == old.name && terminalReplacementLocked(dm) == old {
					dm.replacement = entry.member
				}
			}
			if old.inFlight > 0 {
				nextDraining = appendDrainingMember(nextDraining, old)
			}
		} else if existing[entry.member.name] == nil {
			// Hydrate newly added or re-added member state from an active
			// draining predecessor or persisted retired history.
			if prevDraining := drainingByName[entry.member.name]; prevDraining != nil {
				copyWritePoolMemberStateLocked(entry.member, prevDraining)
				prevDraining.replacement = entry.member
				for _, dm := range nextDraining {
					if dm.name == entry.member.name && dm != prevDraining {
						dm.replacement = entry.member
					}
				}
			} else if rec := wp.retiredHistory[entry.member.name]; rec != nil {
				applyWritePoolLedgerMember(entry.member, rec)
				delete(wp.retiredHistory, entry.member.name)
			}
		}
		nextMembers = append(nextMembers, entry.member)
	}
	for _, old := range cur.members {
		if newNames[old.name] {
			continue
		}
		old.draining = true
		if old.inFlight > 0 {
			nextDraining = appendDrainingMember(nextDraining, old)
		} else {
			wp.retiredHistory[old.name] = snapshotWritePoolLedgerMemberLocked(old)
		}
	}
	wp.drainingMembers = nextDraining
	nextGen := cur.generation + 1
	if latest != nil && latest.generation >= nextGen {
		nextGen = latest.generation + 1
	}
	next := &writePoolSnapshot{
		generation:       nextGen,
		members:          nextMembers,
		strategy:         strategy,
		dailySoftLimit:   dailySoftLimit,
		cooldown:         cooldown,
		probeInterval:    probeInterval,
		rateLimitRetries: rateLimitRetries,
	}
	wp.pruneLocked(next, now)
	wp.cleanupDrainingLocked()
	wp.snapshot.Store(next)
	wp.mu.Unlock()

	wp.persist()
	return nil
}

func (wp *writePool) memberStatusLocked(snap *writePoolSnapshot, m *writePoolMember, now time.Time) writePoolMemberStatus {
	used := entriesBytes(m.entries)
	effective := used + m.inFlightBytes
	remaining := snap.dailySoftLimit - effective
	if remaining < 0 {
		remaining = 0
	}
	inCooldown := memberInCooldown(m, now)
	state := "healthy"
	switch {
	case m.disabled:
		state = "disabled"
	case m.draining:
		state = "draining"
	case inCooldown && m.probeInFlight:
		state = "probing"
	case inCooldown:
		state = "cooldown"
	}
	var remainingSeconds int64
	if inCooldown {
		remainingSeconds = int64(math.Ceil(m.cooldownUntil.Sub(now).Seconds()))
		if remainingSeconds < 1 {
			remainingSeconds = 1
		}
	}
	return writePoolMemberStatus{
		Name:                     m.name,
		State:                    state,
		IsPrimary:                m.isPrimary,
		Enabled:                  !m.disabled,
		InFlight:                 m.inFlight,
		InFlightBytes:            m.inFlightBytes,
		Uploaded24hBytes:         used,
		Uploaded24hCount:         entriesUploads(m.entries),
		Effective24hBytes:        effective,
		RemainingSoftBytes:       remaining,
		BlockedAt:                formatWritePoolTime(m.blockedAt),
		CooldownUntil:            formatWritePoolTime(m.cooldownUntil),
		CooldownRemainingSeconds: remainingSeconds,
		CooldownCount:            m.cooldownCount,
		FailureCount:             m.failureCount,
		LastError:                m.lastError,
	}
}

func formatWritePoolTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

// status returns a consistent snapshot of the pool state.
func (wp *writePool) status() writePoolStatus {
	now := wp.now()
	wp.mu.Lock()
	defer wp.mu.Unlock()
	snap := wp.snapshot.Load()
	if snap == nil {
		return writePoolStatus{}
	}
	wp.pruneLocked(snap, now)
	wp.cleanupDrainingLocked()
	out := writePoolStatus{
		Remote:         wp.primaryName,
		TeamDrive:      wp.teamDriveID,
		Strategy:       snap.strategy,
		DailySoftLimit: snap.dailySoftLimit,
		Cooldown:       snap.cooldown.String(),
		ProbeInterval:  snap.probeInterval.String(),
		Generation:     snap.generation,
		Members:        make([]writePoolMemberStatus, 0, len(snap.members)),
		Draining:       make([]writePoolMemberStatus, 0, len(wp.drainingMembers)),
	}
	for _, m := range snap.members {
		out.Members = append(out.Members, wp.memberStatusLocked(snap, m, now))
	}
	for _, m := range wp.drainingMembers {
		out.Draining = append(out.Draining, wp.memberStatusLocked(snap, m, now))
	}
	return out
}

func (wp *writePool) setEnabled(memberName string, enabled bool) error {
	wp.mu.Lock()
	snap := wp.snapshot.Load()
	if snap == nil {
		wp.mu.Unlock()
		return errors.New("drive write pool is not initialized")
	}
	found := false
	for _, m := range snap.members {
		if m.name == memberName {
			m.disabled = !enabled
			found = true
			break
		}
	}
	wp.mu.Unlock()
	if !found {
		return fmt.Errorf("drive write pool: member %q not found", memberName)
	}
	wp.persist()
	return nil
}

func (wp *writePool) setStrategy(strategy string) error {
	parsed, err := parseWritePoolStrategy(strategy)
	if err != nil {
		return err
	}
	wp.mu.Lock()
	cur := wp.snapshot.Load()
	if cur == nil {
		wp.mu.Unlock()
		return errors.New("drive write pool is not initialized")
	}
	next := *cur
	next.strategy = parsed
	next.generation = cur.generation + 1
	wp.snapshot.Store(&next)
	wp.mu.Unlock()
	return nil
}

func (wp *writePool) clearCooldown(memberName string) error {
	now := wp.now()
	wp.mu.Lock()
	snap := wp.snapshot.Load()
	if snap == nil {
		wp.mu.Unlock()
		return errors.New("drive write pool is not initialized")
	}
	wp.pruneLocked(snap, now)
	matched := 0
	clear := func(m *writePoolMember) {
		m.cooldownUntil = time.Time{}
		m.blockedAt = time.Time{}
		m.lastError = ""
		m.consecutiveUserRateLimitHits = 0
		matched++
	}
	if memberName == "*" {
		for _, m := range snap.members {
			clear(m)
		}
		for _, m := range wp.drainingMembers {
			clear(m)
		}
	} else {
		for _, m := range snap.members {
			if m.name == memberName {
				clear(m)
				break
			}
		}
		if matched == 0 {
			for _, m := range wp.drainingMembers {
				if m.name == memberName {
					clear(m)
					break
				}
			}
		}
	}
	wp.mu.Unlock()
	if matched == 0 {
		return fmt.Errorf("drive write pool: member %q not found", memberName)
	}
	wp.persist()
	return nil
}
