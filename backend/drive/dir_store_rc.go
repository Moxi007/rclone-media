// Remote control endpoints for the Drive persistent directory cache.

package drive

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/rclone/rclone/fs/rc"
)

func resolveDirStoreFromRC(in rc.Params) (*driveDirStore, error) {
	remoteFilter := ""
	for _, param := range []string{"remote", "fs"} {
		value, err := in.GetString(param)
		if err != nil {
			if rc.IsErrParamNotFound(err) {
				continue
			}
			return nil, err
		}
		if strings.TrimSpace(value) == "" {
			continue
		}
		remoteFilter = normalizeWritePoolRemoteKey(value)
		break
	}
	teamDriveFilter := ""
	if value, err := in.GetString("teamDrive"); err == nil {
		teamDriveFilter = strings.TrimSpace(value)
	} else if !rc.IsErrParamNotFound(err) {
		return nil, err
	}
	rootFilter := ""
	hasRootFilter := false
	if value, err := in.GetString("root"); err == nil {
		rootFilter = strings.Trim(strings.TrimSpace(value), "/")
		hasRootFilter = true
	} else if !rc.IsErrParamNotFound(err) {
		return nil, err
	}

	stores := listActiveDirStores()
	if len(stores) == 0 {
		return nil, fmt.Errorf("drive dir cache: no active persistent directory caches")
	}
	matches := make([]*driveDirStore, 0, len(stores))
	for _, s := range stores {
		if remoteFilter != "" && s.primaryName != remoteFilter {
			continue
		}
		if teamDriveFilter != "" && s.teamDriveID != teamDriveFilter {
			continue
		}
		if hasRootFilter && strings.Trim(s.rootPath, "/") != rootFilter {
			continue
		}
		matches = append(matches, s)
	}
	if len(matches) == 1 {
		return matches[0], nil
	}
	if len(matches) == 0 {
		if remoteFilter != "" && teamDriveFilter != "" {
			return nil, fmt.Errorf("drive dir cache: no active cache for remote %q and teamDrive %q", remoteFilter, teamDriveFilter)
		}
		if remoteFilter != "" {
			return nil, fmt.Errorf("drive dir cache: no active cache for remote %q", remoteFilter)
		}
		return nil, fmt.Errorf("drive dir cache: no active cache for teamDrive %q", teamDriveFilter)
	}
	descs := make([]string, 0, len(matches))
	for _, s := range matches {
		descs = append(descs, fmt.Sprintf("%s(teamDrive=%s,root=%q)", s.primaryName, s.teamDriveID, s.rootPath))
	}
	sort.Strings(descs)
	return nil, fmt.Errorf("drive dir cache: multiple active caches (%s); specify remote and/or teamDrive", strings.Join(descs, ", "))
}

func dirStoreStatusToParams(st dirStoreStatus) rc.Params {
	return rc.Params{
		"remote":             st.Remote,
		"teamDrive":          st.TeamDrive,
		"rootPath":           st.RootPath,
		"rootFolderID":       st.RootFolderID,
		"persistPath":        st.PersistPath,
		"ready":              st.Ready,
		"attachedCount":      st.AttachedCount,
		"hasStartPageToken":  st.HasStartPageToken,
		"cachedDirs":         st.CachedDirs,
		"cachedEntries":      st.CachedEntries,
		"maxEntries":         st.MaxEntries,
		"hits":               st.Hits,
		"misses":             st.Misses,
		"bypasses":           st.Bypasses,
		"invalidations":      st.Invalidations,
		"lastReplayChanges":  st.LastReplayChanges,
		"replayChangesTotal": st.ReplayChangesTotal,
		"lastSavedAt":        st.LastSavedAt,
	}
}

func rcDirCacheStatus(_ context.Context, in rc.Params) (rc.Params, error) {
	s, err := resolveDirStoreFromRC(in)
	if err != nil {
		return nil, err
	}
	return dirStoreStatusToParams(s.status()), nil
}

func rcDirCacheSave(ctx context.Context, in rc.Params) (rc.Params, error) {
	s, err := resolveDirStoreFromRC(in)
	if err != nil {
		return nil, err
	}
	if err := s.Save(ctx); err != nil {
		return nil, err
	}
	return dirStoreStatusToParams(s.status()), nil
}

func rcDirCacheClear(_ context.Context, in rc.Params) (rc.Params, error) {
	s, err := resolveDirStoreFromRC(in)
	if err != nil {
		return nil, err
	}
	if err := s.resetAll(true); err != nil {
		return nil, err
	}
	return dirStoreStatusToParams(s.status()), nil
}

func init() {
	rc.Add(rc.Call{
		Path:  "drive/dircache/status",
		Fn:    rcDirCacheStatus,
		Title: "Show Drive persistent directory cache status",
		Help: `Show statistics and health of the Drive persistent directory cache.

Parameters:
  - remote: drive remote name (optional when only one cache is active)
  - fs: remote path, e.g. "gd:" (optional, alternative to remote)
  - teamDrive: Shared Drive ID (optional)
`,
	})
	rc.Add(rc.Call{
		Path:  "drive/dircache/save",
		Fn:    rcDirCacheSave,
		Title: "Persist the Drive directory cache snapshot now",
		Help: `Atomically flush the Drive persistent directory cache to disk.

Parameters:
  - remote: drive remote name (optional)
  - fs: remote path, e.g. "gd:" (optional)
  - teamDrive: Shared Drive ID (optional)
`,
	})
	rc.Add(rc.Call{
		Path:  "drive/dircache/clear",
		Fn:    rcDirCacheClear,
		Title: "Clear the Drive persistent directory cache",
		Help: `Clear the in-memory and on-disk Drive persistent directory cache.

Parameters:
  - remote: drive remote name (optional)
  - fs: remote path, e.g. "gd:" (optional)
  - teamDrive: Shared Drive ID (optional)
`,
	})
}
