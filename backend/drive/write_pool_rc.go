// Remote control endpoints for the Drive upload write pool.

package drive

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/rclone/rclone/fs/rc"
)

type writePoolKey struct {
	primaryName string
	teamDriveID string
	ledgerPath  string
}

var writePoolRegistry = struct {
	mu    sync.RWMutex
	pools map[writePoolKey]*writePool
}{
	pools: make(map[writePoolKey]*writePool),
}

func makeWritePoolKey(primaryName, teamDriveID, ledgerPath string) writePoolKey {
	return writePoolKey{
		primaryName: baseRemoteName(strings.TrimSpace(primaryName)),
		teamDriveID: strings.TrimSpace(teamDriveID),
		ledgerPath:  strings.TrimSpace(ledgerPath),
	}
}

func (wp *writePool) registryKey() writePoolKey {
	return makeWritePoolKey(wp.primaryName, wp.teamDriveID, wp.ledgerPath)
}

func findSharedWritePool(primaryName, teamDriveID, ledgerPath string) *writePool {
	key := makeWritePoolKey(primaryName, teamDriveID, ledgerPath)
	writePoolRegistry.mu.RLock()
	defer writePoolRegistry.mu.RUnlock()
	return writePoolRegistry.pools[key]
}

func registerOrGetWritePool(wp *writePool) (*writePool, bool) {
	if wp == nil {
		return nil, false
	}
	key := wp.registryKey()
	writePoolRegistry.mu.Lock()
	defer writePoolRegistry.mu.Unlock()
	if existing, ok := writePoolRegistry.pools[key]; ok && existing != nil {
		return existing, false
	}
	writePoolRegistry.pools[key] = wp
	return wp, true
}

func registerWritePool(wp *writePool) {
	if wp == nil {
		return
	}
	key := wp.registryKey()
	writePoolRegistry.mu.Lock()
	writePoolRegistry.pools[key] = wp
	writePoolRegistry.mu.Unlock()
}

func unregisterWritePool(wp *writePool) {
	if wp == nil {
		return
	}
	key := wp.registryKey()
	writePoolRegistry.mu.Lock()
	if current, ok := writePoolRegistry.pools[key]; ok && current == wp {
		delete(writePoolRegistry.pools, key)
	}
	writePoolRegistry.mu.Unlock()
}

func normalizeWritePoolRemoteKey(value string) string {
	value = strings.TrimSpace(value)
	if colon := strings.IndexByte(value, ':'); colon >= 0 {
		value = value[:colon]
	}
	return baseRemoteName(strings.TrimSpace(value))
}

func resolveWritePoolFromRC(in rc.Params) (*writePool, error) {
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

	writePoolRegistry.mu.RLock()
	defer writePoolRegistry.mu.RUnlock()
	if len(writePoolRegistry.pools) == 0 {
		return nil, fmt.Errorf("drive write pool: no active write pools")
	}
	matches := make([]*writePool, 0, len(writePoolRegistry.pools))
	for key, wp := range writePoolRegistry.pools {
		if remoteFilter != "" && key.primaryName != remoteFilter {
			continue
		}
		if teamDriveFilter != "" && key.teamDriveID != teamDriveFilter {
			continue
		}
		matches = append(matches, wp)
	}
	if len(matches) == 1 {
		return matches[0], nil
	}
	if len(matches) == 0 {
		if remoteFilter != "" && teamDriveFilter != "" {
			return nil, fmt.Errorf("drive write pool: no active write pool for remote %q and teamDrive %q", remoteFilter, teamDriveFilter)
		}
		if remoteFilter != "" {
			return nil, fmt.Errorf("drive write pool: no active write pool for remote %q", remoteFilter)
		}
		return nil, fmt.Errorf("drive write pool: no active write pool for teamDrive %q", teamDriveFilter)
	}
	descs := make([]string, 0, len(matches))
	for _, wp := range matches {
		descs = append(descs, fmt.Sprintf("%s(teamDrive=%s)", wp.primaryName, wp.teamDriveID))
	}
	sort.Strings(descs)
	return nil, fmt.Errorf("drive write pool: multiple active write pools (%s); specify remote and/or teamDrive", strings.Join(descs, ", "))
}

func writePoolMemberStatusToParams(m writePoolMemberStatus) rc.Params {
	return rc.Params{
		"name":                     m.Name,
		"state":                    m.State,
		"isPrimary":                m.IsPrimary,
		"enabled":                  m.Enabled,
		"inFlight":                 m.InFlight,
		"inFlightBytes":            m.InFlightBytes,
		"uploaded24hBytes":         m.Uploaded24hBytes,
		"uploaded24hCount":         m.Uploaded24hCount,
		"effective24hBytes":        m.Effective24hBytes,
		"remainingSoftBytes":       m.RemainingSoftBytes,
		"blockedAt":                m.BlockedAt,
		"cooldownUntil":            m.CooldownUntil,
		"cooldownRemainingSeconds": m.CooldownRemainingSeconds,
		"cooldownCount":            m.CooldownCount,
		"failureCount":             m.FailureCount,
		"lastError":                m.LastError,
	}
}

func writePoolStatusToParams(status writePoolStatus) rc.Params {
	members := make([]any, 0, len(status.Members))
	for _, m := range status.Members {
		members = append(members, writePoolMemberStatusToParams(m))
	}
	draining := make([]any, 0, len(status.Draining))
	for _, m := range status.Draining {
		draining = append(draining, writePoolMemberStatusToParams(m))
	}
	return rc.Params{
		"remote":         status.Remote,
		"teamDrive":      status.TeamDrive,
		"strategy":       status.Strategy,
		"dailySoftLimit": status.DailySoftLimit,
		"cooldown":       status.Cooldown,
		"probeInterval":  status.ProbeInterval,
		"generation":     status.Generation,
		"members":        members,
		"draining":       draining,
	}
}

func rcWritePoolStatus(_ context.Context, in rc.Params) (rc.Params, error) {
	wp, err := resolveWritePoolFromRC(in)
	if err != nil {
		return nil, err
	}
	return writePoolStatusToParams(wp.status()), nil
}

func rcWritePoolSetEnabled(_ context.Context, in rc.Params) (rc.Params, error) {
	wp, err := resolveWritePoolFromRC(in)
	if err != nil {
		return nil, err
	}
	member, err := in.GetString("member")
	if err != nil {
		return nil, err
	}
	enabled, err := in.GetBool("enabled")
	if err != nil {
		return nil, err
	}
	if err := wp.setEnabled(member, enabled); err != nil {
		return nil, err
	}
	return writePoolStatusToParams(wp.status()), nil
}

func rcWritePoolSetStrategy(_ context.Context, in rc.Params) (rc.Params, error) {
	wp, err := resolveWritePoolFromRC(in)
	if err != nil {
		return nil, err
	}
	strategy, err := in.GetString("strategy")
	if err != nil {
		return nil, err
	}
	if err := wp.setStrategy(strategy); err != nil {
		return nil, rc.NewErrParamInvalid(err)
	}
	return writePoolStatusToParams(wp.status()), nil
}

func rcWritePoolClearCooldown(_ context.Context, in rc.Params) (rc.Params, error) {
	wp, err := resolveWritePoolFromRC(in)
	if err != nil {
		return nil, err
	}
	member, err := in.GetString("member")
	if err != nil {
		return nil, err
	}
	if err := wp.clearCooldown(member); err != nil {
		return nil, err
	}
	return writePoolStatusToParams(wp.status()), nil
}

func rcWritePoolReload(ctx context.Context, in rc.Params) (rc.Params, error) {
	wp, err := resolveWritePoolFromRC(in)
	if err != nil {
		return nil, err
	}
	remotes := ""
	if value, err := in.GetString("remotes"); err == nil {
		remotes = value
	} else if !rc.IsErrParamNotFound(err) {
		return nil, err
	}
	if err := wp.Reload(ctx, remotes); err != nil {
		return nil, err
	}
	return writePoolStatusToParams(wp.status()), nil
}

func init() {
	rc.Add(rc.Call{
		Path:  "drive/writepool/status",
		Fn:    rcWritePoolStatus,
		Title: "Show Drive write pool status",
		Help: `Show the Drive upload write pool status.

Parameters:
  - remote: primary drive remote name (optional when only one pool is active)
  - fs: remote path, e.g. "gd:" (optional, alternative to remote)
`,
	})
	rc.Add(rc.Call{
		Path:  "drive/writepool/set-enabled",
		Fn:    rcWritePoolSetEnabled,
		Title: "Enable or disable a Drive write pool member",
		Help: `Enable or disable a Drive write pool member.

Parameters:
  - member: member remote name (required)
  - enabled: true or false (required)
  - remote: primary drive remote name (optional)
`,
	})
	rc.Add(rc.Call{
		Path:  "drive/writepool/set-strategy",
		Fn:    rcWritePoolSetStrategy,
		Title: "Set the Drive write pool strategy",
		Help: `Set the Drive write pool scheduling strategy.

Parameters:
  - strategy: "least_used" or "fill_then_next" (required)
  - remote: primary drive remote name (optional)
`,
	})
	rc.Add(rc.Call{
		Path:  "drive/writepool/clear-cooldown",
		Fn:    rcWritePoolClearCooldown,
		Title: "Clear cooldown on Drive write pool members",
		Help: `Clear cooldown state on Drive write pool members.

Parameters:
  - member: member remote name or "*" for all members (required)
  - remote: primary drive remote name (optional)
`,
	})
	rc.Add(rc.Call{
		Path:  "drive/writepool/reload",
		Fn:    rcWritePoolReload,
		Title: "Reload the Drive write pool configuration",
		Help: `Reload the Drive write pool from the rclone config file.

Parameters:
  - remote: primary drive remote name (optional)
  - remotes: comma separated list of member remote names (optional; defaults
    to write_pool_remotes from the reloaded primary remote config)
`,
	})
}
