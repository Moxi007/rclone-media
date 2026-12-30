# rclone-media

基于上游 `rclone v1.76.1` 的最小侵入式 Fork，面向 Emby / MoviePilot 媒体栈场景，仅包含 2 个独立隔离的增强模块，未改动 `vfs/` 内核。

## 新增模块

### 1. 同进程共享 `*vfs.VFS` 内嵌只读 HTTP / UDS 服务（`cmd/mountlib/vfshttp`）

在 `rclone mount` 同一进程内复用已挂载的 `*vfs.VFS` 暴露只读单文件 HTTP Range 服务（支持 TCP 与 Unix Domain Socket），供 `emby-streamer` 等播流代理绕过 FUSE 直读：

- **共享 VFS 缓存与 dirty 文件可读**：100% 命中本地 VFS 缓存盘，且对刚入库尚未传完远端的 dirty 文件（`DirEntry() == nil`）正常返回 `200`/`206`（解决原版 `serve http` 返回 `404` 的限制）。
- **流媒体协议友好**：显式设置 `Content-Type`（避免 Range seek 时触发 512B 嗅探回源）、`Accept-Ranges: bytes`（未知大小返回 `none`）和弱 `ETag`，不启用目录列举、ZIP 下载或 gzip 压缩。
- **安全边界**：默认拒绝在非 loopback TCP 上无鉴权监听；支持 Bearer Token 与 Basic Auth（SHA-256 常量时间比对）；UDS 采用 `0700` 临时目录预 `chmod` + 父目录 `flock` + `os.Link`（`EEXIST`）原子发布并按 inode 归属安全清理。
- **优雅退出与观测**：先停 HTTP（默认 `5s` 优雅等待，超时强制断开长流）再卸载 FUSE 并释放 VFS；提供只读 RC 接口 `vfs/http/stats` 输出活跃流数 `totalActiveStreams`（不含凭据），便于外围脚本联动 `core/bwlimit` 在播流时自动下调上传速率。

#### Mount 新增参数

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--vfs-http-addr` | `""`（关闭） | 监听地址，如 `127.0.0.1:8088` 或 `unix:///run/rclone-vfs/vfs.sock` |
| `--vfs-http-base-url` | `""` | 可选 URL 路径前缀（如 `/vfs`） |
| `--vfs-http-token` | `""` | 可选 Bearer Token（非 loopback TCP 建议必填） |
| `--vfs-http-user` / `--vfs-http-pass` | `""` | 可选 Basic Auth 账号密码（需成对设置） |
| `--vfs-http-allow-insecure-remote` | `false` | 显式允许非 loopback TCP 无鉴权监听 |
| `--vfs-http-unix-socket-mode` | `0660` | Unix Socket 权限（八进制 `0001`~`0777`） |
| `--vfs-http-read-header-timeout` | `10s` | HTTP 请求头读取超时 |
| `--vfs-http-idle-timeout` | `60s` | Keep-Alive 空闲超时 |
| `--vfs-http-shutdown-timeout` | `5s` | 优雅退出等待超时，超时后强制中断在途长流 |

#### RC 查询示例

```bash
rclone rc --rc-addr 127.0.0.1:5572 vfs/http/stats
```

---

### 2. Google Drive 原生共享盘多账号写入池（`backend/drive`）

在 `backend/drive` 内部原生支持同一 Shared Drive（`team_drive`）下的多账号上传写入池，取代 `union(gd_pool)`：

- **读写分离**：主账号固定负责读、列目录、单份 `dircache`、`ChangeNotify`、删除与移动；写入池仅分摊文件上传（小文件 `Create`/`Update`、大文件 resumable 上传及上传后元数据回调）。
- **共享盘强校验与独立运行态**：强制主账号及池内全部成员 `team_drive` 非空且一致；每个成员拥有独立的 OAuth Client / Token 刷新落盘、Drive Service 与 Pacer。
- **观察型冷却 + 24h 滚动账本**：支持 `least_used`（默认，含并发 `inFlightBytes` 预留防扎堆）与 `fill_then_next`；准确区分日配额上限、共享盘文件数上限与瞬时 QPS 限流，不原地重读 `io.Reader`，触顶冷却后返回可重试错误交由上层 VFS `writeback` 重新打开本地缓存文件自动切号；支持全员冷却后的半开试探恢复。
- **零重启热重载**：修改 `rclone.conf` 后调用 `drive/writepool/reload` 两阶段校验切换快照，移除成员进入 `draining` 等在途上传自然结束，不中断挂载和容器。

#### `rclone.conf` 配置示例

```ini
[gd]
type = drive
scope = drive
team_drive = <SHARED_DRIVE_ID>
client_id = ...
client_secret = ...
token = ...
write_pool_remotes = gd,gd2
write_pool_strategy = least_used
write_pool_daily_soft_limit = 700Gi
write_pool_cooldown = 24h
write_pool_probe_interval = 30m
write_pool_rate_limit_retries = 3
# 留空默认写入 <rclone cache dir>/drive-writepool/<remote>.json；设为 off 禁用落盘
write_pool_ledger_path = /var/lib/rclone/drive-writepool-gd.json

[gd2]
type = drive
scope = drive
team_drive = <SHARED_DRIVE_ID>
client_id = ...
client_secret = ...
token = ...

[merged]
type = combine
upstreams = cat=gd:
```

#### RC 控制命令（不接收或返回任何凭据）

```bash
# 查看各成员状态、24h 已传与冷却倒计时
rclone rc --rc-addr 127.0.0.1:5572 drive/writepool/status

# 禁用 / 启用指定成员（禁用后新上传立即跳过，在途上传自然完成）
rclone rc --rc-addr 127.0.0.1:5572 drive/writepool/set-enabled member=gd2 enabled=false

# 动态切换策略（least_used / fill_then_next）
rclone rc --rc-addr 127.0.0.1:5572 drive/writepool/set-strategy strategy=fill_then_next

# 清除单个或全部成员冷却
rclone rc --rc-addr 127.0.0.1:5572 drive/writepool/clear-cooldown member=gd2
rclone rc --rc-addr 127.0.0.1:5572 drive/writepool/clear-cooldown member="*"

# 修改 rclone.conf 新增 [gd3] 后零重启热重载
rclone rc --rc-addr 127.0.0.1:5572 drive/writepool/reload
# 或显式指定成员名列表（仅名称，不传凭据）
rclone rc --rc-addr 127.0.0.1:5572 drive/writepool/reload remotes=gd,gd2,gd3
```

---

## 编译与上游同步

### 编译带版本后缀的 Linux 二进制

```bash
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build \
  -ldflags "-s -w -X github.com/rclone/rclone/fs.VersionSuffix=media" \
  -o rclone-media-linux-amd64 .
```

### 运行测试

```bash
go test -race -count=1 ./cmd/mountlib/... ./backend/drive/...
```

### 同步上游新版（Rebase）

两个模块分别隔离在 `cmd/mountlib/` 与 `backend/drive/`，升级上游版本时直接 rebase 即可：

```bash
git fetch upstream --tags
git checkout -b media-v1.77.0 media-v1.76.1
git rebase --onto v1.77.0 v1.76.1
```
