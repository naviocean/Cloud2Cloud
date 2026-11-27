# Architecture & Implementation Plan: Cloud2Cloud (`c2c`)

- **PRD Reference:** [cloud2cloud-prd.md](file:///Users/naviocean/Working/LinhTinh/Cloud2Cloud/docs/prds/cloud2cloud-prd.md)
- **Primary Domain Router Skill:** `golang-expert`
- **Target Language & Build:** Go 1.27+, `CGO_ENABLED=0` static Linux binary

---

## 1. System Architecture

```text
+-------------------------------------------------------------------+
|                     CLI / TUI (cobra + bubbletea)                 |
|  commands: auth | sync | resume | status                          |
+---------------------------------+---------------------------------+
                                  |
                                  v
+-------------------------------------------------------------------+
|            Job Orchestrator & 2-Lane Worker Pool                  |
|  - Discovery & Folder Tree Sync (per-parent mutex deduplication)  |
|  - Large Lane (>= 16MB, max 2 workers): Resumable Chunk Loop      |
|  - Small Lane (< 16MB, max 4-6 workers): Multipart Upload         |
|  - Exponential Backoff + Jitter, Daily Quota Guard, TeeReader MD5 |
+----------------+---------------------------------+----------------+
                 |                                 |
                 v                                 v
+--------------------------------+  +-------------------------------+
|  SQLite Store (WAL mode)       |  |  Provider Interfaces          |
|  - jobs, folders, files        |  |  - Source: List, ReadRange    |
|  - upload_uri, uploaded_bytes  |  |  - Dest: EnsureFolder,        |
+--------------------------------+  |    UploadSmall, Resumable*    |
                                    +-------+---------------+-------+
                                            |               |
                                            v               v
                                     [onedrive]          [gdrive]
                                  (MS Graph v1.0)    (Google Drive v3)
                                            |               ^
                                            +-- sync.Pool --+
                                            (8-16MB RAM chunks,
                                             0 bytes to disk)
```

---

## 2. Project Directory Structure

```text
Cloud2Cloud/
├── cmd/
│   └── c2c/
│       └── main.go                  # Entrypoint, signal handling, GOMEMLIMIT check
├── internal/
│   ├── config/
│   │   └── config.go                # CLI/env config, lane concurrency, chunk size (256KB aligned)
│   ├── store/
│   │   ├── schema.sql               # SQLite WAL DDL (jobs, folders, files)
│   │   ├── sqlite.go                # DB init (modernc.org/sqlite, WAL, busy_timeout)
│   │   └── sqlite_test.go           # Unit tests with :memory: / temp SQLite
│   ├── auth/
│   │   ├── store.go                 # Token store (~/.config/c2c/tokens.json, chmod 0600)
│   │   ├── oauth_gdrive.go          # Google OAuth2 headless paste-URL / loopback flow
│   │   ├── oauth_onedrive.go        # Microsoft Device Code + paste-URL flow
│   │   └── auth_test.go             # Token persistence, permissions, refresh tests
│   ├── provider/
│   │   ├── provider.go              # Source & Dest interfaces, Entry, UploadMeta, errors
│   │   ├── gdrive/
│   │   │   ├── client.go            # Drive v3 List, ReadRange, Export, EnsureFolder, Multipart, Resumable
│   │   │   └── client_test.go       # httptest.Server mock tests (308 resume, 429 backoff, dedup)
│   │   └── onedrive/
│   │       ├── client.go            # Graph v1.0 List, ReadRange + downloadUrl auto-refresh
│   │       └── client_test.go       # httptest.Server mock tests (pagination, 401/403 URL refresh)
│   ├── engine/
│   │   ├── pool.go                  # 2-Lane Worker Pool (Large + Small) & graceful shutdown
│   │   ├── streamer.go              # sync.Pool fixed-chunk loop, io.TeeReader MD5, retry/backoff
│   │   ├── orchestrator.go          # Folder pre-create/dedup, file queue, resume reconciliation
│   │   └── engine_test.go           # Table-driven + -race tests (interrupt/resume, MD5, quota pause)
│   └── ui/
│       ├── cli.go                   # Cobra root & subcommands (auth, sync, resume, status)
│       ├── tui.go                   # Bubbletea progress dashboard (active lanes, speed, ETA, errors)
│       └── ui_test.go               # Command flag & view rendering tests
├── docs/
│   ├── prds/cloud2cloud-prd.md
│   └── plans/cloud2cloud-plan.md
├── go.mod
├── go.sum
└── Makefile                         # test, race, vet, build-linux-amd64, build-linux-arm64
```

---

## 3. SQLite Schema Outline (`internal/store/schema.sql`)

```sql
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA busy_timeout = 5000;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS jobs (
    id              TEXT PRIMARY KEY,
    src_profile     TEXT NOT NULL,
    src_provider    TEXT NOT NULL, -- 'onedrive' | 'gdrive'
    src_root_id     TEXT NOT NULL,
    dst_profile     TEXT NOT NULL,
    dst_provider    TEXT NOT NULL, -- 'gdrive'
    dst_root_id     TEXT NOT NULL,
    status          TEXT NOT NULL, -- 'scanning' | 'running' | 'paused_quota' | 'completed' | 'failed'
    export_gdocs    INTEGER NOT NULL DEFAULT 0,
    overwrite       INTEGER NOT NULL DEFAULT 0,
    total_files     INTEGER NOT NULL DEFAULT 0,
    done_files      INTEGER NOT NULL DEFAULT 0,
    total_bytes     INTEGER NOT NULL DEFAULT 0,
    done_bytes      INTEGER NOT NULL DEFAULT 0,
    created_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS folders (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id          TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    source_id       TEXT NOT NULL,
    source_parent   TEXT NOT NULL,
    dest_id         TEXT NOT NULL,
    dest_parent     TEXT NOT NULL,
    name            TEXT NOT NULL,
    UNIQUE(job_id, source_id)
);

CREATE TABLE IF NOT EXISTS files (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id          TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    source_id       TEXT NOT NULL,
    dest_parent_id  TEXT NOT NULL,
    name            TEXT NOT NULL,
    mime_type       TEXT NOT NULL,
    size            INTEGER NOT NULL,
    checksum        TEXT NOT NULL DEFAULT '',
    status          TEXT NOT NULL, -- 'pending' | 'running' | 'done' | 'failed' | 'skipped'
    upload_uri      TEXT NOT NULL DEFAULT '',
    uploaded_bytes  INTEGER NOT NULL DEFAULT 0,
    retry_count     INTEGER NOT NULL DEFAULT 0,
    last_error      TEXT NOT NULL DEFAULT '',
    updated_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(job_id, source_id)
);

CREATE INDEX IF NOT EXISTS idx_files_job_status ON files(job_id, status, size);
```

---

## 4. Phased Task Breakdown (for `/saas-mode build`)

Mọi phase sử dụng `routerSkill: golang-expert` và tuân thủ phân chia `ownedPaths` rạch ròi (disjoint) để chạy song song an toàn qua `implementer` / `implementer-pro`.

| Phase | Task | Agent / Skill | Disjoint `ownedPaths` | Dependencies |
|---|---|---|---|---|
| **Phase 1** | Bootstrap `go.mod`, `internal/config/`, và `internal/store/` (SQLite WAL + CRUD queries + unit tests) | `implementer` (`golang-expert`) | `go.mod`, `go.sum`, `internal/config/**`, `internal/store/**` | None |
| **Phase 2** | Token store `0600` + Headless OAuth2 flows cho Google Drive & OneDrive + tests | `implementer` (`golang-expert`) | `internal/auth/**` | Phase 1 (`config`) |
| **Phase 3A** | Định nghĩa `provider.go` interfaces + Google Drive v3 client (`List`, `ReadRange`, `Export`, `EnsureFolder`, `Multipart`, `Resumable` + `308` offset query) | `implementer-pro` (`golang-expert`) | `internal/provider/provider.go`, `internal/provider/gdrive/**` | Phase 1, Phase 2 |
| **Phase 3B** | OneDrive Graph v1.0 client (`List`, `ReadRange` với auto-refresh `@microsoft.graph.downloadUrl` khi `401/403`) | `implementer` (`golang-expert`) | `internal/provider/onedrive/**` | Phase 3A (`provider.go` interface chốt trước hoặc đồng thời theo contract) |
| **Phase 4** | Transfer Engine (`pool.go`, `streamer.go`, `orchestrator.go`): 2-Lane Worker Pool, `sync.Pool` chunks, `io.TeeReader` MD5 verify, backoff + quota guard, resume reconciliation | `implementer-pro` (`golang-expert`) | `internal/engine/**` | Phase 1, 3A, 3B |
| **Phase 5** | CLI (`cobra`), TUI dashboard (`bubbletea`), `cmd/c2c/main.go`, và `Makefile` static cross-compile | `implementer` (`golang-expert`) | `cmd/c2c/**`, `internal/ui/**`, `Makefile` | Phase 2, Phase 4 |
| **Phase 6** | Full QA & Security Gate: race tests, vet, static build check, security audit token/path handling | `qa` + `security-auditor` | `**` (read-only audit / test verification) | Phase 5 |

> **Lưu ý song song hóa:** Ở Phase 3, sau khi `provider.go` interface được chốt xong, `internal/provider/gdrive/**` và `internal/provider/onedrive/**` có `ownedPaths` tách biệt hoàn toàn nên chạy **parallel** được ngay.

---

## 5. Verification & Quality Gates

Chạy đầy đủ sau mỗi phase và trước khi hoàn tất build:

1. **Unit & Race Detector Tests:**
   ```bash
   go test -race -cover ./...
   ```
2. **Static Analysis:**
   ```bash
   go vet ./...
   ```
3. **Static Linux Cross-Compile (VPS Target):**
   ```bash
   GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o dist/c2c-linux-amd64 ./cmd/c2c
   GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o dist/c2c-linux-arm64 ./cmd/c2c
   ```
4. **Memory & Zero-Disk Invariants (Engine Tests):**
   - Test stream file lớn (mocked >= 64MB) qua `sync.Pool` 8MB chunks, xác minh `uploaded_bytes` tăng đúng bội số `256KB`, `MD5` khớp, resume sau ngắt kết nối giữa chunk hoạt động chính xác, và không tạo file tạm dữ liệu.

---

## 6. Key Risks & Mitigations

| Rủi ro | Tác động | Giải pháp giảm thiểu |
|---|---|---|
| **OneDrive `@microsoft.graph.downloadUrl` hết hạn (~1 giờ)** khi stream file 50GB+ | `ReadRange` trả về `401`/`403` giữa file | Bọc `ReadRange` trong `onedrive/client.go`: khi gặp `401`/`403`, gọi lại `GET /me/drive/items/{id}` lấy URL mới và retry đúng `offset` hiện tại. |
| **Google Drive cho phép tạo nhiều folder trùng tên** trong cùng thư mục cha | Trùng folder khi worker chạy song song | Dùng per-`(dest_parent_id, name)` mutex (`sync.Mutex` map) + kiểm tra cache bảng `folders` trong SQLite + query `files.list` (`trashed = false`) trước khi gọi `files.create`. |
| **Google Drive quota `750GB/ngày`** | API trả `403 userRateLimitExceeded` / `dailyLimitExceeded` | Phân biệt transient rate-limit (Exponential Backoff + Jitter) với hard daily quota; khi dính hard quota, chuyển job sang `paused_quota` và lưu checkpoint sạch. |
| **OOM Killer trên VPS 1GB RAM** | Tiến trình bị Linux kill mất tiến độ đang stream | Giới hạn cứng `LargeLaneWorkers=2` (`16MB` chunk = `32MB`), `SmallLaneWorkers=4` (`<16MB` = `~64MB`), cấp phát buffer qua `sync.Pool`, và cấu hình `GOMEMLIMIT=900MiB` (1GB VPS) / `1500MiB` (2GB VPS). |
| **Google Docs / Sheets / Slides không có `size` cố định** | Lỗi `Range` request hoặc `Content-Range` | Mặc định `--skip-gdocs` (ghi rõ vào log/DB); chỉ export sang Office format khi người dùng bật `--export-gdocs`. |
