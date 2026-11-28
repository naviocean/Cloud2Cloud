# Cloud2Cloud (`c2c`)

**Language:** English | [Tiếng Việt](README.vi.md)

A Go CLI/TUI tool for **high-volume bidirectional cloud-to-cloud migration** (**OneDrive ↔ Google Drive**, **Google Drive → Google Drive**, **OneDrive → OneDrive**, supporting both **Google My Drive** and **Google Shared Drives**) and **1-way local VPS folder upload** (`local:/path` → Cloud) on low-resource VPSes (**20GB free disk, 1–2GB RAM**).

---

## 1. How It Migrates 500GB+ on a 20GB-Disk VPS

`c2c` uses a **100% Zero-Disk Streaming Pipe** architecture:

```text
OneDrive / Google Drive / Local VPS Folder (Source)
   │  HTTP Range: bytes=offset-(offset+chunkSize-1) (10MiB/chunk)
   ▼
[10MiB RAM Buffer via sync.Pool]  ◄── 0 bytes of file data written to VPS disk
   │  Resumable Upload Session (Google 308 / OneDrive 202 Accepted)
   ▼
Google Drive (My Drive / Shared Drive) or OneDrive (Destination)
```

- **No local staging on VPS:** All file payloads stream through fixed-size RAM buffers (`sync.Pool`, default `10MiB` — a common multiple of Google Drive's `256KiB` and OneDrive's `320KiB` chunk alignment).
- **Lightweight metadata on disk:** Only the `c2c` static binary (`~12MB`), `~/.config/c2c/tokens.json` (`0600`), and the SQLite WAL checkpoint DB `~/.config/c2c/c2c.db` (`0600`). Even with ~200,000 small files, the SQLite DB stays in the tens of MBs.
- **2-Lane Worker Pool:**
  - **Large Lane** (`>= 16MiB`, default `2` workers): Resumable Upload Session (`Content-Range`), persisting `upload_uri` and `uploaded_bytes` after every chunk.
  - **Small Lane** (`< 16MiB`, default `4` workers): Multipart Upload (Google Drive) or Simple PUT / Upload Session (OneDrive) so small files never queue behind multi-GB videos.
  - Total transfer buffer RAM stays under **~160MB**.

---

## 2. Key Features

- **Full bidirectional cloud transfer + 1-way local upload:**
  - **OneDrive → Google Drive** (My Drive or Shared Drive)
  - **Google Drive** (My Drive or Shared Drive) **→ OneDrive**
  - **Google Drive → Google Drive** (cross-account, Shared Drives supported on both ends)
  - **OneDrive → OneDrive** (cross-account)
  - **Local VPS Folder (`local:/path`) → Google Drive / OneDrive** (1-way; skips symlinks, skips files modified mid-transfer without failing the job)
- **Full-Screen 2-Column TUI:**
  - Live discovery & collision-check progress (spinner, current folder/item, folder/file/byte counters).
  - Per-worker slot status (`L1`..`Ln`, `S1`..`Sm`) with per-file progress, 10-second rolling speed & ETA, and a rolling Recent Activity log.
  - Plain line-by-line logger mode via `--no-tui` for `nohup` / log redirection.
- **Chunk-Exact Resume (`c2c resume <job-id>`):** On `Ctrl+C`, network drops, or hitting Google Drive's **750GB/day** upload cap (`paused_quota`), resuming queries the server's actual offset (`Content-Range: bytes */total` on Google Drive or `GET uploadUrl` on OneDrive) and continues from the exact interrupted chunk.
- **Headless OAuth2 for Browserless VPSes:**
  - **Google Drive:** OAuth2 PKCE — prints auth URL on terminal; open on your local browser and paste the redirect URL/code back into the VPS.
  - **OneDrive:** OAuth2 Device Code — displays a verification URL and one-time code to approve from any browser.
  - Or authenticate locally and `scp ~/.config/c2c/tokens.json` to your VPS.
- **Production Resilience:**
  - Automatically refreshes OneDrive `@microsoft.graph.downloadUrl` on mid-transfer `401`/`403` expiration during multi-hour downloads.
  - Per-folder mutexes prevent duplicate folder creation under concurrent workers on both Google Drive and OneDrive.
  - On-the-fly `MD5` verification via `io.TeeReader` (`size` + `md5Checksum` when destination is Google Drive).
  - Exponential Backoff + Jitter on `429` / `503` / `rateLimitExceeded`, plus automatic `paused_quota` checkpointing on daily limits.
  - Skip Google Workspace docs by default (`--skip-gdocs`) or export them to `.docx`/`.xlsx`/`.pptx` (`--export-gdocs`).

---

## 3. Build & Install for Linux VPS

### Build static binaries (`CGO_ENABLED=0`)

```bash
# Build both Linux amd64 and arm64
make build-linux-amd64 build-linux-arm64

# Output binaries:
# - dist/c2c-linux-amd64 (~12MB)
# - dist/c2c-linux-arm64 (~11MB)
```

Copy to your VPS and make executable:

```bash
scp dist/c2c-linux-amd64 user@your-vps:/usr/local/bin/c2c
ssh user@your-vps "chmod +x /usr/local/bin/c2c"
```

### Run tests & vet (development)

```bash
make race   # go test -race -cover ./...
make vet    # go vet ./...
```

---

## 4. OAuth2 Client Setup

### Google Drive
1. Open Google Cloud Console → create a Project → enable **Google Drive API**.
2. Create an OAuth 2.0 Client ID (**Desktop app** or **Web application** with Redirect URI `http://localhost:8085/callback`).
3. Copy the `Client ID` and `Client Secret`.

### OneDrive (Microsoft Entra ID)
1. Open Azure Portal / Microsoft Entra Admin Center → **App registrations** → **New registration**.
2. Select **Any Entra ID Tenant + Personal Microsoft accounts** (`common`).
3. Under **Authentication → Advanced settings**, set **Allow public client flows = Yes** (required for Device Code flow).
4. Under **API permissions → Microsoft Graph → Delegated permissions**, add `Files.ReadWrite.All`, `offline_access`, and `User.Read`.
5. Copy the **Application (client) ID**.

---

## 5. Usage

### Step 1: Set RAM soft limit on small VPSes

```bash
# 1GB RAM VPS:
export GOMEMLIMIT=900MiB

# 2GB RAM VPS:
export GOMEMLIMIT=1500MiB
```

### Step 2: Authenticate cloud profiles

```bash
# Add OneDrive profile (Device Code flow)
c2c auth add od-main --provider onedrive --client-id "<AZURE_CLIENT_ID>"

# Add Google Drive profile (PKCE paste-URL flow)
c2c auth add gd-main --provider gdrive \
  --client-id "<GOOGLE_CLIENT_ID>" \
  --client-secret "<GOOGLE_CLIENT_SECRET>"

# List saved profiles (tokens.json has 0600 permissions)
c2c auth list
```

*(You can also set `C2C_GDRIVE_CLIENT_ID`, `C2C_GDRIVE_CLIENT_SECRET`, and `C2C_ONEDRIVE_CLIENT_ID` via environment variables.)*

### Step 3: Look up Google Shared Drive IDs (optional)

```bash
c2c drives gd-main
```

### Step 4: Run migrations (recommended inside `tmux`)

```bash
tmux new -s migrate
export GOMEMLIMIT=900MiB

# 1. OneDrive -> Google My Drive
c2c sync od-main:/Backups gd-main:/MigratedBackups

# 2. OneDrive -> Google Shared Drive
c2c sync od-main:/Backups gd-main:/MigratedBackups --dst-drive-id "<SHARED_DRIVE_ID>"

# 3. Google My Drive -> OneDrive
c2c sync gd-main:/Projects od-main:/FromGDrive --export-gdocs

# 4. Google Shared Drive -> OneDrive
c2c sync gd-main:/Archive od-main:/FromSharedDrive --src-drive-id "<SHARED_DRIVE_ID>"

# 5. Google Shared Drive -> another Google Shared Drive
c2c sync gd-src:/Archive gd-dst:/ArchiveCopy \
  --src-drive-id "<SRC_SHARED_DRIVE_ID>" \
  --dst-drive-id "<DST_SHARED_DRIVE_ID>"

# 6. OneDrive -> OneDrive (cross-account)
c2c sync od-src:/Backups od-dst:/BackupsCopy

# 7. Existing VPS local folder -> Google Drive / OneDrive (1-way)
# (No auth add needed for local; skips symlinks; skips files modified mid-transfer)
c2c sync local:/var/backups gd-main:/VPSBackups
```

### Step 5: Check status & resume

```bash
# List all jobs
c2c status

# Inspect pending/done/skipped/failed counts for a job
c2c status job-a1b2c3d4e5f6

# Resume an interrupted or quota-paused job
c2c resume job-a1b2c3d4e5f6
```

---

## 6. Flags Reference

| Flag | Default | Description |
|---|---|---|
| `--tokens` | `~/.config/c2c/tokens.json` | Path to OAuth2 profiles store (`0600`) |
| `--db` | `~/.config/c2c/c2c.db` | Path to SQLite checkpoint database (`0600`, WAL) |
| `--profile` | `auto` | Hardware tuning profile (`auto`, `low`, `medium`, `high`) — auto-detects cgroup/host RAM and sets `GOMEMLIMIT` |
| `--chunk-size` | `10485760` (10MiB) | Resumable chunk size (Google Drive requires `256KiB` multiples; OneDrive requires `320KiB` multiples; `10MiB` satisfies both) |
| `--large-workers` | `2` | Parallel workers for large files (`>= 16MiB`) |
| `--small-workers` | `4` | Parallel workers for small files (`< 16MiB`) |
| `--src-drive-id` | `""` (My Drive) | Source Google Shared Drive ID |
| `--dst-drive-id` | `""` (My Drive) | Destination Google Shared Drive ID |
| `--export-gdocs` | `false` | Export Google Docs/Sheets/Slides to `.docx`/`.xlsx`/`.pptx` |
| `--overwrite` | `false` | Overwrite destination files even when name and `size` match |
| `--no-tui` | `false` | Disable Bubbletea TUI and print plain line-by-line logs |

---

## 7. Tuning Tips for 20GB Disk / 1–2GB RAM VPSes

- **500GB+ migrations & Google Drive daily cap:** Google Drive enforces a **750GB/day/account** upload limit. If a job hits the daily cap, `c2c` marks it `paused_quota` so you can run `c2c resume <job-id>` the next day without re-uploading completed chunks.
- **1GB RAM VPS:** Keep the defaults `--large-workers=2 --small-workers=4 --chunk-size=10485760` and set `GOMEMLIMIT=900MiB`.
- **2GB RAM VPS with many small files:** You can bump `--small-workers=6` and set `GOMEMLIMIT=1500MiB`.
