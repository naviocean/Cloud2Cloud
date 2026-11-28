# Cloud2Cloud (`c2c`)

**Ngôn ngữ:** [English](README.md) | Tiếng Việt

Công cụ CLI/TUI viết bằng Go giúp **di chuyển dữ liệu dung lượng lớn hai chiều** (**OneDrive ↔ Google Drive**, **Google Drive → Google Drive**, **OneDrive → OneDrive**, hỗ trợ cả **Google My Drive** và **Google Shared Drive**) và **upload 1 chiều từ thư mục có sẵn trên VPS** (`local:/path` → Cloud) trên VPS tài nguyên thấp (**20GB disk trống, 1–2GB RAM**).

---

## 1. Tại sao chạy được 500GB+ trên VPS chỉ có 20GB disk?

`c2c` sử dụng kiến trúc **100% Zero-Disk Streaming Pipe**:

```text
OneDrive / Google Drive / Thư mục VPS (Nguồn)
   │  HTTP Range: bytes=offset-(offset+chunkSize-1) (chỉ kéo 10MiB/chunk)
   ▼
[RAM Buffer 10MiB trong sync.Pool]  ◄── 0 bytes dữ liệu file xuống ổ cứng VPS
   │  Resumable Upload Session (Google 308 / OneDrive 202 Accepted)
   ▼
Google Drive (My Drive / Shared Drive) hoặc OneDrive (Đích)
```

- **Không tải file về VPS:** Toàn bộ dữ liệu chảy thẳng qua các buffer RAM kích thước cố định (`sync.Pool`, mặc định `10MiB` — là bội số chung của cả `256KiB` Google Drive lẫn `320KiB` OneDrive).
- **Ổ cứng 20GB chỉ chứa metadata nhẹ:** Binary `c2c` (`~12MB`), file token `~/.config/c2c/tokens.json` (`0600`), và file checkpoint SQLite WAL `~/.config/c2c/c2c.db` (`0600`). Ngay cả với ~200.000 file nhỏ, SQLite DB chỉ chiếm khoảng vài chục MB.
- **2-Lane Worker Pool:**
  - **Large Lane** (`>= 16MiB`, mặc định `2` workers): dùng Resumable Upload Session (`Content-Range`), lưu `upload_uri` và `uploaded_bytes` sau mỗi chunk.
  - **Small Lane** (`< 16MiB`, mặc định `4` workers): dùng Multipart Upload (Google Drive) hoặc Simple PUT / Upload Session (OneDrive) để file nhỏ không bị nghẽn sau file video hàng chục GB.
  - Tổng RAM cho buffer transfer luôn nằm dưới **~160MB**.

---

## 2. Tính năng chính

- **Hỗ trợ 2 chiều cloud + 1 chiều local VPS:**
  - **OneDrive → Google Drive** (My Drive hoặc Shared Drive)
  - **Google Drive** (My Drive hoặc Shared Drive) **→ OneDrive**
  - **Google Drive → Google Drive** (khác tài khoản, hỗ trợ Shared Drive ở cả 2 đầu)
  - **OneDrive → OneDrive** (khác tài khoản)
  - **Thư mục VPS (`local:/path`) → Google Drive / OneDrive** (1 chiều; bỏ qua symlink, tự skip file đang bị ghi dở giữa chừng mà không làm dừng job)
- **TUI toàn màn hình 2 cột:**
  - Theo dõi tiến độ quét & check collision theo thời gian thực (spinner, folder/file đang quét, bộ đếm folder/file/dung lượng).
  - Hiển thị trạng thái từng worker (`L1`..`Ln`, `S1`..`Sm`) với `%` từng file, tốc độ tức thời (rolling 10 giây) + ETA, và bảng Recent Activity bên phải.
  - Hỗ trợ `--no-tui` in log từng dòng cho `nohup` / redirect file.
- **Resume chính xác từng chunk (`c2c resume <job-id>`):** Khi bấm `Ctrl+C`, đứt mạng, hoặc chạm ngưỡng **750GB/ngày** của Google Drive (`paused_quota`), lần chạy sau sẽ hỏi lại offset thực tế trên server (`Content-Range: bytes */total` với Google Drive hoặc `GET uploadUrl` với OneDrive) và chạy tiếp ngay đúng chunk đang dở.
- **Headless OAuth2 cho VPS không có trình duyệt:**
  - **Google Drive:** OAuth2 PKCE — in link xác thực trên terminal, mở ở máy cá nhân rồi dán redirect URL/code vào VPS.
  - **OneDrive:** OAuth2 Device Code — hiển thị link + mã xác nhận để nhập trên trình duyệt máy cá nhân.
  - Có thể auth trên máy cá nhân rồi `scp ~/.config/c2c/tokens.json` lên VPS.
- **Chống lỗi thực tế:**
  - Tự động refresh `@microsoft.graph.downloadUrl` của OneDrive khi URL hết hạn giữa chừng (`401`/`403`) lúc tải file nhiều giờ.
  - Mutex chống tạo trùng thư mục khi nhiều worker chạy song song ở cả Google Drive và OneDrive.
  - Tính `MD5` on-the-fly qua `io.TeeReader` để đối chiếu toàn vẹn (`size` + `md5Checksum` khi đích là Google Drive).
  - Exponential Backoff + Jitter khi gặp `429` / `503` / `rateLimitExceeded`, và tự tạm dừng `paused_quota` khi hết hạn mức ngày.
  - Tùy chọn bỏ qua (`--skip-gdocs`, mặc định) hoặc export Google Docs/Sheets/Slides sang `.docx`/`.xlsx`/`.pptx` (`--export-gdocs`).

---

## 3. Cài đặt & Build cho VPS Linux

### Build static binary (`CGO_ENABLED=0`)

```bash
# Build cả Linux amd64 và arm64
make build-linux-amd64 build-linux-arm64

# File xuất ra tại:
# - dist/c2c-linux-amd64 (~12MB)
# - dist/c2c-linux-arm64 (~11MB)
```

Copy lên VPS và cấp quyền thực thi:

```bash
scp dist/c2c-linux-amd64 user@your-vps:/usr/local/bin/c2c
ssh user@your-vps "chmod +x /usr/local/bin/c2c"
```

### Kiểm tra test & lint (dành cho phát triển)

```bash
make race   # go test -race -cover ./...
make vet    # go vet ./...
```

---

## 4. Chuẩn bị OAuth2 Client ID

### Google Drive
1. Vào Google Cloud Console → tạo Project → bật **Google Drive API**.
2. Tạo OAuth 2.0 Client ID (loại **Desktop app** hoặc **Web application** với Redirect URI `http://localhost:8085/callback`).
3. Lấy `Client ID` và `Client Secret`.

### OneDrive (Microsoft Entra ID)
1. Vào Azure Portal / Microsoft Entra Admin Center → **App registrations** → tạo App mới.
2. Chọn **Any Entra ID Tenant + Personal Microsoft accounts** (`common`).
3. Vào **Authentication → Advanced settings** → bật **Allow public client flows = Yes** (để dùng Device Code flow).
4. Vào **API permissions → Microsoft Graph → Delegated permissions**: cấp `Files.ReadWrite.All`, `offline_access`, `User.Read` (cần `ReadWrite` để hỗ trợ cả chiều ghi vào OneDrive).
5. Lấy **Application (client) ID**.

---

## 5. Hướng dẫn sử dụng

### Bước 1: Thiết lập giới hạn RAM trên VPS nhỏ

```bash
# VPS 1GB RAM:
export GOMEMLIMIT=900MiB

# VPS 2GB RAM:
export GOMEMLIMIT=1500MiB
```

### Bước 2: Đăng nhập các tài khoản

```bash
# Thêm tài khoản OneDrive (dùng Device Code flow)
c2c auth add od-main --provider onedrive --client-id "<AZURE_CLIENT_ID>"

# Thêm tài khoản Google Drive (dùng PKCE paste-URL)
c2c auth add gd-main --provider gdrive \
  --client-id "<GOOGLE_CLIENT_ID>" \
  --client-secret "<GOOGLE_CLIENT_SECRET>"

# Kiểm tra danh sách tài khoản đã lưu (tokens.json quyền 0600)
c2c auth list
```

*(Hoặc gán qua biến môi trường `C2C_GDRIVE_CLIENT_ID`, `C2C_GDRIVE_CLIENT_SECRET`, `C2C_ONEDRIVE_CLIENT_ID`.)*

### Bước 3: Tra ID của Google Shared Drive (nếu dùng Shared Drive)

```bash
c2c drives gd-main
```

### Bước 4: Chạy di chuyển dữ liệu (khuyên dùng trong `tmux`)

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

# 5. Google Shared Drive -> Google Shared Drive khác
c2c sync gd-src:/Archive gd-dst:/ArchiveCopy \
  --src-drive-id "<SRC_SHARED_DRIVE_ID>" \
  --dst-drive-id "<DST_SHARED_DRIVE_ID>"

# 6. OneDrive -> OneDrive (khác tài khoản)
c2c sync od-src:/Backups od-dst:/BackupsCopy

# 7. Thư mục có sẵn trên VPS -> Google Drive / OneDrive (1 chiều local -> cloud)
# (Không cần auth add cho local; bỏ qua symlink; tự skip nếu file đang bị ghi dở)
c2c sync local:/var/backups gd-main:/VPSBackups
```

### Bước 5: Kiểm tra tiến độ & Resume

```bash
# Xem tất cả jobs
c2c status

# Xem chi tiết số file pending/done/skipped/failed của 1 job
c2c status job-a1b2c3d4e5f6

# Tiếp tục job bị ngắt (Ctrl+C, rớt mạng, hoặc paused_quota sau 24h)
c2c resume job-a1b2c3d4e5f6
```

---

## 6. Tham chiếu Flags

| Flag | Mặc định | Mô tả |
|---|---|---|
| `--tokens` | `~/.config/c2c/tokens.json` | Đường dẫn file lưu OAuth2 profiles (`0600`) |
| `--db` | `~/.config/c2c/c2c.db` | Đường dẫn SQLite checkpoint database (`0600`, WAL) |
| `--profile` | `auto` | Cấu hình tối ưu phần cứng (`auto`, `low`, `medium`, `high`) — tự detect RAM cgroup/VPS và đặt `GOMEMLIMIT` |
| `--chunk-size` | `10485760` (10MiB) | Kích thước chunk resumable (Google Drive yêu cầu bội số `256KiB`; OneDrive yêu cầu bội số `320KiB`; mặc định `10MiB` khớp cả hai) |
| `--large-workers` | `2` | Số worker song song cho file lớn (`>= 16MiB`) |
| `--small-workers` | `4` | Số worker song song cho file nhỏ (`< 16MiB`) |
| `--src-drive-id` | `""` (My Drive) | ID của Google Shared Drive ở nguồn |
| `--dst-drive-id` | `""` (My Drive) | ID của Google Shared Drive ở đích |
| `--export-gdocs` | `false` | Export Google Docs/Sheets/Slides sang `.docx`/`.xlsx`/`.pptx` |
| `--overwrite` | `false` | Ghi đè file đích ngay cả khi trùng tên và `size` |
| `--no-tui` | `false` | Tắt giao diện Bubbletea, in log từng dòng (hợp cho `nohup`/redirect file) |

---

## 7. Mẹo tối ưu cho VPS 20GB disk / 1–2GB RAM

- **500GB dữ liệu & giới hạn Google Drive:** Google Drive giới hạn upload **750GB/ngày/tài khoản**. Với 500GB, `c2c` có thể hoàn thành trong một lượt; nếu vượt 750GB/ngày trong cùng ngày, job sẽ chuyển sang `paused_quota` để bạn chạy `c2c resume <job-id>` vào ngày hôm sau.
- **VPS 1GB RAM:** Giữ nguyên mặc định `--large-workers=2 --small-workers=4 --chunk-size=10485760` và đặt `GOMEMLIMIT=900MiB`.
- **VPS 2GB RAM + nhiều file nhỏ:** Có thể tăng `--small-workers=6` và đặt `GOMEMLIMIT=1500MiB`.
