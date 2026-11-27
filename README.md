# Cloud2Cloud (`c2c`)

Công cụ CLI/TUI viết bằng Go giúp **di chuyển dữ liệu dung lượng lớn** (hàng trăm GB đến nhiều TB) từ **OneDrive → Google Drive** và **Google Drive → Google Drive** (hỗ trợ cả **My Drive** và **Google Shared Drive**) trên VPS tài nguyên thấp (**20GB disk trống, 1–2GB RAM**).

---

## 1. Tại sao chạy được 500GB+ trên VPS chỉ có 20GB disk?

`c2c` sử dụng kiến trúc **100% Zero-Disk Streaming Pipe**:

```text
OneDrive / Google Drive (Nguồn)
   │  HTTP Range: bytes=offset-(offset+chunkSize-1) (chỉ kéo 8MiB/chunk)
   ▼
[RAM Buffer 8MiB trong sync.Pool]  ◄── 0 bytes dữ liệu file xuống ổ cứng VPS
   │  Google Drive Resumable Upload (308 Resume Incomplete) / Multipart
   ▼
Google Drive / Shared Drive (Đích)
```

- **Không tải file về VPS:** Toàn bộ dữ liệu chảy thẳng qua các buffer RAM kích thước cố định (`sync.Pool`, mặc định `8MiB`, bội số của `256KiB` theo chuẩn Google Drive).
- **Ổ cứng 20GB chỉ chứa metadata nhẹ:** Binary `c2c` (`~12MB`), file token `~/.config/c2c/tokens.json` (`0600`), và file checkpoint SQLite WAL `~/.config/c2c/c2c.db` (`0600`). Ngay cả với ~200.000 file nhỏ, SQLite DB chỉ chiếm khoảng vài chục MB.
- **2-Lane Worker Pool:**
  - **Large Lane** (`>= 16MiB`, mặc định `2` workers): dùng Google Drive Resumable Upload, lưu `upload_uri` và `uploaded_bytes` sau mỗi chunk.
  - **Small Lane** (`< 16MiB`, mặc định `4` workers): dùng Multipart Upload qua `io.Pipe()` để file nhỏ không bị nghẽn sau file video hàng chục GB.
  - Tổng RAM cho buffer transfer luôn nằm dưới **~150MB**.

---

## 2. Tính năng chính

- **Cặp nguồn → đích:**
  - OneDrive → Google Drive (My Drive hoặc Shared Drive)
  - Google Drive (My Drive hoặc Shared Drive) → Google Drive (My Drive hoặc Shared Drive)
- **Resume chính xác từng chunk (`c2c resume <job-id>`):** Khi bấm `Ctrl+C`, đứt mạng, hoặc chạm ngưỡng **750GB/ngày** của Google Drive (`paused_quota`), lần chạy sau sẽ hỏi lại offset thực tế trên Google (`Content-Range: bytes */total`) và chạy tiếp ngay đúng chunk đang dở.
- **Headless OAuth2 cho VPS không có trình duyệt:**
  - **Google Drive:** OAuth2 PKCE — in link xác thực trên terminal, mở ở máy cá nhân rồi dán redirect URL/code vào VPS.
  - **OneDrive:** OAuth2 Device Code — hiển thị link + mã xác nhận để nhập trên trình duyệt máy cá nhân.
  - Có thể auth trên máy cá nhân rồi `scp ~/.config/c2c/tokens.json` lên VPS.
- **Chống lỗi thực tế:**
  - Tự động refresh `@microsoft.graph.downloadUrl` của OneDrive khi URL hết hạn giữa chừng (`401`/`403`) lúc tải file nhiều giờ.
  - Mutex chống tạo trùng thư mục Google Drive khi nhiều worker chạy song song.
  - Tính `MD5` on-the-fly qua `io.TeeReader` để đối chiếu với `md5Checksum` Google Drive trả về.
  - Exponential Backoff + Jitter khi gặp `429` / `403 rateLimitExceeded`, và tự tạm dừng `paused_quota` khi hết hạn mức ngày.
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
1. Vào Azure Portal → **App registrations** → tạo App mới.
2. Chọn loại tài khoản hỗ trợ cá nhân/tổ chức (`common`).
3. Bật **Allow public client flows = Yes** (để dùng Device Code flow).
4. Cấp quyền Microsoft Graph Delegated: `Files.Read.All`, `offline_access`, `User.Read`.
5. Lấy `Application (client) ID`.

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

# Thêm tài khoản Google Drive nguồn hoặc đích (dùng PKCE paste-URL)
c2c auth add gd-dest --provider gdrive \
  --client-id "<GOOGLE_CLIENT_ID>" \
  --client-secret "<GOOGLE_CLIENT_SECRET>"

# Kiểm tra danh sách tài khoản đã lưu (tokens.json quyền 0600)
c2c auth list
```

*(Hoặc gán qua biến môi trường `C2C_GDRIVE_CLIENT_ID`, `C2C_GDRIVE_CLIENT_SECRET`, `C2C_ONEDRIVE_CLIENT_ID`.)*

### Bước 3: Tra ID của Google Shared Drive (nếu dùng Shared Drive)

```bash
c2c drives gd-dest
```

Kết quả sẽ liệt kê bảng `DRIVE ID` và `NAME` của các Shared Drive mà tài khoản truy cập được.

### Bước 4: Chạy di chuyển dữ liệu (khuyên dùng trong `tmux`)

```bash
tmux new -s migrate
export GOMEMLIMIT=900MiB

# 1. OneDrive -> Google My Drive
c2c sync od-main:/Backups gd-dest:/MigratedBackups

# 2. OneDrive -> Google Shared Drive
c2c sync od-main:/Backups gd-dest:/MigratedBackups --dst-drive-id "<SHARED_DRIVE_ID>"

# 3. Google My Drive -> Google Shared Drive (khác tài khoản)
c2c sync gd-src:/Projects gd-dest:/ProjectsArchive --dst-drive-id "<SHARED_DRIVE_ID>"

# 4. Google Shared Drive -> Google Shared Drive khác
c2c sync gd-src:/Archive gd-dest:/ArchiveCopy \
  --src-drive-id "<SRC_SHARED_DRIVE_ID>" \
  --dst-drive-id "<DST_SHARED_DRIVE_ID>"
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
| `--chunk-size` | `8388608` (8MiB) | Kích thước mỗi chunk resumable (bắt buộc bội số của `256KiB`) |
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
- **VPS 1GB RAM:** Giữ nguyên mặc định `--large-workers=2 --small-workers=4 --chunk-size=8388608` và đặt `GOMEMLIMIT=900MiB`.
- **VPS 2GB RAM + nhiều file nhỏ:** Có thể tăng `--small-workers=6` và đặt `GOMEMLIMIT=1500MiB`.
