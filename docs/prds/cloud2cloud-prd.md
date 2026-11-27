# PRD: Cloud2Cloud (`c2c`)

## 1. Metadata

| Thuộc tính | Giá trị |
|---|---|
| **Feature / Product** | Cloud2Cloud (`c2c`) — Zero-Disk Cloud Migration CLI/TUI |
| **Size** | L (New standalone Go system) |
| **Tech Stack** | Go 1.27+, SQLite (`modernc.org/sqlite`, pure Go, WAL mode), `cobra`, `bubbletea`, `golang.org/x/oauth2` |
| **Target Environment** | Linux VPS (`1–2 vCPU`, `1–2GB RAM`, `20GB` free disk), macOS dev |
| **Status** | Draft for Approval |

---

## 2. Problem Statement

Người dùng cần di chuyển dữ liệu dung lượng rất lớn (lên tới hàng trăm GB – nhiều TB, bao gồm hỗn hợp video/backup vài chục GB và hàng trăm nghìn file nhỏ lồng sâu) giữa các tài khoản cloud:
- **OneDrive → Google Drive**
- **Google Drive → Google Drive** (khác tài khoản, không dùng server-side copy)

**Nút thắt hiện tại:**
- VPS dùng làm trung gian chỉ có **20GB disk trống** và **1–2GB RAM**. Không thể tải file về ổ cứng rồi mới upload lên đích.
- Các giải pháp chung chung khó tùy biến sâu phần checkpoint chunk, giới hạn RAM chặt, hoặc xử lý đặc thù giữa OneDrive và Google Drive theo đúng nhu cầu nội bộ.
- Quá trình chuyển file lớn kéo dài nhiều giờ dễ gặp đứt mạng, hết hạn OAuth token / download URL, hoặc chạm giới hạn `750GB/ngày` của Google Drive — cần resume chính xác mà không phải chuyển lại từ đầu.

---

## 3. Goals & Non-Goals

### In Scope (v1)
1. **Hỗ trợ cặp nguồn → đích:**
   - OneDrive → Google Drive
   - Google Drive → Google Drive
2. **100% Zero-Disk Streaming Pipe:** Đọc chunk trực tiếp từ nguồn qua HTTP `Range` vào buffer RAM cố định (`sync.Pool`, bội số `256KB`) và đẩy thẳng lên Google Drive API. Tuyệt đối **0 bytes** dữ liệu file người dùng được ghi xuống disk.
3. **2-Lane Concurrency Pool:** Tách luồng file lớn (`>= 16MB`, Resumable Upload) và file nhỏ (`< 16MB`, Multipart Upload) để file nhỏ không bị nghẽn sau file chục GB và tổng buffer RAM luôn dưới `150MB`.
4. **SQLite WAL Checkpoint & Resume:** Lưu toàn bộ cây folder, trạng thái từng file, `upload_uri` và `uploaded_bytes` vào SQLite (`WAL` mode) để resume ngay đúng chunk đang dở sau khi `Ctrl+C` hoặc reboot VPS.
5. **Headless OAuth2 & Multi-Account Profiles:** Đăng nhập nhiều tài khoản đặt tên (`profile`) trên VPS không có trình duyệt (Google OAuth2 paste-URL/callback, OneDrive Device Code flow, và hỗ trợ mang file token đã auth từ máy local lên VPS).
6. **On-the-fly Integrity Verification:** Kiểm tra `size` + tính `MD5` trực tiếp trên luồng stream bằng `io.TeeReader` để đối chiếu với `md5Checksum` Google Drive trả về sau khi upload xong.
7. **CLI + TUI Dashboard:** Giao diện dòng lệnh (`c2c auth`, `c2c sync`, `c2c resume`, `c2c status`) kèm màn hình TUI gọn nhẹ hiển thị tiến độ realtime qua SSH/`tmux`.

### Out of Scope (Explicit)
- Web UI hoặc kiến trúc multi-tenant SaaS (quản lý user, billing, queue phân tán).
- Đồng bộ 2 chiều (bi-directional sync), theo dõi thay đổi realtime (file watcher), hay xóa dữ liệu ở nguồn.
- Google Drive server-side `files.copy` (luôn dùng Streaming Pipe cho mọi cặp nguồn–đích để kiến trúc đồng nhất).
- Hỗ trợ S3, Dropbox, Box hoặc các cloud provider khác trong v1.
- Cache hoặc lưu tạm file người dùng xuống `/tmp` hay disk VPS.

---

## 4. User Stories & Acceptance Criteria

### US-1: Headless OAuth2 Login cho nhiều tài khoản
> **As** người vận hành trên VPS không có trình duyệt,  
> **I want** thêm và quản lý nhiều tài khoản Google Drive / OneDrive bằng tên profile,  
> **So that** tôi có thể chọn nguồn/đích linh hoạt ngay trên terminal SSH.

**Acceptance Criteria:**
- Lệnh `c2c auth add <name> --provider gdrive|onedrive` hoạt động được trên terminal không có GUI:
  - Google Drive: in URL xác thực, nhận authorization code / redirect URL dán vào stdin (hoặc local callback server).
  - OneDrive: hỗ trợ OAuth2 Device Code flow (hiển thị URL + user code để nhập trên trình duyệt máy khác) và paste-URL fallback.
- Token được lưu tại `~/.config/c2c/tokens.json` với quyền file `0600`, tự động refresh khi hết hạn thông qua `oauth2.ReuseTokenSource`.
- Lệnh `c2c auth list` và `c2c auth remove <name>` hiển thị danh sách và xóa profile chính xác.
- File token tạo từ máy local có thể copy sang VPS (đúng đường dẫn hoặc `--config`) và chạy ngay không cần auth lại.

### US-2: Zero-Disk Streaming Migration
> **As** người dùng chuyển dữ liệu trên VPS 20GB disk / 1–2GB RAM,  
> **I want** chạy `c2c sync <src>:<path> <dst>:<path>`,  
> **So that** toàn bộ cây thư mục và file được stream trực tiếp sang đích mà không làm đầy ổ cứng hay tràn RAM.

**Acceptance Criteria:**
- Dung lượng disk tăng thêm trong suốt quá trình sync **chỉ** đến từ SQLite WAL DB và log file; không tạo file tạm dữ liệu người dùng.
- Buffer RAM cho transfer pool sử dụng `sync.Pool` kích thước cố định (`8MB` hoặc `16MB` chunk), tổng RAM buffer không vượt quá `150MB` với cấu hình mặc định (2 large workers + 4 small workers).
- File `< 16MB` đi qua Small Lane dùng Google Drive Multipart Upload; file `>= 16MB` đi qua Large Lane dùng Google Drive Resumable Upload.
- Tự động refresh `@microsoft.graph.downloadUrl` khi link tải OneDrive hết hạn giữa chừng (khi gặp `401`/`403` lúc đọc range) và đọc tiếp đúng `offset`.

### US-3: Interrupt & Exact-Chunk Resume
> **As** người dùng chạy job chuyển hàng trăm GB qua nhiều giờ/ngày,  
> **I want** dừng bất kỳ lúc nào (`Ctrl+C`) hoặc khôi phục sau sự cố mạng/VPS reboot bằng `c2c resume <job-id>`,  
> **So that** các file đã xong được bỏ qua và file lớn đang dở được upload tiếp từ chunk cuối cùng đã commit.

**Acceptance Criteria:**
- Bắt tín hiệu `SIGINT`/`SIGTERM` (graceful shutdown): dừng nhận task mới, flush trạng thái chunk hiện tại xuống SQLite trước khi thoát.
- Khi chạy `c2c resume <job-id>`, engine hỏi lại Google Drive upload session (`PUT` với `Content-Range: bytes */total`) để xác nhận byte offset thực tế trên server (`308 Resume Incomplete`).
- Nếu `upload_uri` hết hạn hoặc trả `404`/`410`, reset `uploaded_bytes = 0`, khởi tạo session mới và thử lại từ đầu file đó (tôn trọng giới hạn retry).

### US-4: Rate-Limit & Daily Quota Resilience
> **As** người dùng chuyển dữ liệu vượt ngưỡng API hoặc ngưỡng 750GB/ngày của Google Drive,  
> **I want** hệ thống tự backoff thông minh hoặc pause job an toàn khi hết quota ngày,  
> **So that** không bị ban API hay lặp retry vô ích.

**Acceptance Criteria:**
- Khi gặp HTTP `429`, `500`, `502`, `503`, `504` hoặc `403 rateLimitExceeded` / `userRateLimitExceeded`: thực hiện Exponential Backoff + Jitter (tôn trọng header `Retry-After` nếu có).
- Khi phát hiện lỗi `dailyLimitExceeded` / quota 750GB/ngày của Google Drive: lưu trạng thái job là `paused_quota`, ghi rõ thông báo hướng dẫn người dùng chờ reset quota rồi chạy `c2c resume <job-id>`.

### US-5: Data Integrity & Edge-Case Handling
> **As** người dùng cần dữ liệu đích chính xác tuyệt đối,  
> **I want** kiểm tra toàn vẹn, chống tạo trùng thư mục và xử lý rõ ràng Google Docs / file đã tồn tại,  
> **So that** dữ liệu đích sạch sẽ và tin cậy.

**Acceptance Criteria:**
- **Folder deduplication:** Kiểm tra folder tồn tại ở đích theo `(parent_id, name)` kèm mutex theo khóa này trước khi gọi API tạo folder, đảm bảo không bao giờ tạo trùng 2 folder cùng tên trong cùng thư mục đích.
- **Collision handling:** Mặc định skip nếu ở đích đã có file cùng tên và cùng `size` (ghi status `skipped`); hỗ trợ cờ `--overwrite` để ghi đè.
- **Google Workspace files (Docs/Sheets/Slides):** Mặc định `--skip-gdocs` (ghi nhận rõ trong báo cáo/SQLite, không làm fail job); hỗ trợ cờ `--export-gdocs` để export sang `.docx` / `.xlsx` / `.pptx` qua `files.export`.
- **Integrity check:** Tính `MD5` on-the-fly qua `io.TeeReader` trong lúc stream chunk; khi Google Drive trả metadata hoàn tất, đối chiếu `size` và `md5Checksum`. Nếu sai lệch → đánh dấu `failed` và cho phép retry.

---

## 5. Technical Constraints

| Ràng buộc | Yêu cầu chi tiết |
|---|---|
| **Memory Budget** | VPS 1–2GB RAM. Hỗ trợ thiết lập/cảnh báo `GOMEMLIMIT` (`900MiB` cho VPS 1GB, `1500MiB` cho VPS 2GB). Buffer `sync.Pool` cố định, không đọc toàn bộ file vào `[]byte`. |
| **Disk Budget** | VPS 20GB trống. Dùng pure-Go SQLite (`modernc.org/sqlite`) chế độ `WAL` + `synchronous=NORMAL`; không ghi file dữ liệu tạm xuống disk. |
| **Chunk Alignment** | Mọi chunk upload Google Drive Resumable (trừ chunk cuối cùng) **bắt buộc** là bội số của `256KB` (`262144` bytes). Mặc định `8MB` hoặc `16MB`. |
| **Binary Portability** | Biên dịch static binary cho Linux `amd64`/`arm64` với `CGO_ENABLED=0` (không phụ thuộc thư viện C trên VPS). |
| **Security** | Token file chmod `0600`; không log access/refresh token hoặc authorization code ra stdout/log file. |
