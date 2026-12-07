# Báo Cáo Tổng Hợp & Sổ Tay Kỹ Thuật Croc5

> **Tài liệu học tập, đối chiếu mã nguồn và trình bày nhóm 4 người**  
> Đối chiếu trực tiếp giữa mã nguồn gốc `source/croc-original-v11.6.5` và bản nâng cấp `source/croc5`.  
> Mọi tên tệp, tên hàm, số dòng và tên bài kiểm thử trong tài liệu này được trích xuất trực tiếp từ snapshot hiện tại của `source/croc5`.

---

## Mục Lục

1. [Tổng quan & Bảng đối chiếu Kế thừa vs. Nâng cấp (`croc-original-v11.6.5` vs `croc5`)](#1-tổng-quan--bảng-đối-chiếu-kế-thừa-vs-nâng-cấp)
2. [Chương 1 — Đồng bộ thư mục một chiều (`--sync`), Thống kê thay đổi & Thư mục rỗng](#2-chương-1--đồng-bộ-thư-mục-một-chiều---sync-thống-kê-thay-đổi--thư-mục-rỗng)
3. [Chương 2 — Checkpoint bền vững & Tiếp tục phiên gián đoạn (`--resume`)](#3-chương-2--checkpoint-bền-vững--tiếp-tục-phiên-gián-đoạn---resume)
4. [Chương 3 — Bảo vệ lượt cập nhật nguyên tử (`receive_transaction.go`)](#4-chương-3--bảo-vệ-lượt-cập-nhật-nguyên-tử-receive_transactiongo)
5. [Chương 4 — Tự động kết nối lại bền bỉ khi rớt/đổi Wi-Fi & Mạng chập chờn](#5-chương-4--tự-động-kết-nối-lại-bền-bỉ-khi-rớtđổi-wi-fi--mạng-chập-chờn)
6. [Chương 5 — Kiểm chứng thực nghiệm, Sơ đồ luồng tổng hợp & Kịch bản thuyết trình nhóm 4 người](#6-chương-5--kiểm-chứng-thực-nghiệm-sơ-đồ-luồng-tổng-hợp--kịch-bản-thuyết-trình-nhóm-4-người)

---

## 1. Tổng quan & Bảng đối chiếu Kế thừa vs. Nâng cấp

### 1.1. Xác định đúng bản đang chạy

Cả `bin/croc-original.exe` và `bin/croc5.exe` đều có thể in cùng chuỗi `croc version 11.6.5` khi chạy `--version`. Vì vậy, **tên tệp thực thi (`bin/croc5.exe` vs `bin/croc-original.exe`) và thư mục mã nguồn (`source/croc5` vs `source/croc-original-v11.6.5`)** là dấu hiệu phân biệt chính xác nhất, không dựa đơn thuần vào số phiên bản hiển thị.

| Mốc đối chiếu | Vị trí mã nguồn | Tệp thực thi sau build | Ý nghĩa |
| :--- | :--- | :--- | :--- |
| **Bản gốc (Baseline)** | `source/croc-original-v11.6.5` | `bin/croc-original.exe` | Chuẩn đối chiếu v11.6.5 nguyên bản |
| **Bản nâng cấp (Croc5)** | `source/croc5` | `bin/croc5.exe` | Bổ sung `--sync`, `--resume`, bảo vệ cập nhật nguyên tử, menu tương tác và auto-reconnect bền bỉ |

### 1.2. Nền tảng kế thừa và các cột mốc cải tiến mới

- **Phần kế thừa từ `croc-original-v11.6.5`:** Kiến trúc Relay TCP, trao đổi khóa PAKE, mã hóa đầu cuối AES-GCM, truyền dữ liệu theo chunk (`TCP_BUFFER_SIZE/2`), cơ chế gộp tệp nhỏ (`bundle`), và kiểm tra đích cơ bản khi nhận tệp.
- **Phần nâng cấp mới trong `croc5`:**
  1. **Menu tương tác 4 lựa chọn (`interactive_menu.go`)**: Tự động mở khi chạy trực tiếp `croc5.exe` không kèm tham số.
  2. **Đồng bộ thư mục một chiều (`--sync`)**: Bảng thống kê thay đổi trước khi nhận, thùng rác `.croc-trash` an toàn, và ghi nhớ quyết định thư mục rỗng (`emptyFolderOverwriteChoices`).
  3. **Checkpoint bền vững (`--resume`)**: Lưu tiến độ từng chunk + SHA-256 ở cả Sender và Receiver, khôi phục sau khi tắt hẳn tiến trình.
  4. **Bảo vệ lượt cập nhật nguyên tử (`receive_transaction.go`)**: Tải vào vùng tạm `.croc-update-*`, kiểm tra toàn bộ hash trước khi công bố, có `rollback` và tự động `fallbackReceiveUpdate` khi thiếu dung lượng (`ENOSPC`).
  5. **Auto-Reconnect & Roaming bền bỉ (`croc.go`)**: Bám chặt `activeRelayAddress`, giãn cách thử kết nối (`relayAttemptPacing`), cô lập `branchPake` theo `reconnectEpoch`, giữ trạng thái `receiveStatusReconnecting`, nới timeout/heartbeat cho file lớn và phục hồi lỗi giải nén `flate: corrupt input`.

### 1.3. Chế độ Menu tương tác 4 lựa chọn (`interactive_menu`)

Khi người dùng mở trực tiếp `croc5.exe` (không truyền đối số CLI), hàm `runInteractiveMenu` trong `src/cli/interactive_menu.go` (gọi từ `src/cli/cli.go` dòng `48`) sẽ chạy:

- Hiển thị thư mục làm việc hiện tại (`Working directory: ...`).
- Cung cấp 4 chế độ chọn (`1`–`4`):
  1. **Receive files**: Nhập mã nhận (có tự động quét session `--resume` khớp mã qua `scanResumeSessions`).
  2. **Send files / folders**: Hỗ trợ **kéo-thả** đường dẫn tệp/thư mục có dấu ngoặc kép hoặc khoảng trắng nhờ `parseDroppedPaths`.
  3. **Sync folder (`--sync`)**: Kéo-thả thư mục nguồn cần đồng bộ một chiều.
  4. **Resume previous transfer (`--resume`)**: Quét và liệt kê các checkpoint còn dang dở để tiếp tục.

| Điểm truy vết (`src/cli/`) | Vai trò | Số dòng |
| :--- | :--- | :--- |
| Gọi menu khi chạy không tham số | `src/cli/cli.go` | dòng `48` |
| `parseMenuChoice` | Kiểm tra lựa chọn `1..4` | `src/cli/interactive_menu.go` dòng `27` |
| `parseDroppedPaths` | Tách và làm sạch đường dẫn kéo-thả | `src/cli/interactive_menu.go` dòng `38` |
| `scanResumeSessions` | Quét checkpoint `.croc-resume-*.json` và `sender-*.json` | `src/cli/interactive_menu.go` dòng `82` |
| `runInteractiveMenu` | Hiển thị menu 4 lựa chọn và dựng `args` | `src/cli/interactive_menu.go` dòng `143` |

---

## 2. Chương 1 — Đồng bộ thư mục một chiều (`--sync`), Thống kê thay đổi & Thư mục rỗng

### 2.1. Vấn đề và thao tác thực hành

`--sync` thực hiện **đồng bộ một chiều** từ Sender sang Receiver: đưa thư mục đích về đúng nội dung hiện tại của Sender, bỏ qua tệp giống nhau và dọn tệp dư vào thùng rác `.croc-trash` (không phải hợp nhất hai chiều).

**Chuẩn bị dữ liệu mẫu (chạy tại thư mục gốc gói):**

```bash
# Bash (Linux / macOS)
python3 lab/reset.py sync
python3 lab/mutate.py
```

```powershell
# PowerShell (Windows)
Set-Location $KIT
py -3 "$KIT\lab\reset.py" sync
py -3 "$KIT\lab\mutate.py"
```

**Chạy đồng bộ:**

```bash
# Bash — Sender
CROC_SECRET='study-sync-01' croc5 --local --no-update-check --disable-clipboard \
  send --sync --no-bundle --port 19109 --transfers 1 project
# Bash — Receiver
CROC_SECRET='study-sync-01' croc5 --local --ip 127.0.0.1:19109 --no-update-check
```

```powershell
# PowerShell — Sender
$env:CROC_SECRET = 'study-sync-01'
& "$KIT\bin\croc5.exe" --local --no-update-check --disable-clipboard `
  send --sync --no-bundle --port 19109 --transfers 1 project

# PowerShell — Receiver
$env:CROC_SECRET = 'study-sync-01'
& "$KIT\bin\croc5.exe" --local --ip 127.0.0.1:19109 --no-update-check
```

**Kiểm tra kết quả sau khi nhận:**

```bash
# Bash
python3 "$KIT/lab/verify.py"
find .croc-trash -type f
```

```powershell
# PowerShell
py -3 "$KIT\lab\verify.py"
Get-ChildItem -LiteralPath '.\.croc-trash' -Recurse -File -Force | Select-Object FullName
```

### 2.2. Bảng phân tích hành vi (`Added`, `Updated`, `Deleted`, thư mục rỗng)

| Tình huống tại Receiver trước khi `--sync` | Hành vi của Croc5 | Ghi chú |
| :--- | :--- | :--- |
| Tệp chỉ có ở Sender (`new.txt`) | **`[+ Thêm mới]`** — tải về Receiver | Liệt kê trong `summary.Added` |
| Tệp khác kích thước hoặc khác hash (`hello.txt`) | **`[~ Cập nhật]`** — tải bản mới thay thế | Liệt kê trong `summary.Updated` |
| Tệp giống hệt nội dung & hash (`same.txt`) | Bỏ qua truyền dữ liệu | `preflightReceiveFile` trả `matches = true` |
| Tệp dư chỉ có ở Receiver (`local.txt`, `sub/old.txt`) | **`[- Xóa bỏ]`** — chuyển vào `.croc-trash/<timestamp>/...` | Không xóa vĩnh viễn khỏi đĩa; bỏ qua `.croc-*` |
| Thư mục rỗng trong `EmptyFoldersToTransfer` | Tạo mới hoặc giữ nguyên | Ghi nhớ lựa chọn ghi đè qua `emptyFolderOverwriteChoices` |

### 2.3. Bảng tóm tắt trước khi nhận, thùng rác `.croc-trash` & `emptyFolderOverwriteChoices`

1. **Bảng tóm tắt thay đổi trước khi người dùng nhấn `Y`:**
   - Hàm `buildSyncSummary()` đối chiếu `FilesToTransfer` và `EmptyFoldersToTransfer` với đĩa tại Receiver, phân loại vào `Added`, `Updated`, `Deleted`.
   - `formatSyncSummary()` định dạng các nhãn `[+ Thêm mới]`, `[~ Cập nhật]`, `[- Xóa bỏ]` cùng dòng tổng kết `Sync summary: X added, Y updated, Z deleted`.
   - `printSyncSummary()` chỉ in **một lần duy nhất** trước khi nhận (`if !c.Options.Sync || c.reconnecting.Load() || c.userAcceptedTransfer.Load() { return }`), đảm bảo khi reconnect không in lại và không dọn trùng lặp.
2. **Dọn tệp dư an toàn vào `.croc-trash`:**
   - Chỉ thực hiện sau khi lượt nhận và `finishReceiveUpdate()` hoàn tất, giới hạn trong phạm vi `c.syncRoots` (`deriveSyncRoots` / `validateSyncRoots`), loại trừ các tên nội bộ `.croc-*` (`isCrocInternalName`).
3. **Ghi nhớ quyết định thư mục rỗng (`emptyFolderOverwriteChoices`):**
   - Khi gặp thư mục rỗng đích đã có nội dung, lựa chọn của người dùng được lưu vào `c.emptyFolderOverwriteChoices[folderKey]`. Nếu mạng rớt và tự động nối lại (`c.reconnecting.Load() && c.userAcceptedTransfer.Load()`), Receiver không hỏi lại câu xác nhận.

### 2.4. Bảng truy vết mã nguồn Chương 1

| Thành phần / Hàm | Tệp nguồn (`source/croc5/`) | Vị trí dòng |
| :--- | :--- | :--- |
| `send(c *cli.Context)` (đọc cờ `--sync`) | `src/cli/cli.go` | dòng `618` |
| `GetFilesInfoWithExactExclusionsContext` | `src/croc/croc.go` | dòng `1403` |
| `preflightReceiveFile` (so sánh hash đích) | `src/croc/receive_preflight.go` | dòng `19` |
| `deriveSyncRoots` & `validateSyncRoots` | `src/croc/sync.go` | dòng `35`, `62` |
| `applySyncTrashCleanup` (chuyển tệp dư vào `.croc-trash`) | `src/croc/sync.go` | dòng `86` |
| `buildSyncSummary`, `formatSyncSummary`, `printSyncSummary` | `src/croc/sync.go` | dòng `187`, `315`, `330` |
| Gọi `c.printSyncSummary(output)` trước lời nhắc nhận | `src/croc/croc.go` | dòng `3244` |
| Lưu & tra cứu `c.emptyFolderOverwriteChoices` | `src/croc/croc.go` | dòng `297`, `3325`–`3348` |
| Unit test đồng bộ & thùng rác (`TestFolderSyncOneWayDiffAndTrash`) | `src/croc/folder_sync_test.go` | dòng `14` |

---

## 3. Chương 2 — Checkpoint bền vững & Tiếp tục phiên gián đoạn (`--resume`)

### 3.1. Cơ chế lưu checkpoint ở hai phía & cấu trúc JSON

Khác với việc chỉ dựa vào kết nối đang mở, Croc5 lưu trạng thái tiến độ ra đĩa dưới dạng JSON ở cả hai phía:
- **Phía Receiver:** lưu tại thư mục nhận dưới tên `.croc-resume-<sessionID>.json` (`SaveReceiverCheckpoint` / `LoadReceiverCheckpoint`).
- **Phía Sender:** lưu tại thư mục cấu hình (`os.UserConfigDir()` hoặc `$env:APPDATA\croc\resume`, tên `sender-<sessionID>.json` qua `SaveSenderCheckpoint` / `LoadSenderCheckpoint`).

Các trường trọng yếu trong struct `ResumeCheckpoint` (`src/croc/session_resume.go`):
- `role`, `shared_secret`, `sync`, `files` (danh sách `ResumeFileState`).
- `active_relay_address`: ghi nhận relay đã ghép đôi thành công để lần `--resume` hoặc reconnect ưu tiên quay lại đúng relay đó.
- Trong từng tệp (`ResumeFileState`):
  - `written_chunks`: bitmap đánh dấu các chunk `32 KiB` (`TCP_BUFFER_SIZE/2`) đã ghi nhận.
  - `chunk_hashes`: giá trị SHA-256 của từng chunk đã ghi.
  - `verified_offset`: độ dài vùng liên tục đã được xác minh từ đầu tệp.
  - `completed`: cờ đánh dấu tệp đã hoàn tất.

### 3.2. Kiểm tra lại dữ liệu bằng SHA-256 (`reconcileResumeChunks`)

Khi khởi động lại phiên bằng `--resume` (hoặc chọn **Menu 4**):
1. `initResumeCheckpoint` nạp JSON tương ứng với `shared_secret`.
2. `reconcileResumeChunks` mở tệp đang dở (trong vùng nhận tạm `.croc-update-*` hoặc đích trực tiếp), **đọc lại từng chunk đã đánh dấu `written_chunks[i] == true`**, tính lại SHA-256 và đối chiếu với `chunk_hashes[i]`.
3. Bất kỳ chunk nào thiếu hoặc sai hash sẽ bị đánh dấu lại vào `missingRanges` để yêu cầu Sender gửi lại đúng phần đó — **không tin mù quáng vào kích thước tệp trên đĩa**.

### 3.3. Hướng dẫn thực hành ngắt ngang & khôi phục bằng `--resume`

**Bước 1 — Tạo phiên truyền chậm và ngắt ngang (`Ctrl+C`):**

```bash
# Bash
python3 lab/reset.py protect
# Sender
CROC_SECRET='study-resume-01' croc5 --local --no-update-check --disable-clipboard \
  --no-compress --throttleUpload 512k send --no-bundle --port 19109 --transfers 1 project
# Receiver
CROC_SECRET='study-resume-01' croc5 --local --ip 127.0.0.1:19109 --no-update-check
# Chờ tiến độ chạy một phần rồi nhấn Ctrl+C ở một phía, dừng cả phía còn lại.
```

```powershell
# PowerShell
Set-Location $KIT
py -3 "$KIT\lab\reset.py" protect
# Sender
$env:CROC_SECRET = 'study-resume-01'
& "$KIT\bin\croc5.exe" --local --no-update-check --disable-clipboard `
  --no-compress --throttleUpload 512k send --no-bundle --port 19109 --transfers 1 project
# Receiver
$env:CROC_SECRET = 'study-resume-01'
& "$KIT\bin\croc5.exe" --local --ip 127.0.0.1:19109 --no-update-check
```

**Bước 2 — Khôi phục bằng `--resume` (hoặc chọn số `4` trong Interactive Menu):**

```bash
# Bash
CROC_SECRET='study-resume-01' croc5 --local --no-update-check --disable-clipboard --no-compress \
  send --resume --no-bundle --port 19109 --transfers 1 project
CROC_SECRET='study-resume-01' croc5 --local --ip 127.0.0.1:19109 --no-update-check --resume
```

```powershell
# PowerShell
$env:CROC_SECRET = 'study-resume-01'
& "$KIT\bin\croc5.exe" --local --no-update-check --disable-clipboard --no-compress `
  send --resume --no-bundle --port 19109 --transfers 1 project
& "$KIT\bin\croc5.exe" --local --ip 127.0.0.1:19109 --no-update-check --resume
```

### 3.4. Bảng truy vết mã nguồn Chương 2

| Hàm / Thành phần | Tệp nguồn (`source/croc5/`) | Vị trí dòng |
| :--- | :--- | :--- |
| `SaveSenderCheckpoint` / `LoadSenderCheckpoint` | `src/croc/session_resume.go` | dòng `99`, `148` |
| `SaveReceiverCheckpoint` / `LoadReceiverCheckpoint` | `src/croc/session_resume.go` | dòng `208`, `223` |
| `initResumeCheckpoint` | `src/croc/session_resume.go` | dòng `275` |
| `recordResumeChunk` (lưu bitmap & SHA-256 theo chunk) | `src/croc/session_resume.go` | dòng `407` |
| `reconcileResumeChunks` (kiểm tra lại SHA-256 trên đĩa) | `src/croc/session_resume.go` | dòng `484` |
| `cleanupResumeCheckpoint` | `src/croc/session_resume.go` | dòng `383` |
| Unit test sửa hỏng chunk & resume (`TestPersistentResumeAfterProcessRestart`) | `src/croc/resume_reconnect_test.go` | dòng `316` |

---

## 4. Chương 3 — Bảo vệ lượt cập nhật nguyên tử (`receive_transaction.go`)

### 4.1. Vùng tạm `.croc-update-*`, xác minh hash & công bố cuối lượt

Khi Receiver nhận dữ liệu đè lên tệp cũ đang tồn tại (ví dụ kịch bản `lab/reset.py protect`: `old.bin` `4 MiB` tại Receiver, `new.bin` `16 MiB` tại Sender):
1. **Giữ nguyên bản cũ suốt quá trình tải:** Dữ liệu mới được ghi vào thư mục tạm `.croc-update-<id>/new/` (`receiveUpdatePath`). Tệp đích chính vẫn giữ nguyên nội dung cũ (`old.bin`) cho đến khi toàn bộ lượt nhận hoàn tất.
2. **Phối hợp giữa Checkpoint và Journal (`journal.json`):**
   - **Checkpoint** (`.croc-resume-*.json`) trả lời câu hỏi *"đã nhận được những chunk nào"*.
   - **Journal** (`journal.json` trong `.croc-update-<id>/`) trả lời câu hỏi *"các tệp đang ở vị trí nào trong bước công bố, đã đưa bản cũ sang `old/` hay chưa, và lượt này đã chuyển sang ghi trực tiếp hay chưa"*.
3. **Kiểm tra toàn bộ trước khi công bố (`finishReceiveUpdate`):** Khi nhận xong tất cả tệp, `verifyReceiveUpdateFile` kiểm tra lại loại tệp, kích thước và hash của mọi bản mới trong `new/`. Nếu có **bất kỳ** tệp nào sai hash, toàn bộ lượt công bố bị chặn lại — không công bố nửa vời.
4. **Công bố & `rollback`:** `finishReceiveUpdateOnce` chuyển bản cũ sang `.croc-update-<id>/old/` rồi đưa bản mới từ `new/` vào đường dẫn chính. Nếu lỗi xảy ra giữa chừng, `rollback` khôi phục lại bản cũ từ `old/`. Sau khi công bố thành công toàn bộ mới dọn `old/` và vùng tạm.

| Thời điểm | Đường dẫn chính (`project/report.bin`) | Vùng nhận tạm (`.croc-update-*`) |
| :--- | :--- | :--- |
| **Trước khi nhận** | Bản cũ (`old.bin`, 4 MiB) | Chưa có dữ liệu mới |
| **Đang nhận (đủ dung lượng)** | Bản cũ nguyên vẹn | Bản mới đang hình thành trong `new/` |
| **Bị ngắt trước công bố** | Bản cũ nguyên vẹn | Giữ `new/` & `journal.json` để nhận tiếp |
| **Nhận hết & công bố thành công** | Bản mới (`new.bin`, 16 MiB) | Dọn `old/` và vùng tạm sau khi thành công |

**Thực hành đối chiếu hash SHA-256 khi ngắt giữa chừng (kịch bản `protect`):**

```bash
# Bash (tại work/receiver)
python3 "$KIT/lab/verify.py"
sha256sum project/report.bin "$KIT/work/reference/old.bin" "$KIT/work/reference/new.bin"
```

```powershell
# PowerShell (tại work\receiver)
py -3 "$KIT\lab\verify.py"
Get-FileHash -Algorithm SHA256 -LiteralPath '.\project\report.bin'
Get-FileHash -Algorithm SHA256 -LiteralPath "$KIT\work\reference\old.bin"
Get-FileHash -Algorithm SHA256 -LiteralPath "$KIT\work\reference\new.bin"
```

*(Khi bị ngắt trước công bố, `verify.py` báo `DIFFERENT` so với Sender là đúng kỳ vọng: hash của `project/report.bin` phải bằng `old.bin` và khác `new.bin`.)*

### 4.2. Tự động chuyển sang ghi trực tiếp khi thiếu dung lượng (`ENOSPC`)

- Trước khi tạo tệp tạm hoặc khi gặp lỗi hết dung lượng (`ENOSPC` / quota) trong lúc ghi chunk, Receiver kích hoạt `fallbackReceiveUpdate()` (`migrateUpdateToDirect`).
- Hệ thống in cảnh báo `Warning: insufficient disk space; switching this transfer to direct overwrite...`, di chuyển phần dữ liệu mới đã nhận sang đích, giải phóng bản cũ tương ứng để lấy chỗ, và **giữ nguyên tiến độ chunk** để truyền tiếp mà không phải làm lại từ đầu.

### 4.3. Bảng truy vết mã nguồn Chương 3

| Hàm / Thành phần | Tệp nguồn (`source/croc5/`) | Vị trí dòng |
| :--- | :--- | :--- |
| `initReceiveUpdate` (tạo/nạp `journal.json`) | `src/croc/receive_transaction.go` | dòng `114` |
| `receiveDataPath` & `receiveUpdatePath` | `src/croc/receive_transaction.go` | dòng `234`, `254` |
| `verifyReceiveUpdateFile` | `src/croc/receive_transaction.go` | dòng `300` |
| `finishReceiveUpdate` & `finishReceiveUpdateOnce` | `src/croc/receive_transaction.go` | dòng `339`, `351` |
| `rollback` | `src/croc/receive_transaction.go` | dòng `429` |
| `fallbackReceiveUpdate` & `migrateUpdateToDirect` | `src/croc/receive_transaction.go` | dòng `463`, `497` |
| Gọi `initReceiveUpdate()` trước khi nhận tệp | `src/croc/croc.go` | dòng `3305` |
| Tích hợp ghi vùng tạm trong `recipientInitializeFile()` & `createEmptyFileAndFinish()` | `src/croc/croc.go` | dòng `3955`, `4134` |
| Gọi `finishReceiveUpdate()` (luôn chạy trước `applySyncTrashCleanup()` tại `3365`, `4064`) | `src/croc/croc.go` | dòng `3362`, `4061` |
| Nhóm test bảo vệ cập nhật (`TestReceiveUpdate*`) | `src/croc/receive_transaction_test.go` | dòng `76`–`452` |
| Test tích hợp ngắt giữ nguyên tập cũ (`TestReceiveUpdateInterruptionKeepsWholeOldFileSet`) | `src/croc/receive_transaction_integration_test.go` | dòng `12` |

---

## 5. Chương 4 — Tự động kết nối lại bền bỉ khi rớt/đổi Wi-Fi & Mạng chập chờn

Phần này tổng hợp các nâng cấp cốt lõi giúp Croc5 vượt qua tình trạng rớt Wi-Fi nhiều lần liên tiếp, đổi mạng (roaming) và truyền tệp dung lượng lớn ổn định.

### 5.1. Khóa cứng `activeRelayAddress` & chống `relay admission rejected`

- **Vấn đề trước đây:** Khi một bên mất Wi-Fi, bên còn lại đi dò lần lượt tất cả các relay trong Public Relay pool với thời gian chờ `15s` mỗi relay và backoff tăng mũ lên `15s`. Khi Wi-Fi bật lại, hai bên bị lệch relay, mất 40–60 giây mới gặp lại nhau; hoặc gửi kết nối dồn dập gây lỗi `relay admission rejected`.
- **Giải pháp trong `croc5`:**
  1. **Đồng bộ `activeRelayAddress`:** Địa chỉ relay đã ghép đôi thành công được đồng bộ qua `SenderInfo.ActiveRelayAddress` và lưu trong `ResumeCheckpoint` (`setActiveRelayAddress` / `getActiveRelayAddress`).
  2. **Bám chặt relay đang dùng với chu kỳ ngắn:** `reconnectCandidateHandshakeTimeout` giảm xuống `3 * time.Second`, `reconnectBackoff` cố định ở `750 * time.Millisecond`. Trong `reconnectRelayAttemptContext`, khi `getActiveRelayAddress() != ""`, `roaming` bị tắt trong các lần thử `1..9` (`!hasPinnedRelay || attempt >= 10`) để `reconnectRelayCandidates(false)` chỉ thử duy nhất `activeRelayAddress`, giúp hai bên khớp nhau dưới 3 giây sau khi có Wi-Fi. Chỉ fallback sang pool nếu `activeRelayAddress` lỗi liên tiếp từ lần thứ 10.
  3. **Giãn cách kết nối tuần tự (`relayAttemptPacing`):** Hằng số `relayAttemptPacing = 350 * time.Millisecond` đảm bảo các lần thử relay không dồn dập làm relay công cộng từ chối.

### 5.2. Cô lập `branchPake` theo `reconnectEpoch`, giữ trạng thái `reconnecting` & nới timeout file lớn

- **Cô lập `branchPake` theo `reconnectEpoch`:** Mỗi lần ngắt khi đang truyền làm tăng `c.reconnectEpoch.Add(1)`. Phòng nối lại được dẫn xuất bằng `deriveReconnectRoom(c.nextReconnectRoom, epoch)` và khởi tạo `branchPake` riêng cho từng nhánh thử (`src/croc/croc.go` dòng `2149`–`2196`), tránh đụng độ khóa PAKE giữa các attempt.
- **Không rơi về `waiting for file list...` / `EOF` sau nhiều lần ngắt:**
  - Trong `finishDataTransportActivation()` và `processExternalIP()`, khi `c.reconnecting.Load()` là `true`, Receiver đặt trạng thái là `receiveStatusReconnecting` (`"reconnecting..."`) thay vì `receiveStatusWaitingForFileList`.
  - Đồng thời bỏ qua việc in lại banner `Receiving X files (...)` khi `c.reconnecting.Load() == true` để thanh tiến độ nối tiếp liền mạch.
- **Chống ngắt oan khi truyền file lớn & tự phục hồi `flate: corrupt input`:**
  - Nới `defaultDataReadTimeout = 30 * time.Second`, `defaultControlReadTimeout = 40 * time.Second`, và `defaultReconnectHandshakeDeadline = 20 * time.Second` để không cắt ngang giữa chừng khi đĩa I/O bận hoặc đang mở 8 kênh dữ liệu.
  - Bổ sung `SetWriteDeadline` cho goroutine heartbeat trong `sendData`.
  - Khi gặp lỗi giải nén do khung dữ liệu bị cắt giữa lúc rớt mạng (`decompress message` hoặc `flate: corrupt input`), `transferContext` bọc thành `transferDisconnectError` (`src/croc/croc.go` dòng `2960`–`2962`) để tự động nối lại thay vì hủy phiên.

### 5.3. Loại bỏ IP LAN cũ khi roaming (`isPrivateOrLANRelayAddress`)

Khi chuyển từ mạng Wi-Fi nội bộ sang mạng khác (ví dụ 4G/Wi-Fi khác), `reconnectRelayCandidates(true)` kiểm tra `isPrivateOrLANRelayAddress` (`src/croc/croc.go` dòng `714`, `836`–`844`) để lọc bỏ địa chỉ IP LAN cũ không còn định tuyến được, tránh mất thời gian dial vào IP nội bộ đã chết.

### 5.4. Bảng truy vết mã nguồn Chương 4

| Cơ chế / Hàm | Tệp nguồn (`source/croc5/`) | Vị trí dòng |
| :--- | :--- | :--- |
| Hằng số timeout (`3s`, `30s`, `20s`, `40s`) | `src/croc/croc.go` | dòng `82`, `85`–`87` |
| `deriveReconnectRoom` & `reconnectBackoff` (`750ms`) | `src/croc/croc.go` | dòng `648`, `663` |
| `isPrivateOrLANRelayAddress` | `src/croc/croc.go` | dòng `714` |
| `setActiveRelayAddress` / `getActiveRelayAddress` | `src/croc/croc.go` | dòng `779`, `789` |
| `reconnectRelayCandidates` | `src/croc/croc.go` | dòng `814` |
| `resetForReconnectAttempt` & `transferWithReconnectContext` | `src/croc/croc.go` | dòng `1011`, `1074` |
| `reconnectRelayAttemptContext` (`relayAttemptPacing`, `branchPake`, pinning) | `src/croc/croc.go` | dòng `2112`–`2209` |
| Phục hồi lỗi `flate: corrupt input` | `src/croc/croc.go` | dòng `2960`–`2962` |
| Giữ `receiveStatusReconnecting` (không quay về `waiting for file list...`) | `src/croc/croc.go` & `terminal_display.go` | dòng `3675`, `3704` & dòng `23` |
| Heartbeat kèm `SetWriteDeadline` trong `sendData` | `src/croc/croc.go` | dòng `4633`–`4655` |
| Khởi động lại local relay khi reconnect (`restartLocalRelay`) | `src/croc/local_relay.go` | dòng `80` |
| Test 3 lần ngắt với `--sync` (`TestReconnectThreeConsecutiveDropsWithSync`) | `src/croc/reconnect_drop_test.go` | dòng `433` |
| Test 3 lần ngắt bám `activeRelayAddress` (`TestReconnectThreeConsecutiveDropsPinnedRelayAndModes`) | `src/croc/reconnect_drop_test.go` | dòng `1031` |

---

## 6. Chương 5 — Kiểm chứng thực nghiệm, Sơ đồ luồng tổng hợp & Kịch bản thuyết trình nhóm 4 người

### 6.1. Bảng đối chiếu bằng chứng kiểm chứng

| Nhận định cần chứng minh | Bằng chứng phù hợp | Chưa đủ để kết luận |
| :--- | :--- | :--- |
| Đồng bộ đưa đích về đúng bản nguồn và giữ tệp dư | `python3 lab/verify.py` báo `SAME` cho mọi tệp nguồn + `find .croc-trash` thấy tệp dư | Chỉ thấy tên tệp mới xuất hiện ở đích |
| Resume khôi phục đúng dữ liệu sau khi tắt tiến trình | SHA-256 (`Get-FileHash` / `sha256sum`) tệp đích bằng nguồn + chạy `TestPersistentResumeAfterProcessRestart` | Tệp đích có cùng kích thước byte |
| Bảo vệ bản cũ nguyên vẹn khi đứt giữa chừng | Hash tệp đích vẫn bằng `old.bin` khi ngắt + chạy `go test -race ./src/croc -run '^TestReceiveUpdate'` | Chỉ nhìn thanh tiến độ dừng lại |
| Nối lại 3 lần liên tiếp dưới 5 giây, không kẹt `waiting for file list...` | Chạy `go test -race -run '^TestReconnectThreeConsecutiveDrops' ./src/croc/...` | Chỉ chạy 1 lần trong điều kiện mạng lý tưởng |

**Kết quả kiểm thử thực tế `TestReceiveUpdate*` trên Windows (`go test -race ./src/croc -run "^TestReceiveUpdate" -count=1`):**
- **19/21 test PASS** (trong `1.976s`), bao gồm: `TestReceiveUpdateInterruptionKeepsWholeOldFileSet`, `TestReceiveUpdateDefersAllFilesUntilFinish`, `TestReceiveUpdateRejectsBadHashBeforePublishingAnyFile`, `TestReceiveUpdateRecoversInterruptedPublication`, `TestReceiveUpdateOtherWriteErrorsDoNotDestroyOldFile`, `TestReceiveUpdateResumesRenamedDestination`, `TestReceiveUpdateFallbackPreservesPartialDataAndReleasesOld`, `TestReceiveUpdateLowSpaceChoosesDirectPath`.
- *Ghi chú môi trường:* 2 test giả lập `syscall.ENOSPC` kiểu POSIX (`TestReceiveUpdateDiskFullDuringChunkWriteRetriesDirectly` và `TestReceiveUpdatePublicationJournalDiskFullFallsBack`) không chạy trên Windows.

### 6.2. Sơ đồ luồng tổng hợp từ đầu đến cuối

```text
[CLI / interactive_menu.go]
        │  Đọc cờ (--sync, --resume) hoặc chọn Menu 1–4 / kéo-thả đường dẫn
        ▼
[GetFilesInfoWithExactExclusionsContext]
        │  Thu thập FileInfo (tên, kích thước, hash) & EmptyFoldersToTransfer
        ▼
[preflightReceiveFile & buildSyncSummary]
        │  So sánh đích -> In bảng [+ Thêm mới] / [~ Cập nhật] / [- Xóa bỏ]
        ▼
[initReceiveUpdate & initResumeCheckpoint]
        │  Mở vùng tạm .croc-update-* (hoặc fallback trực tiếp nếu ENOSPC)
        │  Nạp bitmap/SHA-256 chunk (reconcileResumeChunks nếu --resume)
        ▼
[Truyền dữ liệu + Auto-Reconnect & Roaming]
        │  Bám chặt activeRelayAddress (3s/750ms) • branchPake theo reconnectEpoch
        │  Timeout 30s/40s • Giữ trạng thái receiveStatusReconnecting
        ▼
[finishReceiveUpdate -> applySyncTrashCleanup -> cleanupResumeCheckpoint]
           Verify toàn bộ hash -> Công bố bản mới (hoặc rollback)
           Chuyển tệp dư vào .croc-trash -> Dọn checkpoint & vùng tạm
```

### 6.3. Kịch bản thuyết trình nhóm 4 người (15–20 phút)

| Thành viên | Phần phụ trách | Thời lượng | Điểm nhấn & Bằng chứng trình bày |
| :--- | :--- | :--- | :--- |
| **Người 1** | Tổng quan kế thừa, Interactive Menu & Luồng CLI | 3–4 phút | Phân biệt `croc-original` vs `croc5`; demo mở `croc5.exe` chọn Menu 1–4, kéo-thả thư mục (`interactive_menu.go`, `cli.go`). |
| **Người 2** | Đồng bộ một chiều `--sync`, Summary & `.croc-trash` | 4 phút | Chạy `reset.py sync` + `mutate.py`, chỉ bảng `[+ Thêm mới] / [~ Cập nhật] / [- Xóa bỏ]`, kiểm tra `.croc-trash` và `verify.py` (`sync.go`, `receive_preflight.go`). |
| **Người 3** | Checkpoint `--resume` & Bảo vệ cập nhật nguyên tử | 4–5 phút | Chạy `reset.py protect`, nhấn `Ctrl+C` giữa chừng, chứng minh `report.bin` vẫn là `old.bin` (`Get-FileHash`), sau đó `--resume` để ra `new.bin` (`session_resume.go`, `receive_transaction.go`). |
| **Người 4** | Auto-Reconnect, Roaming & Tổng kết kiểm chứng | 4–5 phút | Giải thích bám chặt `activeRelayAddress`, `reconnectEpoch`, `receiveStatusReconnecting` và chạy `TestReconnectThreeConsecutiveDropsPinnedRelayAndModes` với `-race` (`croc.go`, `reconnect_drop_test.go`). |

### 6.4. Câu hỏi phản biện thường gặp & đáp án ngắn

1. **Mọi tính năng của Croc5 đều do nhóm viết mới từ đầu?**  
   *Không.* Relay, PAKE, mã hóa AES-GCM, truyền chunk và bundle được kế thừa từ `croc-original-v11.6.5`. Nhóm tập trung nâng cấp các lớp điều phối phía trên: `--sync`, `--resume` bền vững, `receive_transaction`, `interactive_menu` và auto-reconnect đa lần.
2. **Nếu Receiver tự sửa một tệp mà Sender cũng có, `--sync` có tự động hợp nhất (merge) hai nội dung không?**  
   *Không.* `--sync` là đồng bộ một chiều lấy Sender làm chuẩn; tệp khác hash sẽ bị ghi đè theo bản hiện tại của Sender (có bảo vệ qua vùng tạm `.croc-update-*` trong lúc tải).
3. **Checkpoint `--resume` có lưu dữ liệu tệp không? Nếu xóa dữ liệu tạm thì có khôi phục được không?**  
   *Không.* Checkpoint chỉ lưu metadata, bitmap `written_chunks` và `chunk_hashes` SHA-256. Nếu mất phần dữ liệu tạm trên đĩa, `reconcileResumeChunks` sẽ phát hiện thiếu và yêu cầu Sender gửi lại các khoảng bị mất.
4. **Tại sao khi rớt mạng ở lần thứ 3 không bị rơi về `waiting for file list...` nữa?**  
   Vì khi `c.reconnecting.Load() == true`, `finishDataTransportActivation()` và `processExternalIP()` giữ trạng thái `receiveStatusReconnecting` thay vì đặt lại `receiveStatusWaitingForFileList`, đồng thời nới `defaultReconnectHandshakeDeadline = 20s` và bám chặt `activeRelayAddress` giúp hai bên khớp nhau dưới 3 giây.
