# Croc5 Study Kit

Bộ mã nguồn thực hành, đối chiếu và tài liệu kỹ thuật cho **Croc5** — phiên bản nâng cấp từ **Croc v11.6.5** (`source/croc-original-v11.6.5`).

## Cấu trúc thư mục

```text
croc5-study-kit/
├── source/
│   ├── croc5/                    # Mã nguồn Croc5 đã nâng cấp
│   └── croc-original-v11.6.5/    # Mã nguồn Croc v11.6.5 gốc để đối chiếu
├── docs/
│   ├── Bao_cao_tong_hop_Croc5.md # Báo cáo tổng hợp & sổ tay kỹ thuật
│   ├── Bao_cao_tong_hop_Croc5.pdf
│   ├── So_tay_hoc_Croc5.pdf
│   └── ...
├── lab/
│   ├── build.ps1 / build.sh      # Script build bin/croc5(.exe) & bin/croc-original(.exe)
│   ├── env.ps1 / env.sh          # Thiết lập môi trường sender / receiver
│   ├── reset.py                  # Tạo dữ liệu mẫu (baseline | sync | protect)
│   ├── mutate.py                 # Tạo thay đổi cho kịch bản --sync
│   └── verify.py                 # Đối chiếu SHA-256 giữa sender và receiver
├── bin/                          # Thư mục chứa binary sau khi build (không push lên Git)
└── work/                         # Thư mục thực hành tạm & checkpoint (không push lên Git)
```

## Các cải tiến chính của Croc5

1. **Menu tương tác 4 lựa chọn (`interactive_menu.go`)**: Tự động mở khi chạy `croc5.exe` không kèm tham số, hỗ trợ kéo-thả đường dẫn và nhận diện phiên `--resume`.
2. **Đồng bộ thư mục một chiều (`--sync`)**: Hiển thị bảng tóm tắt `[+ Thêm mới]`, `[~ Cập nhật]`, `[- Xóa bỏ]` trước khi nhận, dọn tệp dư vào `.croc-trash` và ghi nhớ lựa chọn thư mục rỗng (`emptyFolderOverwriteChoices`).
3. **Checkpoint bền vững (`--resume`)**: Lưu tiến độ từng chunk `32 KiB` kèm SHA-256 ở cả hai phía (`session_resume.go`), xác minh lại dữ liệu trên đĩa trước khi nhận tiếp (`reconcileResumeChunks`).
4. **Bảo vệ lượt cập nhật nguyên tử (`receive_transaction.go`)**: Tải vào vùng tạm `.croc-update-*`, xác minh toàn bộ hash trước khi công bố (`finishReceiveUpdate`), hỗ trợ `rollback` và tự động chuyển sang ghi trực tiếp (`fallbackReceiveUpdate`) khi thiếu dung lượng (`ENOSPC`).
5. **Auto-Reconnect & Roaming bền bỉ (`croc.go`)**: Bám chặt `activeRelayAddress` (`3s` / `750ms`), cô lập `branchPake` theo `reconnectEpoch`, giữ trạng thái `receiveStatusReconnecting`, nới timeout cho file lớn (`30s` / `40s`) và tự phục hồi lỗi `flate: corrupt input`.

## Hướng dẫn build & chạy nhanh

### Windows (PowerShell)

```powershell
# Build bin/croc5.exe và bin/croc-original.exe
powershell -ExecutionPolicy Bypass -File .\lab\build.ps1

# Tạo dữ liệu mẫu và kiểm tra
py -3 .\lab\reset.py baseline
py -3 .\lab\verify.py
```

### Linux / macOS (Bash)

```bash
bash lab/build.sh
python3 lab/reset.py baseline
python3 lab/verify.py
```

## Kiểm thử tự động

```powershell
cd source/croc5
go test -race ./src/croc -run "^TestReconnectThreeConsecutiveDrops" -count=1
go test -race ./src/croc -run "^TestReceiveUpdate" -count=1
```

Xem chi tiết hướng dẫn thực hành, truy vết mã nguồn và kịch bản thuyết trình trong [docs/Bao_cao_tong_hop_Croc5.md](docs/Bao_cao_tong_hop_Croc5.md).
