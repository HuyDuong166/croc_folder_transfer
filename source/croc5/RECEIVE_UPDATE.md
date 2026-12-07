# Nhận cập nhật an toàn và tự chuyển chế độ khi thiếu dung lượng

Bản thay đổi ngày 30/11/2026 bảo vệ các tệp nhận trực tiếp trong một lượt gửi: tệp thường, tệp rỗng, symlink và các thành viên bundle. Không cần thêm cờ dòng lệnh.

## Khi đủ dung lượng

- Receiver nhận dữ liệu vào `.croc-update-<mã phiên>/new/`, giữ nguyên nội dung cũ ở đường dẫn chính trong suốt quá trình nhận.
- Resume đọc và tiếp tục ghi dữ liệu tạm. Các tệp mới nhận xong cũng được giữ lại khi lượt truyền gián đoạn.
- Sau khi nhận hết, receiver kiểm tra kích thước, loại tệp và hash theo thuật toán của phiên truyền trước khi công bố bất kỳ tệp mới nào.
- Trong bước công bố, bản cũ được chuyển vào thư mục `old/` của lượt cập nhật. Nếu bước này lỗi, receiver cố khôi phục những tệp đã thay thế. Journal cho phép khôi phục khi chạy lại cùng mã truyền sau khi tiến trình bị ngắt.
- Sau khi công bố thành công, thư mục tạm và các bản cũ được dọn. Đây không phải lịch sử phiên bản để quay về sau này.
- Thư mục rỗng chỉ được tạo khi nhận hết các tệp. Việc sync chuyển tệp dư vào `.croc-trash` vẫn thực hiện sau bước công bố; dữ liệu trong thùng rác tiếp tục chiếm dung lượng như trước.

## Khi thiếu dung lượng

Receiver kiểm tra dung lượng khả dụng trước khi bắt đầu một tệp tạm mới. Nếu không đủ, hoặc thao tác ghi gặp lỗi hết chỗ/hết quota được nhận diện, chương trình tự chuyển **cả lượt còn lại** sang ghi trực tiếp và in cảnh báo:

> Warning: insufficient disk space; switching this transfer to direct overwrite. Old files will no longer be protected if the transfer is interrupted.

Các dữ liệu đã nhận, kể cả phần tệp dang dở, được chuyển sang đường dẫn đích; bản cũ tương ứng được thay thế và giải phóng dung lượng. Tiến độ chunk được giữ để nhận tiếp. Chế độ trực tiếp được ghi trong journal để lần resume không hiểu sai vị trí dữ liệu.

Lỗi quyền truy cập, hash sai và các lỗi I/O khác không tự kích hoạt chế độ phá bỏ bảo vệ. Chương trình dành một vùng nhỏ 64 KiB cho việc ghi journal khi chuyển chế độ. Nếu vẫn không đủ chỗ cho dữ liệu cuối cùng hoặc metadata cần thiết, quá trình vẫn có thể báo lỗi; chuyển chế độ không tạo thêm dung lượng vượt khả năng giải phóng các bản cũ.

## Dung lượng và giới hạn

- Trong chế độ bảo vệ, cần giữ bản cũ cộng tổng các dữ liệu mới đã nhận của lượt đó. Các tệp không thay đổi vẫn được bỏ qua theo cơ chế hiện có.
- Bundle có thể cần thêm dung lượng tạm cho payload và các tệp tách ra. Payload nhận được đặt trên hệ thống tệp của receiver để việc giải phóng bản cũ có thể giúp ích khi hết chỗ.
- Khi chế độ trực tiếp được kích hoạt, thư mục có thể chứa cả tệp cũ và mới, và gián đoạn có thể để lại tệp dang dở. Đây là đánh đổi được lựa chọn để receiver ít dung lượng vẫn có thể cập nhật.
- Bước công bố nhiều tệp diễn ra lần lượt, có journal và rollback; nó không phải thao tác đổi toàn bộ thư mục nguyên khối. Một ứng dụng đang đọc thư mục trong chính bước này vẫn có thể thấy trạng thái chuyển tiếp.
- Không bảo đảm chịu mất điện: cần kiểm thử và cơ chế đồng bộ metadata thư mục bổ sung cho mức bảo đảm đó.
- Nên nhận dưới cùng một hệ thống tệp; các mount khác bên trong cây nhận có thể khiến rename báo lỗi. Không tự xóa đích trước khi rename thất bại.
- Luồng `--stdout` và nhận văn bản giữ hành vi cũ. Giải nén archive tự động là luồng riêng; đây chưa phải cơ chế cập nhật nguyên khối các nội dung bên trong archive.
- Tên thành phần đường dẫn bắt đầu bằng `.croc-update-` được dành riêng cho dữ liệu tạm, không phân biệt chữ hoa/chữ thường.
- Khi gián đoạn, giữ nguyên thư mục `.croc-update-*` nếu muốn resume. Dùng lại mã truyền với một manifest khác sẽ bị từ chối; hãy dùng mã mới cho một lượt gửi khác.

## Những kiểm tra đã bổ sung

`src/croc/receive_transaction_test.go` và `receive_transaction_integration_test.go` kiểm tra: giữ mọi tệp cũ đến cuối lượt; tệp rỗng; bundle; hash sai; resume; khôi phục sau ngắt trong bước công bố; rollback; thiếu dung lượng được mô phỏng; lỗi quyền không kích hoạt fallback; `--rename`; tên `.croc-*` thông thường; bảo vệ namespace nội bộ; spool cùng filesystem.

Kiểm thử resume có sẵn được cập nhật để làm hỏng một chunk trong tệp tạm, sau đó kiểm tra SHA-256 của tệp đích sau khi nhận tiếp.
