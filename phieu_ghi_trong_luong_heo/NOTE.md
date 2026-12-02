# NOTE - Phiếu ghi trọng lượng nhập heo (Tổ Tươi Sống)

- Tên app: File Excel xlsm "Phiếu ghi trọng lượng nhập heo bên" (mẫu BM01-GMP-KV-01), 1 sheet tên ".", in 2 trang ngang.
- Phiên bản hiện tại: **v1.1b** (macro). Bố cục: chưa đổi (dự kiến v1.2).
- Đã chốt: khoảng kg 20.1-60.1; mật khẩu sheet TOTS; tự hiện hộp chọn khi mở file mẫu; làm từng phần.
- Lựa chọn loại hàng: 1 Khúc Nóng, 2 Khúc Mát, 3 Nguyên Nóng, 4 Nguyên Mát, 5 Tên khác tự đánh.
- Tên file mới: "Đêm dd Rạng dd - Loại.xlsm". Trùng tên thì hỏi ghi đè, có sao lưu vào SaoLuu.
- File đã làm: `sao_luu/Mau_goc_v1.0.xlsm` (gốc), `vba_v1.1/` (modPhieu.bas, frmChonLoai.frm, frmCanhBao.frm, 2 file dán, **TuCaiDat.bas = tự cài cả bộ vào file, 3 bước**), `HUONG_DAN_v1.1.md`.
- Việc đang dở: **Thi cài (bằng TuCaiDat.bas) và thử v1.1** (chưa chạy thử được vì môi trường không có Excel; khả năng còn lỗi nhỏ khoảng 30%). Sau đó làm v1.2: làm đẹp bố cục phiếu.
- Lỗi đã sửa so với gốc: InputBox mất dấu tiếng Việt; thông báo ghi 50.1 nhưng code kiểm tra 60.1; 4 macro trùng tên, 2 mật khẩu lệch nhau; Module4 bị cụt.
- v1.1a: file nhân bản ra được mở khóa (sheet + cấu trúc, mật khẩu TOTS cho cả hai); file mẫu vẫn khóa. Cập nhật bằng cách xóa module TuCaiDat cũ, import TuCaiDat.bas mới, chạy lại.
- Mật khẩu thật trong file: sheet và cấu trúc file đều là TOTS (đã kiểm tra bằng mã băm).
- v1.1b: sửa lỗi 75 khi cài lại (TuCaiDat không xóa/tạo lại form nữa, dùng lại form có sẵn, chỉ thay code).
