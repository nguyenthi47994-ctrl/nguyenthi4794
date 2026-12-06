# NOTE – App "Phiếu Tăng Ca – Tổ Tươi Sống" (Excel .xlsm)

## Phiên bản hiện tại: v2.2 CHÍNH THỨC (07/12/2026)
- File giao cho Thi: `Phieu_Tang_Ca_v2.2_CHINH_THUC.xlsm` (không đưa lên GitHub vì có họ tên nhân viên).
- Tạo lại file: `PTC_MK=<mật khẩu> python3 tools/tao_file.py <file gốc.xlsx> <file ra.xlsm> [--trong] [--test]`
  - `--trong`: phiếu trống, ngày hôm nay (bản chính thức). `--test`: thay hộp thoại/in bằng bản giả để chạy thử bằng LibreOffice.
  - Mật khẩu KHÔNG ghi trong mã nguồn (Thi biết). File gốc để trong `SaoLuu/` (không commit).

## Lựa chọn đã chốt
- 1a file có nút (.xlsm) · 2a 1 phiếu + SỔ TĂNG CA · 3a giờ ra tự = giờ vào + 9 tiếng (gõ đè được) · 4a lý do chọn sẵn, dòng dưới để trống = gộp
- 5a Trạng thái Đang làm / Nghỉ việc (nghỉ việc không hiện khi chọn tên)
- 6a 15 dòng/phiếu · 7a 3 ô ký, v2.2 thứ tự trái→phải: Ban Quản đốc – Tổ trưởng – Người lập (cả phiếu và tổng hợp) · 8b phiếu KHÔNG có cột số giờ (sổ + tổng hợp thì có) · 9a chọn tên từ danh sách
- v2.0: gõ giờ kiểu GIỜ.PHÚT (19.30), hiện "19.30"; khóa mật khẩu tất cả sheet + cấu trúc file, nút dùng mật khẩu; hộp hỏi kiểu mới (TaskDialog, nút ghi rõ việc) – lỗi thì tự về hộp cũ, hoặc chọn "Cũ" ở LY DO!E4; lý do dài tự xuống dòng, khi IN dòng tự cao lên.

## Cấu trúc
- Sheet: DANH SACH, PHIEU TANG CA, SO TANG CA, TONG HOP THANG, LY DO, TINH TOAN (ẩn).
- Nút: THÊM/XÓA NHÂN SỰ; IN PHIẾU, LƯU PHIẾU VÀO SỔ, PHIẾU MỚI, MỞ LẠI PHIẾU CŨ; IN TỔNG HỢP.
- Mã: tools/TangCa_src.bas (UTF-8, chữ có dấu trong "..." tự đổi \uXXXX), tools/tao_file.py, tools/lo_vba.py, tools/xlsm_tool.py, tools/test_stub.bas.

## Kiểm thử (LibreOffice, chưa chạy Excel thật bản v2.0)
- Thêm/Xóa 30/30 · công thức phiếu 15/15 · In/Lưu/Phiếu mới 28/28 · Mở lại + Tổng hợp 22/22 · v2.0 (giờ, mật khẩu, tách nút, lý do dài) 40/41 (LibreOffice không nhận khóa cấu trúc file – Excel nhận).

## Việc đang chờ
- Thi dùng thử v2.0 trong Excel thật, báo lỗi (nhất là hộp hỏi kiểu mới và nút IN).

## Lịch sử lỗi Excel thật
- v2.0: nút PHIẾU MỚI / MỞ LẠI PHIẾU CŨ báo "Run-time error 1004: We can't do that to a merged cell" – ClearContents 1 ô trong ô gộp Ghi chú (LibreOffice cho phép nên test không bắt). v2.1: xóa bằng MergeArea; gỡ gộp cột lý do trước khi xóa/gộp; mọi nút bọc lớp bắt lỗi (báo tiếng Việt + tự khóa lại sheet).
