# NOTE – File phiếu cân heo "1.MẪU.xlsm"

## Phiên bản hiện tại: v1.2 (05/12/2026) – chờ Thi thử trong Excel thật
- File: `1.MẪU_v1.2.xlsm` – ảnh demo: `demo_v1.2.png`
- Bản gốc: `_backup/1.MẪU_goc_v1.0.xlsm`; bản v1.1: `_backup/1.MẪU_v1.1.xlsm`
- Ảnh xem trước bảng chọn: `xem_truoc_bang_chon_v1.1.png`

## Lựa chọn đã chốt
1. Form chọn loại hàng = bảng nút to vẽ ngay trên sheet (không dùng UserForm).
2. Mục "Khác": Thi tự gõ tên (Application.InputBox, nhận tiếng Việt có dấu), tên dùng làm tên file.
3. Vòng nguồn (v1.2): ngày quét = ngày Đêm ở J1 + 2; đơn vị = que; tối đa 10 ưu tiên + 10 dự phòng;
   chỉ 1 dòng TỔNG NGUỒN; file mới vẫn giữ nút "In vòng nguồn"; in = hiện xem trước rồi mới in.
4. Không xóa Module1-4 cũ. Không sửa thông báo kg "20.1 - 50.1" (macro thật kiểm 60.1) – để nguyên.

## v1.1 đã làm
- Chỉ thay Module5 (nút "BẤM VÀO TẠO FILE" vẫn gọi Module5.NapNgayHienTai).
- Bấm nút → hiện bảng: Heo Khúc Nóng/Mát, Heo Nguyên Nóng/Mát, Khác, Hủy.
- Các bước tạo file giữ nguyên v1.0. Thêm: thông báo dùng MessageBoxW (hiện đúng tiếng Việt);
  file mới xóa cả bảng chọn (nếu sót); vòng xóa nút chạy ngược để không sót.
- Mọi phần khác của file gốc giữ nguyên byte (chỉ khác xl/vbaProject.bin).

## v1.2 đã làm
- Thi thử v1.1: tạo file đúng tên nhưng hiện lỗi "There isn't enough memory". Đoán (~60%): xóa chính nút
  đang chạy macro rồi đóng file. Sửa: nút vừa bấm chỉ ẨN (AnBangChon); file mới vẫn xóa sạch bảng.
- Bỏ nút xám (form control) đè tiêu đề. Thêm 2 nút bo góc ở cột AB-AH (không in):
  TẠO FILE MỚI (Module5.NapNgayHienTai, bị xóa trong file mới), IN GIẤY NGUỒN (Module6.MoGiayNguon, giữ lại).
- Sheet mới "Giấy Nguồn" (codeName Sheet2, khóa cùng mật khẩu, chỉ mở ô C8:D17, C20:D29):
  ngày quét = ngày Rạng ở J1 + 1 (= Đêm + 2); J1 lỗi/"00" → hôm nay + 2. Tổng D31 = SUM. In B1:D35 vừa 1 trang A4.
  Nút: IN (xem trước), XÓA SỐ LIỆU (hỏi Yes/No mặc định No), QUAY LẠI PHIẾU.
- Thi chốt câu 3 = 2: giấy nguồn KHÔNG ghi loại hàng.

## Cách build
v1.2: `python3 _cong_cu/xml_v12.py _backup/1.MẪU_goc_v1.0.xlsm base.xlsm` rồi
`python3 _cong_cu/build.py base.xlsm 1.MẪU_v1.2.xlsm` (build tự thêm module mới + module Sheet2).
`python3 _cong_cu/build.py _backup/1.MẪU_goc_v1.0.xlsm 1.MẪU_v1.1.xlsm`
- Sửa macro ở `_cong_cu/vba/*.bas` (viết tiếng Việt UTF-8, build tự đổi sang ChrW).
- LibreOffice không hiểu `#If VBA7` → không chạy thử được Module5 nguyên khối trong LO;
  `_cong_cu/lo_bisect.py` thử từng thủ tục (đã đạt hết khi thay khối #If bằng hàm giả).

## Việc đang dở / tiếp theo
- Chờ Thi thử v1.2: Compile, tạo file (còn lỗi bộ nhớ không?), nhập + in Giấy Nguồn.
