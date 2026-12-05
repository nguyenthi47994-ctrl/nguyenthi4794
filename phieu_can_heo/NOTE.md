# NOTE – File phiếu cân heo "1.MẪU.xlsm"

## Phiên bản hiện tại: v1.1 (05/12/2026) – chờ Thi thử trong Excel thật
- File: `1.MẪU_v1.1.xlsm`
- Bản gốc: `_backup/1.MẪU_goc_v1.0.xlsm`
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

## Cách build
`python3 _cong_cu/build.py _backup/1.MẪU_goc_v1.0.xlsm 1.MẪU_v1.1.xlsm`
- Sửa macro ở `_cong_cu/vba/*.bas` (viết tiếng Việt UTF-8, build tự đổi sang ChrW).
- LibreOffice không hiểu `#If VBA7` → không chạy thử được Module5 nguyên khối trong LO;
  `_cong_cu/lo_bisect.py` thử từng thủ tục (đã đạt hết khi thay khối #If bằng hàm giả).

## Việc đang dở / tiếp theo
- Chờ Thi: mở v1.1 → Alt+F11 → Debug → Compile VBAProject → bấm nút thử 5 lựa chọn + Hủy.
- Sau đó làm v1.2: sheet nhập Vòng Nguồn + nút IN VÒNG NGUỒN (A4 chữ to).
