# NOTE – File phiếu cân heo "1.MẪU.xlsm"

## Phiên bản hiện tại: v1.4 (05/12/2026) – chờ Thi thử Excel thật
- File: `1.MẪU_v1.4.xlsm` – demo: `demo_v1.4.png`
- Sao lưu: `_backup/` (gốc v1.0, v1.1, v1.2, v1.3)

## v1.4
- Tờ in: dưới TỔNG NGUỒN thêm "NGÀY QUÉT" + ngày to dd/mm (TNR 160, ô B53:E53 cao 200, =B2). Thi chọn 1-1.
- Cảnh báo kg: Module7.HoiCanhBaoKg vẽ bảng đỏ to (nửa trên màn hình, cỡ theo vùng nhìn thấy) + hộp Yes/No
  (Enter = No như cũ), trả lời xong xóa bảng. Sheet1: thay dòng MessageBoxW bằng Module7 (vba/Sheet1.replace).
- Chữ khoảng kg sửa "50.1" → "60.1" cho khớp cách kiểm thật (Thi nói ok, không chọn mục 3 → làm theo đề xuất 1).
  Cách kiểm KHÔNG đổi (dưới 20.1 hoặc trên 60.1).
- Build: `python3 _cong_cu/xml_v14.py ...` rồi `build.py`; thử `lo_run_v14.py` → 33/33.
- Bài học: Const không được chứa chữ có dấu (build đổi thành ChrW → Excel lỗi biên dịch); build.py đã chặn.
- MẬT KHẨU MỚI (Thi chốt): `tots` (chữ thường) cho sheet + cấu trúc file. Mật khẩu cũ TOTS không còn dùng.

## v1.3 – Thi chốt
- Form Giấy Nguồn hiện NGAY trên sheet phiếu (dưới phiếu, dòng 61-112, ẩn sẵn); không chuyển sheet.
- Mỗi bảng (Ưu tiên, Dự phòng) lúc đầu chỉ STT 1; gõ + Enter → hiện thêm dòng (tối đa 20/bảng).
  Enter nhảy ô: Nguồn → Số que → Ghi chú → dòng sau.
- Cột GHI CHÚ sau Số que. Nút SỬA NGÀY (để trống = về N+2; đã sửa → ô cam + "(đã sửa)").
- IN NGAY = in thẳng máy in mặc định, chỉ in dòng có nội dung (sheet in "Giấy Nguồn" ẩn hẳn veryHidden).
  In xong: form tự ẩn, giữ số liệu. XÓA hỏi Yes/No mặc định No. ĐÓNG = ẩn form, zoom 55.
- File tạo ra: KHÔNG còn nút macro nào (xóa mọi hình có macro), form ẩn; logic phiếu giữ như mẫu.
- File mẫu + file tạo ra: chỉ dùng nút + ô nhập số liệu, còn lại khóa (mật khẩu tots).
- Sheet1 Worksheet_Change: chèn 4 dòng đầu → dòng ≥61 chuyển cho Module6.FormThayDoi (không chia 10).

## Cách build v1.3
`python3 _cong_cu/xml_v13.py _backup/1.MẪU_goc_v1.0.xlsm base.xlsm`
`python3 _cong_cu/build.py base.xlsm 1.MẪU_v1.3.xlsm`  (vba/*.bas + vba/Sheet1.insert)
Thử: `python3 _cong_cu/lo_run_v13.py 1.MẪU_v1.3.xlsm` → 29/29 đạt (LO; bỏ dòng zoom/cuộn vì LO headless sập).
Lưu ý LO: không hiểu `#If VBA7`, tham số tên `Structure:=`/`Windows:=` của Workbook.Protect → dùng `Protect MK, True`.

## Việc đang dở
- Chờ Thi thử v1.4 trong Excel thật (Compile, tạo file mới, form, in, cảnh báo kg).

## Lịch sử
### Lựa chọn ban đầu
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
