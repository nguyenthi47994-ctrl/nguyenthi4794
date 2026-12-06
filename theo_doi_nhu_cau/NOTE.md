# NOTE – Theo dõi nhu cầu gửi lên (Tổ Tươi Sống)
**Phiên bản hiện tại: v1.1** – file `Theo_doi_Nhu_cau_v1.1.xlsm` (bản cũ v1.0 ở `_backup/`).

## Lựa chọn đã chốt (Thi "ok hết đề xuất", 06/12/2026)
- Tính theo **tháng cần dùng** (phiếu gửi 02/12/2026 xin cho T1/2027 → tính vào T1/2027). Tháng dùng = tháng sau ngày gửi, sửa được.
- File .xlsm có nút. Chỉ theo dõi **số lượng gửi nhu cầu**, không theo dõi tồn kho. Chưa có số liệu năm trước.
- Trung bình/tháng = Tổng năm ÷ số tháng có gửi. Sang năm: bắt đầu lại từ T1.
- Thi giao Claude tự thiết kế form + nút tối ưu (06/12/2026).

## Cấu trúc v1.1 (4 sheet, code name Sheet1–Sheet4)
- `NHẬP` (Sheet1): ô C3 ngày gửi (=TODAY()), E3 tháng dùng, G3 năm dùng; lưới 60 dòng từ dòng 9: cột F = SL gửi lần này (vàng), G = ghi chú, H = kiểm tra (⚠ đã gửi tháng này / ▲ cao / ▼ thấp / ✔). Nút: LƯU PHIẾU, LÀM MỚI FORM, XÓA LẦN LƯU CUỐI, XEM BẢNG THEO DÕI.
- `THEO DÕI NĂM` (Sheet2): B3 = năm xem; nút NHẬP PHIẾU MỚI.
- `LỊCH SỬ` (Sheet3): 2000 dòng, cột J = mã lần lưu (để xóa lần lưu cuối). `DANH MỤC` (Sheet4): 30 mặt hàng/60.
- Macro (module Module1): LuuPhieu, XoaLanLuuCuoi, LamMoi, DiTheoDoi, DiNhap. Tự sao lưu vào thư mục `Sao_luu` (giữ 30 bản) trước khi lưu/xóa; lỗi ghi `log.txt` cạnh file.

## Công cụ build (`_cong_cu/`)
- `nhu_cau.bas` (nguồn VBA, chú thích không dấu) → `vba_convert.py` (đổi chữ có dấu thành ChrW, kiểm lỗi) → `make_vba_stub.py` (LibreOffice tạo vbaProject.bin) → `build_v11.py` (xlsxwriter) ; dữ liệu mặt hàng ở `data.py`.
- Bài học: LibreOffice không chịu tên biến `base` (đã đổi `tenGoc`); xlsxwriter không lưu kết quả tính nên LibreOffice phải calculateAll khi test.

## Trạng thái kiểm tra
- LibreOffice: công thức 0 lỗi; macro LuuPhieu/XoaLanLuuCuoi/LamMoi/điều hướng chạy đúng (thay MsgBox bằng bản giả để test). **CHƯA thử Excel thật**: rủi ro ~15-20% lỗi biên dịch/nút. Nhờ Thi: mở file → Alt+F11 → Debug → Compile VBAProject; bấm thử từng nút.

## Chưa nhập – chờ Thi xác nhận
- Màng co 60 (phiếu ghi 01/12/2026), Bút mỡ 24 (ghi 01/11/2026): nghi phiếu cũ. Mực ribbon 5, tem cân 15: "bỏ tháng này". Kim bấm 24/6, Ổ điện, Sổ caro: không có số lượng.

## Kế hoạch v1.2 (chờ Thi chọn)
- Trang ĐỀ XUẤT (gợi ý SL tháng sau), TB năm trước khi sang năm mới, nút SANG NĂM MỚI (backup + xóa lịch sử), biểu đồ, in phiếu nhu cầu tự điền, khóa sheet bằng mật khẩu.
