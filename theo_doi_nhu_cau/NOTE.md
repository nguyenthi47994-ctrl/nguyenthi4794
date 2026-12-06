# NOTE – Theo dõi nhu cầu gửi lên (Tổ Tươi Sống)
**Phiên bản hiện tại: v1.2** – bản dùng thật có khóa nằm ở `ban_co_mat_khau/` (không đưa lên GitHub); bản mẫu không khóa: `Theo_doi_Nhu_cau_v1.2_MAU_khong_khoa.xlsm`. Bản cũ v1.0, v1.1 ở `_backup/`.

## Lựa chọn đã chốt (Thi "ok hết đề xuất", 06/12/2026)
- Tính theo **tháng cần dùng** (phiếu gửi 02/12/2026 xin cho T1/2027 → tính vào T1/2027). Tháng dùng = tháng sau ngày gửi, sửa được.
- File .xlsm có nút. Chỉ theo dõi **số lượng gửi nhu cầu**, không theo dõi tồn kho. Chưa có số liệu năm trước.
- Trung bình/tháng = Tổng năm ÷ số tháng có gửi. Sang năm: bắt đầu lại từ T1.
- Thi giao Claude tự thiết kế form + nút tối ưu (06/12/2026).

## Cấu trúc v1.2 (Thi chê v1.1 "thô, xấu, nhỏ, khó nạp", hộp thoại mất dấu tiếng Việt, cần khóa sheet)
- `NHẬP` (Sheet1), zoom 125%: C2 ngày gửi (=TODAY()), G2 tháng dùng, H2 năm dùng; A3 thanh thông báo màu; nút ở dòng 4: LƯU PHIẾU, LÀM MỚI FORM, XÓA LẦN LƯU CUỐI, XEM BẢNG THEO DÕI. Lưới dòng 7-66: B tên, C ĐVT, **D SL gửi lần này (vàng)**, E TB/tháng, F lần gần nhất, G ghi chú, H kiểm tra (⚠ ▲ ▼ ✔).
- `THEO DÕI NĂM` (Sheet2): B3 = năm; `LỊCH SỬ` (Sheet3): cột J = mã lần lưu; `DANH MỤC` (Sheet4): 30 mặt hàng / 60.
- Hộp thoại tiếng Việt: dùng MessageBoxW (API Windows) vì MsgBox của VBA mất dấu trên máy tiếng Anh (bài học từ file chấm công). Kết quả thao tác hiện thêm trên thanh A3.
- Khóa sheet: cả 4 sheet khóa bằng mật khẩu do Thi đặt (KHÔNG ghi vào đây/GitHub; build bằng biến môi trường XLS_PASS). Chỉ mở ô nhập (NHẬP: C2,G2,H2,D,G, thanh A3; THEO DÕI: B3; LỊCH SỬ: cột B,C,D,E,G,I,J; DANH MỤC: cột B-G). Macro không cần mật khẩu vì chỉ ghi vào ô đã mở. NHẬP không cho chọn ô khóa → Tab/Enter nhảy giữa các ô vàng.
- Tự sao lưu vào `Sao_luu` (giữ 30 bản) trước khi lưu/xóa; lỗi ghi `log.txt`.

## Công cụ build (`_cong_cu/`)
- `nhu_cau.bas` (nguồn VBA, chú thích không dấu) → `vba_convert.py` (đổi chữ có dấu thành ChrW, kiểm lỗi) → `make_vba_stub.py` (LibreOffice tạo vbaProject.bin) → `build_v12.py` (xlsxwriter) ; dữ liệu mặt hàng ở `data.py`.
- Bài học: MsgBox mất dấu Việt; LibreOffice IsDate trả sai cho ô công thức ngày; LibreOffice không chịu tên biến `base` (đã đổi `tenGoc`); xlsxwriter không lưu kết quả tính nên LibreOffice phải calculateAll khi test.

## Trạng thái kiểm tra
- LibreOffice: công thức 0 lỗi; v1.2 test 20/20 kể cả khi 4 sheet đang khóa (thay hộp thoại bằng bản giả để test). **CHƯA thử Excel thật**: rủi ro ~15-20% lỗi biên dịch/nút. Nhờ Thi: mở file → Alt+F11 → Debug → Compile VBAProject; bấm thử từng nút.

## Chưa nhập – chờ Thi xác nhận
- Màng co 60 (phiếu ghi 01/12/2026), Bút mỡ 24 (ghi 01/11/2026): nghi phiếu cũ. Mực ribbon 5, tem cân 15: "bỏ tháng này". Kim bấm 24/6, Ổ điện, Sổ caro: không có số lượng.

## Kế hoạch v1.2 (chờ Thi chọn)
- Trang ĐỀ XUẤT (gợi ý SL tháng sau), TB năm trước khi sang năm mới, nút SANG NĂM MỚI (backup + xóa lịch sử), biểu đồ, in phiếu nhu cầu tự điền, khóa sheet bằng mật khẩu.
