# NOTE - File chia heo Tổ Tươi Sống (ToTS)

**Tên app:** File Excel chia heo (xlsm) - Thi, tổ phó, thủ kho hàng tươi sống
**Phiên bản hiện tại:** v1.5 (01/12/2026) - khóa sheet bằng mật khẩu tots, nút tự dùng mật khẩu (không hỏi); v1.4 nút khối màu; v1.3 hộp thoại Unicode; v1.2 gia cố Type mismatch
**File chính:** `File_chia_heo_ToTS_v1.5.xlsm`
**Bản cũ (đã sao lưu):** `_backup/` (v1.0 gốc, v1.1 đến v1.4)

## Cách dùng mỗi ngày
1. Sheet FAST: bấm XÓA DỮ LIỆU FAST -> NẠP FAST (file bảng kê từ phần mềm phiếu).
2. Sheet PHƠI HEO TỈNH và PHƠI HEO THÀNH PHỐ: XÓA DỮ LIỆU -> NẠP DỮ LIỆU PKD (chọn file, nhập số thứ tự sheet).
3. Sheet Miền Tây: sửa ô ngày vàng B2 (ngày chia tỉnh). Thành Phố tự lấy ngày + 1.
4. Sheet KIỂM TRA: mục đỏ phải xử lý; mục vàng chỉ để tham khảo.
5. In: Miền Tây = IN PHIẾU DÁN HÀNG; Thành Phố = IN PHƠI THÀNH PHỐ (HTML, mở trình duyệt, Ctrl+P).

## Các lựa chọn đã chốt (v1.1)
- FORM chỉ là bảng rút gọn lấy từ FAST (FAST là dữ liệu xuất từ phần mềm phiếu). FORM có cột E = ĐÙI/RỌI.
- **Thi chốt: KHÔNG cần số kg.** Đã bỏ cột Min/Max/kg. Sheet Thành Phố còn 4 cột kiểm tra (không in): H Test, I Cảnh báo, J SL(M), K SL(N).
- Cột F sheet Thành Phố chỉ ghi số mảnh "5 (M)".
- **Thi chốt: chưa đụng dữ liệu** (danh sách cửa hàng giữ nguyên 537 dòng, kể cả 6 mã trùng). Thi đang tự thiết kế công thức, cần nút macro chạy đúng.
- Hệ số rổ: đùi, rọi khúc = 2 rổ/mảnh; heo nguyên = 3 rổ/con (sửa ở sheet KIỂM TRA, ô vàng).
- Mỗi lần XÓA/NẠP: hỏi lại + tự sao lưu vào `_backup` (giữ 30 bản). Lỗi macro ghi `log_loi.txt`.
- Dòng cửa hàng trùng mã: dòng sau không tính số, hiện "TRÙNG MÃ".
- FORM bảo vệ không mật khẩu (bản gốc có mật khẩu riêng, không lấy được).
- Chữ tiếng Việt trong macro viết bằng \uXXXX qua hàm VN(). MsgBox của VBA chỉ hiện chữ theo bảng mã ANSI nên mất dấu -> mọi hộp thoại dùng HopThoai() (MessageBoxW, Unicode); nhập số dùng Application.InputBox.

## Khóa sheet và nút (v1.5)
- Mọi sheet (kể cả FORM ẩn) khóa bằng mật khẩu **tots**. Nút macro tự dùng mật khẩu này để mở khóa, chạy xong khóa lại - **người bấm nút không phải nhập gì**. Ô vàng (ngày Miền Tây B2, hệ số rổ ở KIỂM TRA) để mở sẵn.
- Muốn sửa tay: thẻ Review > Unprotect Sheet, nhập `tots`. Đổi mật khẩu: sửa hằng MAT_KHAU ở đầu module mdlTienIch (Alt+F11) VÀ đổi mật khẩu các sheet cho khớp (nếu lệch, nút báo "sheet đang khóa bằng mật khẩu khác").
- Lưu ý: mật khẩu nằm trong macro, ai mở Alt+F11 đọc được (chỉ chống sửa nhầm, không phải bảo mật cao).
- Nút là hình khối màu (xanh lá = nạp, đỏ = xóa, xanh dương = kiểm tra, cam = in HTML, xám = xem trước in), gán macro dạng `[0]!Tên`. **Chưa thử trên Excel thật.** Nếu bấm không chạy: chuột phải nút > Assign Macro > chọn đúng tên macro.

## Mã sheet (CodeName) dùng trong macro
Sheet1 = Thành Phố | Sheet2 = PHƠI HEO THÀNH PHỐ | Sheet3 = Miền Tây | Sheet4 = Quận 21 | Sheet5 = FORM (ẩn) | Sheet6 = FAST | Sheet7 = PHƠI HEO TỈNH | Sheet8 = KIỂM TRA
Tên vùng: PHOIHEO, PHOIHEOTINH, NGAY_GIAO, KT_SOLOI, HE_SO_KHUC, HE_SO_NGUYEN.

## Đang làm dở / chờ Thi
- Thi đã mở v1.1 trong Excel thật: bấm NẠP DỮ LIỆU PKD (sheet PHƠI HEO TỈNH) báo Run-time error 13 (Type mismatch). v1.2 đã gia cố, chờ Thi thử lại. Nếu còn lỗi: bấm Debug, chụp dòng vàng.
- (cũ) **Chưa chạy thử macro trong Excel thật** (đã chạy thử trong LibreOffice: in Miền Tây, in Thành Phố, xóa, nạp phơi, nạp FAST đều đúng số). Thi thử từng nút trên bản sao.
- 6 mã cửa hàng trùng ở sheet Thành Phố - Thi chưa muốn đụng dữ liệu, chưa xóa (xem BAO_CAO_v1.1.md). Sheet KIỂM TRA vẫn báo 1 mục đỏ cho đến khi xử lý.
- Hỏi Thi: "Bình Dương" và "Bình Đường" (2 tuyến) có phải gõ nhầm không; mã DC18433 (Miền Tây) có thiếu số 0 không.
- Nếu Excel báo lỗi project macro: mở Alt+F11, Import 3 file trong `macro_du_phong/` (mdlTienIch, mdlNapXoa, mdlIn).

## Dựng lại file (dành cho phiên làm việc sau)
Thư mục `_cong_cu_dung_file/` (Python): `package.py` dựng xlsm; macro nguồn ở `vba/*.bas`; `ovba.py` ghi vbaProject.bin.
