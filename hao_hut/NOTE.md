# NOTE – File "Hao hụt TTKD / Tuấn Hoa / Kiều Anh" (Tổ Tươi Sống)

**Người dùng:** Thi (tổ phó, thủ kho hàng tươi sống). Không phải lập trình viên, cần chính xác cao.

## Phiên bản hiện tại: v1.2 (06/12/2026)
- File giao: `HAO_HUT_TTKD_TUAN_HOA_v1.2.xlsm`. Bản gốc Thi gửi: `_backup/HAO_HUT_TTKD_TUAN_HOA_v1.0_goc.xlsm` (file gốc đuôi xlsm nhưng chưa có macro).
- Sheet: Tuấn Hoa, TTKD, KIỀU ANH (mỗi sheet = 1 khách), Thống kê tháng, MAU (sheet mẫu ẨN, dùng để nút THÊM sao chép).
- Cấu trúc file + 4 sheet khóa mật khẩu của Thi (KHÔNG ghi mật khẩu vào đâu). Macro hỏi mật khẩu khi cần (nhớ trong lúc file đang mở).

## Đã làm
1. Sửa lỗi (v1.1): KIỀU ANH!A12 `20/10/2026` là chữ → ngày thật (thống kê trước đó thiếu dòng này); vùng in `#REF!` ở Tuấn Hoa/TTKD → bỏ, thêm lặp dòng tiêu đề 2-3 khi in; Tuấn Hoa dòng Tổng cộng đến dòng 39920 → 199809 như 2 sheet kia; xóa luật tô màu thừa `VG(N)/TM(N)`.
2. Năm thống kê chuyển từ ô B2 sang **A3** (để xóa khách đầu tiên không làm mất ô năm). Toàn bộ công thức thống kê đã đổi `$B$2` → `$A$3`.
3. v1.2: 2 nút ở sheet Thống kê tháng (hàng 1, cạnh tiêu đề):
   - **THÊM KHÁCH HÀNG** (xanh lá): hỏi 4 ô (tên ngắn = tên sheet, tên đầy đủ, tỷ lệ min, tỷ lệ max) → xác nhận Yes/No (mặc định No) → lưu bản sao thư mục `Sao_luu` → copy sheet MAU (trước Thống kê tháng) → thêm khối 6 cột bên phải ở Thống kê tháng (công thức + định dạng + tô đỏ tự động).
   - **XÓA KHÁCH HÀNG** (đỏ): hiện danh sách số thứ tự → gõ số → xác nhận Yes/No (mặc định No, ghi số ngày dữ liệu sẽ mất) → sao lưu → xóa 6 cột thống kê rồi xóa sheet. Phải còn ít nhất 1 khách.
   - Mỗi khách = 1 khối 6 cột ở Thống kê tháng (B-G, H-M, N-S...). Macro nhận ra khách theo công thức hàng 2 (`='Tên sheet'!J1`).
   - Khóa: macro mở khóa cấu trúc file + sheet Thống kê, làm xong khóa lại đúng như cũ (kể cả khi lỗi).
4. Lỗi macro ghi `log.txt` cạnh file.

## Lựa chọn Thi đã chốt (06/12/2026)
- "chọn 41" → hiểu là làm cả sửa lỗi + thêm nút, gửi file hoàn chỉnh (chờ Thi xác nhận nếu hiểu sai).
- Chưa trả lời: ngày 21/10 của Kiều Anh (nhảy 19→20→22) và dòng TTKD 07/12/2026 (hôm nay 06/12) — để nguyên.

## Rủi ro / việc chờ
- Test LibreOffice 198/198 (mật khẩu 1 loại, không khóa, 2 mật khẩu khác nhau; thêm/xóa/hủy/nhập sai). **CHƯA chạy Excel thật.**
- LibreOffice KHÔNG test được: tô đỏ tự động cho khối mới (`FormatConditions`; nếu Excel lỗi thì hiện "LƯU Ý" và ghi log, số liệu vẫn đúng), nút hình vẽ gán macro `[0]!Tên`. Ước ~25% cần chỉnh sau khi Thi thử.
- Nút không bấm được: chuột phải nút → Assign Macro → chọn `NutThemKhach` / `NutXoaKhach`.
- Còn lại (không sửa, chỉ báo): Giờ giao ghi lẫn `2g30/2G30/23g15/0H36`; TTKD bảng chỉ đến dòng 217 (hết khoảng tháng 3/2027, sheet khóa nên bảng không tự dài ra).

## File trong thư mục
- `vba/Module1.bas` – macro (chữ Việt gõ thật; build tự đổi sang `VN("\uXXXX")`). `vba/kiem_tra.bas` – móc thử, chỉ dùng khi test.
- `_cong_cu/build.py` – dựng .xlsm (sửa XML + LibreOffice tạo vbaProject.bin rồi ghép). `build.py --test` ra bản thử /tmp/build_hh (bỏ mật khẩu).
- `_cong_cu/kiem_tra_lo.py` – 198 kịch bản thử. `_cong_cu/vba_convert.py` – đổi chữ Việt + kiểm khai báo.
- Chạy lại: `cd _cong_cu && python3 build.py --test && python3 kiem_tra_lo.py && python3 build.py`.
