# HƯỚNG DẪN CÀI MACRO v1.1 (làm 1 lần duy nhất)

Làm trên **bản copy** của file mẫu (file gốc đã sao lưu ở `sao_luu/Mau_goc_v1.0.xlsm`).
Tải các file trong thư mục `vba_v1.1/` về cùng 1 chỗ với file mẫu.

## Các bước
1. Mở file mẫu .xlsm, bấm **Enable Content** (Bật nội dung). Nếu hộp chọn cũ hiện ra thì bấm Hủy.
2. Bấm **Alt + F11** (mở cửa sổ lập trình).
3. **Xóa 4 module cũ:** cột bên trái, chuột phải **Module1** > *Remove Module1* > chọn **No** (không xuất file). Làm tương tự cho Module2, Module3, Module4.
4. **Nhập 3 file mới:** menu *File* > *Import File...* > chọn lần lượt:
   - `modPhieu.bas`
   - `frmChonLoai.frm`
   - `frmCanhBao.frm`
5. **Dán code vào ThisWorkbook:** bấm đôi *ThisWorkbook* (cột trái). Xóa hết chữ cũ. Mở `1_dan_vao_ThisWorkbook.txt`, copy dán vào.
6. **Dán code vào Sheet1:** bấm đôi *Sheet1*. Xóa hết chữ cũ (macro kiểm tra số kg cũ). Mở `2_dan_vao_Sheet1.txt`, copy dán vào.
7. Menu *Debug* > **Compile VBAProject**. Không báo gì là tốt. Nếu báo lỗi, **chụp ảnh gửi tôi**.
8. Bấm **Alt + F8**, chọn **DanhDauFileMau**, bấm *Run*. Bấm ĐÓNG ở thông báo.
9. Bấm **Ctrl + S** (lưu, giữ dạng .xlsm). Đóng Excel.

## Thử
1. Mở lại file mẫu, chờ khoảng 1 giây, hộp **CHỌN LOẠI HÀNG** hiện ra (có dấu tiếng Việt).
2. Bấm 1 loại. File mới **"Đêm dd Rạng dd - Loại hàng.xlsm"** được tạo cùng thư mục và tự mở. File mẫu tự đóng, không bị sửa.
3. Trong file mới, gõ số vào bảng. Thử gõ **62** để xem cảnh báo. Thử gõ **325** (tự đổi thành 32.5).
4. Thử chọn **5** và gõ tên khác.

## Cần biết
- Mở file mẫu mà **không muốn hộp hiện** (để sửa thiết kế): giữ phím **Shift** khi mở file.
- Khoảng số kg hợp lệ: **20.1 đến 60.1**. Muốn đổi, sửa 2 dòng `KG_MIN`, `KG_MAX` đầu `modPhieu`.
- Mật khẩu khóa sheet: **TOTS**.
- Lỗi được ghi vào `log.txt` cùng thư mục với file.
- Tạo trùng tên: file cũ tự sao lưu vào thư mục `SaoLuu` trước khi ghi đè.
- Mở file đã tạo (không phải mẫu) thì **không** hỏi chọn loại hàng nữa.
