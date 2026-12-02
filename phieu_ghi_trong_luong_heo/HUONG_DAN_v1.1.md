# HƯỚNG DẪN CÀI MACRO v1.1 - CÁCH TỰ CÀI (3 bước)

Làm trên **bản copy** của file mẫu. File gốc đã sao lưu: `sao_luu/Mau_goc_v1.0.xlsm`.
Tải file `vba_v1.1/TuCaiDat.bas` về máy.

## Bước 1: Bật công tắc cho phép (làm 1 lần)
Trong Excel: *File > Options > Trust Center > Trust Center Settings > Macro Settings*
Tick vào **"Trust access to the VBA project object model"**, bấm OK, OK.

## Bước 2: Nhập file tự cài
1. Mở file mẫu .xlsm, bấm **Enable Content**.
2. Bấm **Alt + F11**.
3. Menu *File > Import File...* > chọn **TuCaiDat.bas**.

## Bước 3: Chạy tự cài
1. Bấm **Alt + F8**, chọn **TuCaiDat**, bấm *Run*.
2. Hỏi xác nhận thì bấm **Yes**.
3. Báo "Cài đặt xong" thì bấm **Ctrl + S** (giữ dạng .xlsm), đóng Excel.

## Thử
1. Mở lại file mẫu, chờ khoảng 1 giây, hộp **CHỌN LOẠI HÀNG** hiện ra.
2. Bấm 1 loại. File mới "Đêm dd Rạng dd - Loại hàng.xlsm" được tạo và tự mở.
3. Gõ số thử: **62** (cảnh báo), **325** (tự đổi thành 32.5).
4. Thử chọn **5** (tên khác).

## Nếu báo lỗi
- Chụp ảnh gửi Claude. Báo lỗi ở "bước" nào thì ghi rõ cho tôi.
- File chạy dở: đóng không lưu, mở lại file sao lưu và làm lại từ Bước 2.

## Cần biết
- Mở file mẫu **không muốn hộp hiện**: giữ phím **Shift** khi mở.
- Khoảng số kg: **20.1 đến 60.1** (sửa `KG_MIN`, `KG_MAX` đầu `modPhieu`). Mật khẩu sheet: **TOTS**.
- Lỗi ghi vào `log.txt`. Trùng tên file: file cũ sao lưu vào thư mục `SaoLuu`.
- Cài xong có thể xóa module `TuCaiDat` (chuột phải > Remove > No).

## Cách cũ (nhập tay 9 bước)
Dùng 5 file còn lại trong `vba_v1.1/` (modPhieu.bas, frmChonLoai.frm, frmCanhBao.frm và 2 file .txt dán vào ThisWorkbook / Sheet1). Chỉ dùng khi cách tự cài lỗi.

---
# CẬP NHẬT v1.1a: file nhân bản ra được mở khóa hoàn toàn
(File mẫu vẫn khóa, mật khẩu TOTS.) Làm trên file mẫu đã cài v1.1:
1. Mở file mẫu, bấm Enable Content. Bấm **Alt + F11**.
2. Cột trái: chuột phải module **TuCaiDat** cũ > *Remove TuCaiDat* > chọn **No**.
3. *File > Import File...* > chọn **TuCaiDat.bas** mới (bản v1.1a).
4. **Alt + F8** > **TuCaiDat** > Run > Yes. Báo xong thì **Ctrl + S**, đóng Excel.
5. Thử: mở file mẫu, chọn loại hàng. File ra phải sửa được công thức và thêm/xóa sheet.

---
# SỬA LỖI v1.1b: lỗi "75: Path/File access error ở bước them frmCanhBao"
Nguyên nhân: cài lại thì xóa cửa sổ cũ rồi tạo lại ngay, Excel chưa kịp xóa. Bản v1.1b dùng lại cửa sổ có sẵn.
**Làm lại:** Alt+F11 > chuột phải module **TuCaiDat** cũ > Remove > **No** > *File > Import File* > **TuCaiDat.bas** mới > Alt+F8 > TuCaiDat > Run > Yes > Ctrl+S.
(Nếu file đang dở dang sau lỗi, cứ chạy lại bản mới, nó tự bù phần thiếu. Muốn chắc ăn, mở file sao lưu hoặc file mẫu gốc làm lại từ đầu.)
