# NOTE – App "Theo dõi biên bản" (Tổ Tươi Sống – Kho Vận)

**Người dùng:** Thi (tổ phó, thủ kho hàng tươi sống). Không phải lập trình viên, cần chính xác cao.

## Phiên bản hiện tại: v1.3 (02/12/2026)
- File giao: `Theo_doi_Bien_ban_v1.3.xlsm` (bản gốc v1.2 để ở `_backup/Theo_doi_Bien_ban_v1.2_goc.xlsx`).
- Sheet "Theo dõi biên bản" (khóa bằng mật khẩu của Thi – KHÔNG ghi mật khẩu vào file/ghi chú), sheet "Danh mục" ẩn.

## Đã làm trong v1.3
1. Thêm 3 nút (hình chữ nhật bo góc, cùng cỡ, chữ trắng đậm, xếp hàng ngang ở dòng 3 – dòng 3 cao 40,5):
   - **LỌC DỮ LIỆU** (xanh dương): hộp nhập số 1–6 theo thứ tự cột: 1 Đưa ký, 2 Chưa Fast, 3 KH chưa ký, 4 BB chưa có chữ ký, 5 Hoàn Thành, 6 = CHƯA HOÀN THÀNH (đổi số theo ý Thi, 02/12/2026).
   - **BỎ LỌC & SẮP XẾP** (xanh lục): hỏi Yes/No → bỏ hết lọc, xếp theo Ngày cũ → mới (cùng ngày giữ thứ tự đã gõ). Không xóa số liệu.
   - **XÓA DÒNG HOÀN THÀNH** (đỏ): liệt kê dòng sẽ xóa, hỏi Yes/No (mặc định No) → tự lưu bản sao vào thư mục `Sao_luu` cạnh file → xóa B:J các dòng có số ở cột Hoàn Thành → dồn dòng lên liền nhau.
2. Sheet "Theo dõi biên bản" vẫn KHÓA nhưng **không có mật khẩu** (Thi chọn A1 ngày 02/12/2026; mật khẩu cũ đã bỏ). Macro tự mở khóa rồi khóa lại, không hỏi gì. Muốn đặt lại mật khẩu: Review → Protect Sheet (khi đó macro sẽ hỏi mật khẩu 1 lần mỗi lần mở file).
3. Nút LỌC mở **UserForm `frmLoc`** (Thi chọn B1): macro tự dựng form lần đầu bấm, cần bật 1 lần File → Options → Trust Center → Trust Center Settings → Macro Settings → tick "Trust access to the VBA project object model". Chưa bật thì tự dùng hộp nhập số (không lỗi). Giao diện (vị trí, chữ, màu) đặt bằng code lúc hiện form (`DatGiaoDienLoc`) nên chỉnh dễ. Nút XÓA DÒNG HOÀN THÀNH cũng mở **UserForm `frmXoa`** (tiêu đề đỏ, bảng liệt kê các dòng sẽ xóa cuộn được, khung LƯU Ý vàng, ô tick "Tôi đã xem danh sách và đồng ý xóa" – chưa tick thì nút XÓA chưa bấm được, mặc định nút HỦY). Bố cục (02/12/2026, Thi yêu cầu): tiêu đề nhỏ (cỡ 16), bảng danh sách rộng/cao/chữ 15, nút XÓA/HỦY (và LỌC/HỦY) xếp dọc bên phải; Form LỌC cũng theo kiểu này. Chưa có Form thì dùng hộp Yes/No như cũ. Nút BỎ LỌC & SẮP XẾP vẫn dùng hộp Yes/No (chưa làm form).
4. Lỗi macro ghi vào `log.txt` cạnh file. Footer in đổi thành `BIEN_BAN v1.3`.
5. Sheet đặt `objects="1"` để 3 nút không bị kéo/xóa nhầm.

6. **STT tự tính lại** (Thi yêu cầu 02/12/2026): công thức `=IF(COUNTA(B:J)=0,"",MAX($A$7:A(n-1))+1)` ở A8:A1007 → dòng trống ở giữa bị bỏ qua, xóa nguyên dòng (phải Review → Unprotect trước) hay xóa bằng nút đều liền số. Macro lấy hàng cuối bảng từ vùng bộ lọc (`CuoiBang`) nên không hỏng khi số dòng đổi. File đặt `fullCalcOnLoad`.

## Lựa chọn Thi đã chốt
- "Xóa phần lựa chọn" = bỏ lọc (không xóa số). Sắp xếp theo ngày cũ → mới. Nút ở dòng 3.
- "Xóa hoàn thành" = xóa hẳn dữ liệu dòng (có sao lưu), dòng Hoàn Thành có số là xong dù cột khác còn số, dồn dòng liền nhau.
- Nút LỌC: Thi chỉ nói "thêm nút lọc" → làm kiểu hộp chọn số (giả định ~60%, chờ Thi xác nhận).

## File trong thư mục
- `vba/Module1.bas` – mã macro (chữ Việt gõ thật; build tự đổi sang `VN("\uXXXX")`). `vba/kiem_tra.bas` – móc thử, chỉ dùng khi test.
- `_cong_cu/build.py` – dựng .xlsm (sửa XML + LibreOffice tạo vbaProject.bin rồi ghép). `build.py --test` ra bản thử trong /tmp.
- `_cong_cu/kiem_tra_lo.py` – 45 kịch bản thử bằng LibreOffice (đạt 45/45). `_cong_cu/vba_convert.py` – đổi chữ Việt.
- Chạy lại: `cd _cong_cu && python3 build.py` (cần LibreOffice + python3-uno).

## Việc đang chờ / rủi ro
- **Chưa chạy thử trong Excel thật** (chỉ LibreOffice). Phần mới chưa từng thử thật: nút là *hình vẽ gán macro* (`[0]!NutLoc`...). Nếu bấm nút không chạy: chuột phải nút → Assign Macro → chọn đúng tên.
- Hộp thoại: thông báo dùng `MessageBoxW` (Unicode) vì `MsgBox` của VBA hiện sai chữ Việt (dấu ?) trên Windows bảng mã Tây Âu; hộp nhập dùng `Application.InputBox` (Unicode, lời nhắc ≤ 255 ký tự). Cỡ chữ do Windows quyết định; không dựng được UserForm bằng code nếu Excel chưa bật "Trust access to VBA project".
- Bài học: LibreOffice dễ tính hơn Excel (không bắt lỗi khai báo sau Sub, không lỗi chữ Việt trong MsgBox) → sau mỗi bản nhờ Thi mở VBE → Debug → Compile VBAProject.
- Thi cần báo kết quả thử thật để chỉnh tiếp (v1.4).
