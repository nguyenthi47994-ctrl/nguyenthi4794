# NOTE - Web "Cắt A4 - In trắng đen"

**Phiên bản hiện tại: v1.0** (Phần 1 trong kế hoạch). Người dùng: Thi (kho, không phải lập trình viên, cần chính xác cao).
Yêu cầu gốc: file `YEU_CAU_web_cat_A4.md` (Thi giữ). Cách nói với Thi: tiếng Việt đơn giản, ngắn; nói trước, Thi nói "ok" mới làm; làm từng phần.

## 1. Lựa chọn Thi đã chốt cho v1.0
- Cách tìm tờ giấy: **JavaScript thuần** (không dùng OpenCV.js ở v1.0). Thêm OpenCV khi gặp ảnh camera khó (Phần 5).
- Máy dùng: **Windows 10, Chrome mới**. Code vẫn tránh tính năng quá mới để chạy được Chrome 109 (Windows 7).
- Cách giao: thư mục `web_cat_A4/` trong kho code, nhánh `claude/funny-wright-lv32h9`.
- Mở bằng cách bấm đúp `index.html` (chạy được vì chỉ dùng script thường, không dùng module).

## 2. File đã làm (v1.0)
| Chức năng | File |
|---|---|
| Khung trang | `index.html` |
| Giao diện | `css/style.css` |
| Cài đặt (ngưỡng, dpi...) | `js/config.js` |
| Ghi lỗi, nút tải log.txt | `js/logger.js` |
| Danh sách hình/trang, trang đang chọn, cài đặt nhỏ | `js/state.js` |
| Cắt + làm thẳng trang (nội suy thuần) | `js/warp.js` |
| Chấm Độ rõ, kiểm tra chữ sát mép | `js/quality.js` |
| Tự tìm và tách trang | `js/detect.js` |
| Nạp nhiều hình, EXIF, hàng đợi, thu nhỏ | `js/loader.js` |
| Kéo 4 góc + kính lúp | `js/crop-editor.js` |
| Nối giao diện, phím tắt, dán, kéo thả | `js/app.js` |
Chưa có (theo kế hoạch): `enhance.js` (v1.1), `export.js` (v1.2), `libs/` (jsPDF ở v1.2).

## 3. Quyết định của Claude Code (kèm lý do)
1. **Ngưỡng giấy trắng = 244**: đo hình thật: nền xám điện thoại = 231, thanh điều hướng = 242, giấy >= 250.
2. **Dòng quét chữ đậm đặc vẫn tính là giấy** (chỉ cần >= 10% điểm sáng): lúc đầu để 35% thì trang 372 bị cắt đôi.
3. **Không cắt rộng thêm 1% ra ngoài trang** (sẽ lấy vệt xám nền): viền an toàn 1% sẽ làm bằng lề trắng khi in (v1.2). Thay vào đó có cảnh báo "Chữ sát mép".
4. **Cảnh báo chữ sát mép bỏ qua nét tối dài liền** (> 8% chiều dài cạnh: viền/bóng trang), và bỏ qua 12 điểm ở góc.
5. **Nút "Cắt tự động lại" = thử cách tìm trang khác** (rows <-> camera), vì chạy lại cùng cách sẽ ra y hệt; "Về góc ban đầu" = trả về lần tự cắt đầu.
6. **Ngưỡng Độ rõ giữ mức tham khảo: <120 dpi đỏ, 120-200 vàng, >200 xanh.** Độ nét (Laplacian) chỉ hiển thị, CHƯA dùng để đổi nhãn (`sharpRed = 0`), vì nó phụ thuộc đậm/nhạt của kiểu chữ chứ không chỉ độ mờ.
7. Hình gốc giữ trong bộ nhớ tối đa 3 hình (đọc lại khi cần) để nạp 20+ hình không đầy RAM; hình đang mở được "ghim" không bị đóng.
8. Thứ tự trang = thứ tự thêm vào (không tự sắp xếp theo tên).

## 4. Số liệu đã đo (hình mẫu thật)
| Hình | Trang | Cỡ cắt | dpi | Nhãn | Ghi chú |
|---|---|---|---|---|---|
| 579 (chụp màn hình) | 1 | 1080x1532 | 131 | Tạm được | |
| 549 ĐC2 (chụp màn hình) | 1 | 1080x1512 | 131 | Tạm được | |
| 369 (chụp màn hình) | 1 | 1080x1532 | 131 | Tạm được | |
| 372 (2 trang) | 2 | 675x971 và 675x677 | 82 | MỜ | trang 2 = TRANG CỤT |
| CamScanner (bảng nhập) | 1 | 1749x2560 | 211 | Rõ | cảnh báo Chữ sát mép (mép phải) |

## 5. Còn tồn tại / cần Thi quyết
- Đường viền đen mỏng sát mép trang (bóng trang của app xem PDF) vẫn còn trong ảnh cắt ở 579, 369, 372. Chưa tự cắt bỏ vì sợ cắt nhầm khung thật của phiếu. **Thi chọn (02/12/2026): để nguyên ở v1.0, xử lý ở v1.1 cùng phần chỉnh trắng đen.**
- Dòng "Được quét bằng CamScanner" và nút "Thêm vào ghi chú" nằm TRONG tờ nên vẫn còn (cấm xóa/vá ảnh).
- Ảnh camera nghiêng: mới thử bằng ảnh giả tự tạo (sai số góc <= 15 điểm ảnh trên ảnh 3000x4000 khi sáng đều; khi tối + bóng lệch 1 góc ~240 điểm ảnh nhưng có cảnh báo "Cần xem lại"). CHƯA thử bằng ảnh camera thật của Thi. Khả năng sai ~30-40% với ảnh thật có bóng đổ/nền sáng.
- Tờ bị tách đôi bởi dải màu đậm/ảnh đen lớn chạy suốt chiều ngang có thể bị cắt thành 2 trang giả (sẽ có nhãn Trang cụt / Cần xem lại).
- Chưa có: xoay trang, hoàn tác, lưu lịch sử khi tắt web, trắng đen, in, PDF.

## 6. Việc tiếp theo
- **Đang chờ:** Thi thử v1.0 bằng hình thật và báo lỗi (tiêu đề + log.txt + ảnh lỗi). Chưa làm v1.1 cho đến khi Thi báo (Thi chọn 02/12/2026).
- v1.1: 3 kiểu trắng đen + thanh chỉnh + trước/sau + màu đỏ/mộc + tiết kiệm mực + KIỂM TRA MẤT NÉT + nút SOI KỸ.
- v1.2: tờ in A4, PDF, lề kẹp đầu trang, đánh số trang, màn hình "Xem lại tất cả", hộp báo trang mờ trước khi in.

## 7. Lịch sử phiên bản
- v1.0 (02/12/2026): nạp nhiều hình, dán Ctrl+V, kéo thả, tự tìm/tách trang, kéo 4 góc + kính lúp, nhãn trạng thái + Độ rõ, log.txt.
