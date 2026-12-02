# NOTE - Web "Cắt A4 - In trắng đen"

**Phiên bản hiện tại: v1.1** (Phần 2 trong kế hoạch). Bản v1.0 còn nguyên ở commit `d02b09c` trên nhánh `claude/funny-wright-lv32h9` (bản sao lưu). Người dùng: Thi (kho, không phải lập trình viên, cần chính xác cao).
Yêu cầu gốc: file `YEU_CAU_web_cat_A4.md` (Thi giữ). Cách nói với Thi: tiếng Việt đơn giản, ngắn; nói trước, Thi nói "ok" mới làm; làm từng phần.

## 1. Lựa chọn Thi đã chốt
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
| (v1.1) Chỉnh trắng đen + KIỂM TRA MẤT NÉT + dò viền đen mép | `js/enhance.js` |
| (v1.1) SOI KỸ (gốc/sau cạnh nhau, cùng vị trí) | `js/soi.js` |
| Nối giao diện, phím tắt, dán, kéo thả | `js/app.js` |
Chưa có (theo kế hoạch): `export.js` (v1.2), `libs/` (jsPDF ở v1.2).

## 3. Quyết định của Claude Code (kèm lý do)
1. **Ngưỡng giấy trắng = 244**: đo hình thật: nền xám điện thoại = 231, thanh điều hướng = 242, giấy >= 250.
2. **Dòng quét chữ đậm đặc vẫn tính là giấy** (chỉ cần >= 10% điểm sáng): lúc đầu để 35% thì trang 372 bị cắt đôi.
3. **Không cắt rộng thêm 1% ra ngoài trang** (sẽ lấy vệt xám nền): viền an toàn 1% sẽ làm bằng lề trắng khi in (v1.2). Thay vào đó có cảnh báo "Chữ sát mép".
4. **Cảnh báo chữ sát mép bỏ qua nét tối dài liền** (> 8% chiều dài cạnh: viền/bóng trang), và bỏ qua 12 điểm ở góc.
5. **Nút "Cắt tự động lại" = thử cách tìm trang khác** (rows <-> camera), vì chạy lại cùng cách sẽ ra y hệt; "Về góc ban đầu" = trả về lần tự cắt đầu.
6. **Ngưỡng Độ rõ giữ mức tham khảo: <120 dpi đỏ, 120-200 vàng, >200 xanh.** Độ nét (Laplacian) chỉ hiển thị, CHƯA dùng để đổi nhãn (`sharpRed = 0`), vì nó phụ thuộc đậm/nhạt của kiểu chữ chứ không chỉ độ mờ.
7. Hình gốc giữ trong bộ nhớ tối đa 3 hình (đọc lại khi cần) để nạp 20+ hình không đầy RAM; hình đang mở được "ghim" không bị đóng.
8. Thứ tự trang = thứ tự thêm vào (không tự sắp xếp theo tên).
9. **(v1.1) Mặc định "Cân bằng"** = chia nền (xóa bóng, nền không được tối hơn 78% mức giấy chung để KHÔNG xóa nhầm ảnh/mảng đen lớn) + kéo mức sáng/tối + gamma. Không tách ngưỡng, giữ mức xám.
10. **(v1.1) "Chữ đậm"** = phóng gấp 2 (nội suy) + làm nét nhẹ có giới hạn + Sauvola; chỉ giãn nét 1 điểm khi Độ đậm chữ >= +2 (và 2 điểm khi +4). Cảnh báo ngay trên nút: "có thể mất dấu chấm, dấu phẩy".
11. **(v1.1) Làm nét nhẹ có giới hạn**: kết quả luôn nằm trong [nhỏ nhất, lớn nhất] của 9 điểm lân cận => không tạo nét/viền mới.
12. **(v1.1) KIỂM TRA MẤT NÉT**: đếm chấm/nét nhỏ (tối rõ, <= ~45 điểm ảnh ở cỡ A4 150dpi) của ảnh gốc đã chia nền; chấm nào ảnh sau không còn điểm tối ở đúng chỗ = mất. Quá 2% => nhãn đỏ "CÓ THỂ MẤT NÉT" + nhãn "MẤT NÉT?" trong danh sách + vòng đỏ trong SOI KỸ. Đã đối chiếu độc lập bằng Python (web 75 mất, Python 84 mất trên cùng 1 trang: cùng mức ~4-5%).
13. **(v1.1) "Bỏ viền đen sát mép"** là ô tick, mặc định TẮT (Thi chọn để xử lý ở v1.1): chỉ bỏ nét đen LIỀN dài >= 20% chiều dài cạnh, trong 14 điểm sát mép; web chỉ gợi ý khi thấy viền. Ghi rõ số điểm đã bỏ.
14. **(v1.1)** Mỗi trang có cài đặt trắng đen riêng (chưa có "Áp dụng cho tất cả", "nhớ lần chỉnh gần nhất", hoàn tác: để v1.3 theo kế hoạch). Kết quả xử lý chỉ giữ cho trang đang mở; v1.2 sẽ chạy kiểm tra mất nét cho TẤT CẢ trang trước khi in.

## 4. Số liệu đã đo (hình mẫu thật)
| Hình | Trang | Cỡ cắt | dpi | Nhãn | Ghi chú |
|---|---|---|---|---|---|
| 579 (chụp màn hình) | 1 | 1080x1532 | 131 | Tạm được | |
| 549 ĐC2 (chụp màn hình) | 1 | 1080x1512 | 131 | Tạm được | |
| 369 (chụp màn hình) | 1 | 1080x1532 | 131 | Tạm được | |
| 372 (2 trang) | 2 | 675x971 và 675x677 | 82 | MỜ | trang 2 = TRANG CỤT |
| CamScanner (bảng nhập) | 1 | 1749x2560 | 211 | Rõ | cảnh báo Chữ sát mép (mép phải) |

### Kết quả KIỂM TRA MẤT NÉT (v1.1, hình mẫu thật, chấm/nét nhỏ mất / tổng)
| Trang | Cân bằng (mặc định) | Chữ đậm | Giữ ảnh | Tiết kiệm mực | Sạch nền 100 |
|---|---|---|---|---|---|
| 579 | 0/558 | 0/558 | 0/558 | 4 (0.7%) | 10 (1.8%) |
| 549 | 0/1022 | 0/1022 | 0/1022 | 4 (0.4%) | 10 (1.0%) |
| 369 | 0/897 | 0/897 | 0/897 | 6 (0.7%) | 16 (1.8%) |
| 372 t1 (mờ) | 0/1737 | 2 (0.1%) | 0/1737 | **75 (4.3% ĐỎ)** | **247 (14.2% ĐỎ)** |
| 372 t2 (mờ, cụt) | 0/1040 | 0/1040 | 0/1040 | **37 (3.6% ĐỎ)** | **112 (10.8% ĐỎ)** |
| CamScanner | 0/197 | 0/197 | 0/197 | 3 (1.5%) | **6 (3.0% ĐỎ)** |
Thời gian xử lý 1 trang: Cân bằng 80-400 ms, Chữ đậm 400-1350 ms.

## 5. Còn tồn tại / cần Thi quyết
- (Đã có ô "Bỏ viền đen sát mép" ở v1.1, mặc định tắt.) Đường viền đen mỏng sát mép trang (bóng trang của app xem PDF) vẫn còn trong ảnh cắt ở 579, 369, 372. Chưa tự cắt bỏ vì sợ cắt nhầm khung thật của phiếu. **Thi chọn (02/12/2026): để nguyên ở v1.0, xử lý ở v1.1 cùng phần chỉnh trắng đen.**
- Dòng "Được quét bằng CamScanner" và nút "Thêm vào ghi chú" nằm TRONG tờ nên vẫn còn (cấm xóa/vá ảnh).
- Ảnh camera nghiêng: mới thử bằng ảnh giả tự tạo (sai số góc <= 15 điểm ảnh trên ảnh 3000x4000 khi sáng đều; khi tối + bóng lệch 1 góc ~240 điểm ảnh nhưng có cảnh báo "Cần xem lại"). CHƯA thử bằng ảnh camera thật của Thi. Khả năng sai ~30-40% với ảnh thật có bóng đổ/nền sáng.
- Tờ bị tách đôi bởi dải màu đậm/ảnh đen lớn chạy suốt chiều ngang có thể bị cắt thành 2 trang giả (sẽ có nhãn Trang cụt / Cần xem lại).
- Chưa có: xoay trang, hoàn tác, lưu lịch sử khi tắt web, "Áp dụng cho tất cả", in, PDF.
- "Bỏ viền đen" chỉ bỏ phần viền rõ nhất (vd 369: bỏ 6 điểm, còn vệt xám nhạt 2-3 điểm).
- Chữ đậm trên trang rất mờ (82 dpi) cho chữ hơi răng cưa nhưng không mất số (xem ảnh trước/sau).

## 6. Việc tiếp theo
- **Đang chờ:** Thi thử v1.1 bằng hình thật (soi bằng nút SOI KỸ) và báo lỗi. **Thi chọn (02/12/2026): thử v1.1 trước, chưa làm v1.2; muốn chữ đậm hơn thì dùng Cân bằng + Độ đậm chữ +2/+3 (không dùng Chữ đậm).** Khi Thi nhắn "làm v1.2" mới làm.
- v1.2: tờ in A4, PDF, lề kẹp đầu trang, đánh số trang, màn hình "Xem lại tất cả", hộp báo trang mờ/mất nét trước khi in, nhãn "ĐỘ RÕ: THẤP" ở mép tờ in.

## 7. Lịch sử phiên bản
- v1.0 (02/12/2026): nạp nhiều hình, dán Ctrl+V, kéo thả, tự tìm/tách trang, kéo 4 góc + kính lúp, nhãn trạng thái + Độ rõ, log.txt.
- v1.1 (02/12/2026): tab "Chỉnh trắng đen": 3 kiểu (Cân bằng/Chữ đậm/Giữ ảnh), thanh Độ đậm chữ / Độ sạch nền / Làm nét nhẹ, màu đỏ-mộc Giữ nguyên/Làm đậm đen, tiết kiệm mực, bỏ viền đen mép, xem trước/sau, SOI KỸ, KIỂM TRA MẤT NÉT.
