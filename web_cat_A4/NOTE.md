# NOTE - Web "Cắt A4 - In trắng đen"

**Phiên bản hiện tại: v1.5** (v1.4 = đủ kế hoạch; v1.5 = theo yêu cầu 02/12 lần 2: bỏ lưu lịch sử, mở lên luôn mặc định, 3 nút bước nổi bật, cắt chuẩn hơn, tờ in nét hơn). Người dùng: Thi (kho, không phải lập trình viên, cần chính xác cao).
Yêu cầu gốc: file `YEU_CAU_web_cat_A4.md` (Thi giữ). Cách nói với Thi: tiếng Việt đơn giản, ngắn; nói trước, Thi nói "ok" mới làm.
Bản sao lưu các mốc cũ: commit `d02b09c` (v1.0), `d58c18e` (v1.1), `dc5f831` (v1.4, còn chức năng lưu lịch sử) trên nhánh `claude/funny-wright-lv32h9`.

## 1. Lựa chọn Thi đã chốt
- Cách tìm tờ giấy: **JavaScript thuần** (không dùng OpenCV.js). PDF và ZIP cũng tự viết (không cần thư viện ngoài, không cần thư mục libs/).
- Máy dùng: **Windows 10, Chrome mới**. Code tránh tính năng quá mới (không dùng `?.`, `??`, `structuredClone`...), kỳ vọng chạy được Chrome 109.
- Mở bằng cách bấm đúp `index.html`.
- **KHÔNG lưu lịch sử, KHÔNG nhớ cài đặt**: mỗi lần mở web là mặc định hết (Thi yêu cầu 02/12 lần 2). Mỗi lần mở web tự xóa dữ liệu cũ do bản v1.4 đã lưu.
- Viền đen/bóng sát mép trang: web tự bỏ lúc cắt (không còn ô tick).
- Chữ đậm hơn: mặc định đã là "Cân bằng" + Độ đậm chữ +2 (không dùng "Chữ đậm").
- **02/12/2026: Thi giao "làm toàn bộ theo đề xuất", giao file khi hoàn chỉnh, Thi test 1 lần.**

## 2. File (chức năng -> file)
| Chức năng | File |
|---|---|
| Khung trang / giao diện | `index.html`, `css/style.css` |
| Cài đặt (ngưỡng, dpi, lề in, cài sẵn theo loại hình) | `js/config.js` |
| Ghi lỗi, nút tải log.txt | `js/logger.js` |
| Danh sách hình/trang, cài đặt nhỏ (localStorage) | `js/state.js` |
| Cắt + làm thẳng (nội suy thuần), xoay 90 độ | `js/warp.js`, `js/pipe.js` |
| Độ rõ (dpi + độ nét), chữ sát mép | `js/quality.js` |
| Tự tìm/tách trang (màn hình, camera, nhiều tờ rải) | `js/detect.js` |
| Nạp nhiều hình, EXIF, hàng đợi | `js/loader.js` |
| Kéo 4 góc + kính lúp | `js/crop-editor.js` |
| Chỉnh trắng đen + KIỂM TRA MẤT NÉT + dò viền đen | `js/enhance.js` |
| SOI KỸ | `js/soi.js` |
| Hoàn tác / làm lại (Ctrl+Z / Ctrl+Y) | `js/history.js` |
| Thao tác trang có hoàn tác (xoay, xóa, dời, áp dụng cho tất cả) | `js/ops.js` |
| Đoán chữ nằm ngang/dọc | `js/orient.js` |
| Phát hiện hình trùng | `js/dup.js` |
| Dàn tờ A4 300dpi, chân tờ, tờ thử máy in | `js/sheet.js` |
| Viết PDF, viết ZIP | `js/pdf.js`, `js/zip.js` |
| In, lưu PDF, lưu ZIP, báo trước khi in | `js/export.js` |
| Màn hình "In / Lưu PDF" | `js/print-ui.js` |
| Làm chuẩn 4 cạnh theo mép giấy (bỏ nền xám, bóng trang) | `js/refine.js` |
| Phóng Lanczos-3 khi dàn tờ in | `js/resample.js` |
| Nối giao diện | `js/app.js` |

## 3. Quyết định của Claude Code (kèm lý do)
1. **Ngưỡng giấy trắng = 244**: đo hình thật: nền xám điện thoại 231, thanh điều hướng 242, giấy >= 250.
2. Dòng quét chữ đậm đặc vẫn tính là giấy (>= 10% điểm sáng): ngưỡng 35% làm trang 372 bị cắt đôi.
3. Không cắt rộng 1% ra ngoài trang (sẽ lấy vệt xám nền): viền an toàn làm bằng lề trắng khi in.
4. Cảnh báo chữ sát mép bỏ qua nét tối dài liền (viền/bóng trang) và 12 điểm góc.
5. "Cắt tự động lại" = thử cách tìm trang khác (rows <-> camera). "Về góc ban đầu" = trả về lần tự cắt đầu.
6. Độ rõ: <120 dpi đỏ, 120-200 vàng, >200 xanh. Độ nét chỉ hiển thị, chưa đổi nhãn (`sharpRed = 0`).
7. Hình gốc giữ trong bộ nhớ tối đa 3 hình (đọc lại khi cần); hình đang mở được "ghim".
8. Thứ tự trang = thứ tự thêm vào; chỉ đổi khi Thi dời/kéo-thả.
9. "Cân bằng" (mặc định) = chia nền (nền không tối hơn 78% mức giấy, để không xóa nhầm ảnh/mảng đen) + kéo mức + gamma. Giữ mức xám.
10. "Chữ đậm" = phóng 2x + làm nét nhẹ giới hạn + Sauvola; chỉ giãn nét khi Độ đậm >= +2.
11. Làm nét nhẹ luôn nằm trong [nhỏ nhất, lớn nhất] của 9 điểm lân cận => không tạo nét mới.
12. KIỂM TRA MẤT NÉT: đếm chấm/nét nhỏ tối rõ của ảnh gốc (đã chia nền), xem ảnh sau còn điểm tối ở đúng chỗ không. > 2% => cảnh báo đỏ. Đối chiếu độc lập bằng Python: web 75 mất, Python 84 mất (cùng ~4-5%).
13. "Bỏ viền đen sát mép": chỉ bỏ nét đen LIỀN dài >= 20% chiều dài cạnh, trong 14 điểm sát mép.
14. **(v1.2) PDF tự viết**: mỗi trang đúng A4 595.28x841.89pt, 1 ảnh 2480x3508 (300dpi) phủ kín. Ảnh nhiều mức xám = JPEG q0.92; kiểu "Chữ đậm" = xám 8 bit nén Flate (không mất điểm nào). In trực tiếp: mỗi tờ = 1 ảnh 210x297mm + `@page A4 margin 0`.
15. **(v1.2) Lề**: mặc định 8mm 4 cạnh, cạnh kẹp "Trên" 20mm (chỉnh 10-30; hoặc "Trái"/"Không"), "Vừa khít tối đa" = 5mm không kẹp. Có chân tờ thì lề dưới tối thiểu 9mm. Trang gần đúng A4 (sai < 3%) thì lấp đầy vùng in, còn lại vừa khít GIỮ tỉ lệ, canh giữa.
16. **(v1.2) 1 trang = 1 tờ**, không có tùy chọn gộp nhiều trang/tờ (Thi xác nhận).
17. **(v1.2) Khi mở màn hình In**: chỉnh trắng đen + KIỂM TRA MẤT NÉT chạy cho TẤT CẢ trang đã tick. Hộp báo trước khi in/lưu liệt kê trang mờ/tạm/cụt/cần xem lại/mất nét/chữ sát mép; Thi bấm "Vẫn in/Vẫn lưu" hoặc "Quay lại".
18. **(v1.2b) ZIP** tự viết, "lưu nguyên" (không nén): `Ho_so_<ngày>.pdf` + `anh_goc/NN_<tên gốc>` (chép từng byte) + `danh_sach.txt`. Web chỉ đọc ảnh gốc.
19. **(v1.5) ĐÃ BỎ chức năng lưu lịch sử** (và "Xóa hết", dòng dung lượng). Không còn dùng IndexedDB/localStorage; hoàn tác Ctrl+Z vẫn còn nhưng chỉ trong lúc đang mở web.
20. **(v1.2b) Hình trùng**: dấu vân tay ảnh 256 bit (khác <= 10 bit) VÀ sai khác điểm ảnh bản thu nhỏ <= 8/255; không đọc chữ, không tự xóa; có "Giữ cả hai", "Xóa hình mới", "Giữ cả hai cho tất cả hình còn lại".
21. **(v1.3) Hoàn tác** toàn cục 100 bước (>= 30 bước mỗi trang): kéo góc, xoay, xóa, dời, đổi kiểu trắng đen, áp dụng cho nhiều trang. Xóa trang không bỏ ảnh gốc khỏi bộ nhớ (để hoàn tác).
22. **(v1.3) Tự đưa thẳng đứng**: CHỈ đoán chữ nằm ngang/dọc (so dải mực theo dòng và cột). Dọc => gắn "Cần xem lại" + nút Xoay. KHÔNG đoán 0 hay 180 độ (cần đọc chữ, bị cấm).
23. **(v1.5) Cài đặt luôn mặc định**: Cân bằng, Độ đậm +2, sạch nền 50, làm nét 0 (loại camera: sạch nền 65, làm nét 20). Lề/chân tờ in cũng mặc định, kể cả ô "đã hiểu hướng dẫn in" (hỏi lại mỗi lần mở web).
24. **(v1.3) "Áp dụng cho tất cả trang"** (hoặc các trang đã tick): trang đã chỉnh riêng thì HỎI (Hủy / Chỉ trang chưa chỉnh riêng / Ghi đè cả). Không đụng 4 góc cắt, giữ ô "bỏ viền" riêng từng trang.
25. **(v1.4) Nhiều tờ rải trong 1 hình**: lấy mọi mảng sáng đủ lớn (tối đa 8), xếp thứ tự đọc (trên xuống, trái sang phải). Luôn gắn "nhiều tờ" + "Cần xem lại".

## 4. Số liệu kiểm tra (Chromium, hình mẫu thật của Thi + ảnh giả tự tạo)
- 5 hình mẫu -> 6 trang: 579 (131dpi, tạm), 549 (131, tạm), 369 (131, tạm), 372 trang 1 và 2 (82dpi, MỜ; trang 2 = TRANG CỤT), CamScanner (211dpi, rõ).
- KIỂM TRA MẤT NÉT, kiểu Cân bằng mặc định: mất 0 trên cả 6 trang. Tiết kiệm mực / Sạch nền 100 trên trang mờ: 3.6%-14.2% => đỏ đúng.
- PDF 6 trang: pdfinfo = 6 trang A4; mỗi ảnh 2480x3508. In thật (chế độ in của trình duyệt): 6 tờ A4, không tờ trắng thừa. Tờ thử máy in: 1 tờ.
- ZIP: testzip sạch, 5 ảnh gốc giống y từng byte (sha256), danh sách đúng số trang.
- Hoàn tác 35/35 bước. Tắt/mở lại web: 6 trang khôi phục y nguyên (góc, xoay, kiểu, tick). Xóa hết có hỏi lại.
- Hình trùng: nạp lại đúng 579 => "giống 100%"; 579 và 549 (cùng mẫu bảng) KHÔNG bị báo trùng.
- Đoán ngang/dọc: 24/24 đúng (6 trang x 4 hướng), không có trường hợp "không chắc".
- Tách 2 tờ nghiêng (ảnh giả 3600x3000): đúng 2 trang, thứ tự đúng, sai số góc <= 15 điểm.
- 20 hình liên tiếp: 2,4 giây, 24 trang, không lỗi, màn hình không đơ (đứng lâu nhất 259 ms).
- Màn hình 1366x768 và 1920x1080: không tràn chữ, nút không chồng nhau.

## 5. Còn tồn tại / chưa thử
- **Ảnh camera thật của Thi chưa thử** (mới ảnh giả: sáng đều sai <= 10 điểm; tối + bóng lệch 1 góc ~240 điểm nhưng có cảnh báo). Khả năng sai ~30-40% với ảnh thật có bóng đổ/nền sáng. Nhiều tờ rải thật: ~30% sai.
- **Chưa in thật ra máy in giấy** (chỉ kiểm tra PDF và chế độ in của trình duyệt). Thi dùng "Tờ thử máy in" để biết máy in cụt mép bao nhiêu.
- Chưa thử trên Windows 7 / Chrome 109 thật (chỉ Chromium bản mới của công cụ kiểm tra).
- Không đoán được chữ lộn ngược (0/180 độ): Thi bấm Xoay tay.
- Đường viền đen mỏng sát mép: web tự bỏ lúc cắt (phần viền rõ). Nếu viền là khung thật sát mép trang thì GIỮ.
- Dòng "Được quét bằng CamScanner", nút "Thêm vào ghi chú" nằm TRONG tờ nên vẫn còn (cấm xóa/vá ảnh).
- Tờ bị dải màu đậm chạy ngang cắt đôi có thể thành 2 trang giả (có nhãn Trang cụt/Cần xem lại).

## 6. Cách Thi test 1 lần
1. Bấm đúp `index.html`. Thêm hình thật (ảnh chụp màn hình Gr, ảnh camera nghiêng, ảnh camera tối).
2. Bước 2: xem 4 chấm vừa tờ chưa; xoay nếu chữ nằm ngang; tab "Chỉnh trắng đen": thử Cân bằng + Độ đậm +2; bấm SOI KỸ soi từng số.
3. Bước 3 "In / Lưu PDF": xem lưới tờ; bấm "Tờ thử máy in" để xem máy in cụt mép; "In thử 1 tờ"; rồi "In tất cả" hoặc "Lưu PDF" / "Lưu bộ hồ sơ (ZIP)".
4. Báo lỗi: gửi tiêu đề câu trả lời, log.txt (nút "Tải log.txt"), ảnh lỗi.

## 7. Lịch sử phiên bản
- v1.0: nạp nhiều hình, dán Ctrl+V, kéo thả, tự tìm/tách trang, kéo 4 góc + kính lúp, nhãn trạng thái + Độ rõ, log.txt.
- v1.1: tab "Chỉnh trắng đen" (3 kiểu, 3 thanh, màu đỏ/mộc, tiết kiệm mực, bỏ viền đen), trước/sau, SOI KỸ, KIỂM TRA MẤT NÉT.
- v1.2: màn hình "In / Lưu PDF": lưới xem lại, lề kẹp, chân tờ (tên/ngày/số trang), nhãn "ĐỘ RÕ: THẤP", hộp báo trước khi in, in thử 1 tờ, tờ thử máy in, PDF A4 300dpi.
- v1.2b: hình trùng, lưu lịch sử (IndexedDB), bộ hồ sơ ZIP kèm ảnh gốc nguyên vẹn.
- v1.3: xoay 90 độ + cờ chữ nằm dọc, xóa/dời/kéo-thả đổi thứ tự, hoàn tác/làm lại, áp dụng cho tất cả, cài sẵn theo loại hình + đổi loại bằng tay, nhớ lần chỉnh gần nhất, hộp tổng hợp trước khi in.
- v1.4: tách nhiều tờ giấy rải trong 1 hình.
- v1.5: bỏ lưu lịch sử và mọi cài đặt được nhớ; 3 nút bước màu to, nút 3 nhấp nháy; cắt chuẩn hơn (làm chuẩn cạnh ở độ phân giải gốc, bỏ bóng trang, cắt thẳng bám đúng ranh giới điểm ảnh); tờ in nét hơn (Lanczos-3 + làm nét nhẹ có giới hạn, nền trắng 255); Độ đậm mặc định +2; lưới in lớn hơn.

## 8. Quyết định v1.5 (kèm lý do)
26. **Làm chuẩn cạnh (refine.js)**: dò trang trên bản thu nhỏ có sai số 1-2 điểm, nên bám lại mép giấy ở ảnh gốc. Cạnh chỉ dịch VÀO trong tối đa 14 điểm, dừng ở cột/dòng giấy trắng sạch đầu tiên; nếu cột phải bỏ qua có dạng CHỮ (đoạn tối ngắn) thì KHÔNG dịch. Khung bảng sát mép (549) được giữ nguyên.
27. **Cắt thẳng bám ranh giới điểm ảnh** (làm tròn góc): trước đây góc lẻ làm ảnh bị nhòe nửa điểm.
28. **Tờ in**: phóng bằng Lanczos-3 (không dùng bộ phóng của trình duyệt) + làm nét nhẹ giới hạn trong [nhỏ nhất, lớn nhất] của 9 điểm lân cận + nền >= 244 thành 255 tuyệt đối. Kiểu "Chữ đậm": thêm đường cong chốt đen/trắng. JPEG chất lượng 0.92 (Chữ đậm: xám 8 bit nén Flate).
29. **Độ đậm mặc định +2**: chữ in đậm hơn, kiểm tra mất nét vẫn 0.

## 9. Số liệu v1.5
- Làm chuẩn cạnh (điểm đã bỏ trái/phải/trên/dưới): 579 trái 7; 549 không đổi (giữ khung bảng); 369 phải 8; 372 trang 1 phải 5; 372 trang 2 trái 2 phải 1; CamScanner phải 11. Sau đó mép còn tối = 0% ở cả 6 trang; không còn cờ "Chữ sát mép" giả (trừ khi có thật).
- Kiểm tra mất nét kiểu mặc định: 0 trên cả 6 trang. Chỉnh quá tay (chữ nhạt -4 + sạch nền 100 + tiết kiệm mực) trên trang mờ 372: mất 56% => đỏ đúng.
- Tờ in: độ nét (Laplacian) tăng khoảng 2 lần so với v1.4; điểm trắng đúng 255 tăng từ 95-98% lên 99-99,9%. Soi ảnh cũ/mới: không có nét lạ. Lưu ý: không thể thêm chi tiết mà ảnh gốc không có (ảnh 81-131 dpi vẫn chỉ "tạm được").
- Mở lên: không còn trang, không còn dữ liệu cài đặt trong trình duyệt, tab Cắt trang.
