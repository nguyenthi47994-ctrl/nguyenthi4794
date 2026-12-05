# NOTE – Web "Phiếu PDF – Xem nhanh & In A4"

## Mục đích
Thi nạp nhiều file PDF scan (phiếu kiểm định chất lượng, thông báo) vào web, xem nhanh,
sau đó cắt đẹp + in A4 bằng máy in đen trắng thật rõ, đúng văn phong giấy tờ.

## Đã chốt (05/12/2026)
- A1: 1 phiếu / 1 tờ A4, phóng to hết cỡ.
- B1: chữ ký và con dấu màu đổi hết sang đen đậm.
- C1: web riêng trong thư mục `web_phieu_pdf/` (không đụng web Cắt A4 cũ).
- D1: KHÔNG in chân trang.
- Chạy bằng bấm đúp `index.html`, không cần mạng (pdf.js 3.11.174 nằm trong `lib/`).
- Làm từng phần nhỏ, Thi test xong mới làm phần tiếp.

## Phát hiện về file mẫu
- File là ảnh scan HP 300 dpi (2481x3507), KHÔNG có lớp chữ => không đọc được số phiếu/số lượng tự động.
  Danh sách hiện tên file (đã bỏ đuôi _0001) + số trang.
- Tờ scan hơi NGHIÊNG (đường kẻ dưới lệch) => v1.1 nên có "nắn thẳng" tùy chọn.
- Chữ ký: đỏ, xanh dương, xanh nhạt; dòng kẻ bảng xám nhạt.

## Phiên bản
- v1.3 (05/12/2026): HOÀN THIỆN. (1) Cảnh báo ảnh mờ / chữ nhạt: đo độ nét + tương phản trên vùng nhiều chữ nhất (300 dpi);
  đã đo thử: scan thật nét 0,98 và tương phản 255; mờ nhẹ 0,68, mờ vừa 0,46, mờ nặng 0,28; nhạt 181/129/91.
  Ngưỡng báo: nét < 0,60, tương phản < 140 (config.js: analysis.sharpWarn, contrastWarn). Hiện ở dải dưới đáy + hộp thoại In.
  (2) Chế độ "So sánh" (phím C): Bản gốc bên trái, Tờ in bên phải. (3) Số bản in 1-9 cho từng phiếu (nút − + trên hình nhỏ),
  in/PDF lặp trang liền nhau; hộp thoại ghi "Sẽ in X tờ (Y trang, có nhân bản)". (4) Đổi thứ tự: nút ▲ ▼ hoặc kéo thả khung.
  (5) Ô "Tìm theo tên file" (không phân biệt hoa thường, bỏ dấu); khi đang lọc, Chọn hết / Bỏ chọn chỉ áp cho phiếu đang hiện.
  Gọn hàng tùy chọn về 1 dòng. Tự test bằng Chrome: các bài thử cũ vẫn đạt (nắn thẳng 6 góc sai 0,00°; PDF/in đúng số tờ).
  Hình nhỏ vẫn là bản gốc, không xoay theo nút Xoay; "nhảy tới trang nghi vấn" chỉ có trong hộp thoại In (nút "Xem trang này").
- v1.2 (05/12/2026): TRẮNG ĐEN RÕ + IN. Tờ in A4 giờ hiện đúng hình sẽ in (đen trắng): lấy mức đậm nhất của 3 màu
  (chữ ký đỏ/xanh -> đen), chia theo nền từng vùng (nền trắng tinh, bỏ ố/bóng), đường cong độ đậm 5 mức
  (1 Nhạt .. 5 Rất đậm, mặc định 3), nét chữ Thường / Dày nhẹ / Dày vừa. Đổi độ đậm ~0,2-0,5 giây.
  Nút to "3. In / Lưu PDF" (+ Ctrl+P): hộp thoại chuẩn bị các tờ đã tick (có thanh tiến độ, ~0,5 giây/tờ),
  liệt kê trang có cảnh báo (nút "Xem trang này"), mẹo cài đặt máy in; "In ngay" = ảnh A4 lề 0 trong vùng #printArea
  (@page A4 margin 0) để Chrome in 100%; "Lưu thành PDF" = tự ghép PDF khổ A4 (xám 8 bit 300 dpi, nén Flate, ~330 KB/tờ).
  Chọn trang in: ô tick trên mỗi hình nhỏ + Chọn hết / Bỏ chọn + đếm "In x/y trang".
  "Tờ in thử độ đậm": in 1 tờ có 6 dải mẫu A-F (đậm 2/3/4 x nét thường/dày nhẹ) lấy từ vùng nhiều chữ nhất, rồi chọn mẫu.
  Tự test bằng Chrome: PDF lưu và PDF in đều đúng số trang, khổ A4, không có trang trống thừa; nền trắng tinh 95,5%;
  nhiễu xám xa nét chữ chỉ 0,4% tờ (91% là mức 225-254, gần như trắng).
- v1.1 (05/12/2026): thêm TỜ IN A4 (xem đúng tờ sẽ in): tự bỏ viền đen mép giấy (+ dải 0,6% sát mép),
  nắn thẳng (xoay ±4°, đo thử 6 góc: sai 0,00°), cắt trắng thừa, ghép vừa A4 lề đều (Hẹp 8 / Vừa 10 / Rộng 15 mm,
  tùy chọn chừa lề trái đóng tập +10 mm, căn Giữa tờ / Sát trên), xoay trang 90° (nút + phím R / Shift+R),
  Bản gốc <-> Tờ in (phím G), kính lúp (nút + phím L), dải thông tin dưới đáy (góc nắn, phóng, vùng cắt,
  viền đã bỏ, KIỂM TRA MẤT NÉT). Cài đặt KHÔNG nhớ giữa các lần mở web.
  Tự test bằng Chrome: 7 trang (scan thật, nghiêng, ngược, trắng) không lỗi. Trang đầu ~2 giây, trang sau 0,2-0,7 giây.
- v1.0 (05/12/2026): nạp PDF (nút + kéo thả, nhiều file), danh sách hình nhỏ, xem to,
  Trước/Sau (phím ←/→), phóng to/thu nhỏ, Vừa khung/Vừa rộng, bỏ file trùng, bỏ 1 trang, Xóa hết,
  nút Tải log.txt. Đã tự test bằng Chrome (file://) với 2 PDF mẫu: không lỗi.

## File
- index.html – giao diện
- css/style.css – màu sắc, bố cục
- js/config.js – cấu hình (version, giới hạn, zoom)
- js/log.js – ghi lỗi, nút Tải log.txt
- js/pdfloader.js – đọc PDF thành danh sách trang
- js/viewer.js – vẽ hình nhỏ + khung xem
- js/sheet.js – dựng tờ in A4 (bỏ viền, nắn thẳng, cắt, ghép), mọi phép toán thuần
- js/lens.js – kính lúp
- js/bw.js – làm rõ trắng đen (làm phẳng nền, đường cong độ đậm, làm dày nét)
- js/printer.js – hộp thoại In / Lưu PDF, ghép PDF, tờ in thử
- js/app.js – điều khiển chính
- lib/ – pdf.js (giữ nguyên, không sửa)

## Kế hoạch
- v1.1: cắt phần trắng thừa, nắn thẳng (nếu nghiêng), phóng to vừa A4 có lề đều, xem trước đúng tờ giấy.
- Sau v1.3: chỉ chỉnh theo kết quả Thi in thử máy thật (ước tính 30% cần chỉnh độ đậm) và theo lỗi Thi báo.

## Lưu ý đo được
- Phiếu mẫu đã gần kín bề ngang giấy (chữ cách mép ~4 mm) nên "phóng to" chỉ ×0,96 (lề Vừa 10 mm) đến ×1,0 (lề Hẹp 8 mm).
  Lợi ích chính: thẳng, lề đều, sạch viền đen. Thu nhỏ nhẹ là để chừa lề máy in.
- Viền đen mép scan mẫu: phải và dưới, rất mỏng; đã xử lý. Chưa gặp scan có viền dày/nằm cách mép.
- Hình nhỏ ở danh sách vẫn là bản gốc (chưa xử lý) để nhanh.

## Việc đang chờ
- Thi test v1.0-v1.3 bằng PDF thật + in thử máy thật và báo kết quả (tiêu đề + log.txt + ảnh lỗi nếu có).
- Chưa thử Windows 7, CHƯA IN MÁY GIẤY THẬT (hộp thoại in của Chrome chỉ test giả lập bằng page.pdf).
- Lưu PDF cần Chrome có CompressionStream (Chrome 80+); bản cũ hơn dùng In rồi chọn Lưu dưới dạng PDF.

## v1.4 – Nút "2. Xem nhanh"
- Toàn màn hình, lăn chuột 1 nấc = 1 phiếu (cũng ← → Home End). Hiện "tờ in" đã cắt, nắn thẳng, đen trắng, vừa màn hình.
- Phím: Space tick/bỏ tick in · R/Shift+R xoay · G bản gốc/tờ in · Esc hoặc Enter thoát (về đúng phiếu đang xem). Mở: nút, phím Q, hoặc bấm đúp ảnh nhỏ.
- Xử lý trước ±2 phiếu (config.quick.keep). File mới: js/quick.js. Sửa: app.js, sheet.js (info.rect), printer.js (export warnsOf), index.html, style.css.
- Đã test t11 + hồi quy t4,t5,t6,t7,t9: không lỗi. Việc dở: chờ Thi thử in thật.
