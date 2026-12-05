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
- js/app.js – điều khiển chính
- lib/ – pdf.js (giữ nguyên, không sửa)

## Kế hoạch
- v1.1: cắt phần trắng thừa, nắn thẳng (nếu nghiêng), phóng to vừa A4 có lề đều, xem trước đúng tờ giấy.
- v1.2: làm rõ trắng đen (chữ đen đậm, nền trắng, kẻ rõ, chữ ký -> đen), nút chỉnh độ đậm, In / Lưu PDF.
- v1.3: hoàn thiện sau khi Thi in thử máy thật (ước tính 30% cần chỉnh độ đậm).

## Lưu ý đo được
- Phiếu mẫu đã gần kín bề ngang giấy (chữ cách mép ~4 mm) nên "phóng to" chỉ ×0,96 (lề Vừa 10 mm) đến ×1,0 (lề Hẹp 8 mm).
  Lợi ích chính: thẳng, lề đều, sạch viền đen. Thu nhỏ nhẹ là để chừa lề máy in.
- Viền đen mép scan mẫu: phải và dưới, rất mỏng; đã xử lý. Chưa gặp scan có viền dày/nằm cách mép.
- Hình nhỏ ở danh sách vẫn là bản gốc (chưa xử lý) để nhanh.

## Việc đang chờ
- Thi test v1.0 + v1.1 bằng PDF thật và báo kết quả (tiêu đề + log.txt + ảnh lỗi nếu có).
- Chưa thử Windows 7, chưa in máy giấy thật.
