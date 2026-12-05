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
- js/app.js – điều khiển chính
- lib/ – pdf.js (giữ nguyên, không sửa)

## Kế hoạch
- v1.1: cắt phần trắng thừa, nắn thẳng (nếu nghiêng), phóng to vừa A4 có lề đều, xem trước đúng tờ giấy.
- v1.2: làm rõ trắng đen (chữ đen đậm, nền trắng, kẻ rõ, chữ ký -> đen), nút chỉnh độ đậm, In / Lưu PDF.
- v1.3: hoàn thiện sau khi Thi in thử máy thật (ước tính 30% cần chỉnh độ đậm).

## Việc đang chờ
- Thi test v1.0 bằng PDF thật và báo kết quả (tiêu đề + log.txt + ảnh lỗi nếu có).
- Chưa thử Windows 7, chưa in máy giấy thật.
