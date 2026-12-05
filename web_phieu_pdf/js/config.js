/* ===== Cấu hình chung (sửa số ở đây, không cần sửa nơi khác) ===== */
var CONFIG = {
  version: 'v1.0',
  maxFileMB: 100,          // file PDF lớn hơn số này sẽ bị từ chối
  maxPages: 300,           // tổng số trang tối đa trong danh sách
  thumbWidth: 150,         // bề rộng hình nhỏ (px)
  zoomMin: 0.25,           // thu nhỏ tối thiểu (25%)
  zoomMax: 4,              // phóng to tối đa (400%)
  zoomStep: 1.25           // mỗi lần bấm + hoặc − nhân/chia số này
};
