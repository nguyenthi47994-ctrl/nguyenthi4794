/* ===== Cấu hình chung (sửa số ở đây, không cần sửa nơi khác) ===== */
var CONFIG = {
  version: 'v1.4',
  maxFileMB: 100,          // file PDF lớn hơn số này sẽ bị từ chối
  maxPages: 300,           // tổng số trang tối đa trong danh sách
  thumbWidth: 150,         // bề rộng hình nhỏ (px)
  zoomMin: 0.25,           // thu nhỏ tối thiểu (25%)
  zoomMax: 4,              // phóng to tối đa (400%)
  zoomStep: 1.25,          // mỗi lần bấm + hoặc − nhân/chia số này

  /* ----- Tờ in A4 ----- */
  print: {
    dpi: 300,              // độ mịn tờ in (điểm ảnh / inch)
    maxSidePx: 4400,       // giới hạn cạnh dài khi vẽ nguồn (tránh tràn bộ nhớ)
    margins: {             // các mức lề (mm). Máy in thường không in được sát mép dưới 4-5 mm
      hep:  { mm: 8,  label: 'Hẹp 8 mm' },
      vua:  { mm: 10, label: 'Vừa 10 mm' },
      rong: { mm: 15, label: 'Rộng 15 mm' }
    },
    defaultMargin: 'vua',
    bindMm: 10,            // chừa thêm lề TRÁI để bấm lỗ / đóng tập
    padMm: 2.5,            // chừa một chút trắng quanh vùng cắt cho thoáng
    maxScale: 1.6          // không phóng to quá mức này (giữ nét)
  },

  /* ----- Làm rõ trắng đen cho máy in đen trắng ----- */
  bw: {
    whitePoint: 235,       // nền giấy sáng hơn mức này thành trắng tinh (không tốn mực)
    bgMin: 100,            // nền ước lượng không thấp hơn mức này (tránh khuếch đại nhiễu)
    levels: {              // độ đậm: bp = mức tối được ép thành đen hẳn, gamma nhỏ = đậm hơn
      1: { bp: 50,  gamma: 1.15, label: 'Nhạt' },
      2: { bp: 70,  gamma: 1.0,  label: 'Hơi nhạt' },
      3: { bp: 90,  gamma: 0.85, label: 'Vừa' },
      4: { bp: 110, gamma: 0.7,  label: 'Đậm' },
      5: { bp: 130, gamma: 0.6,  label: 'Rất đậm' }
    },
    defaultLevel: 3,
    defaultThick: 0,
    thickLabels: ['Thường', 'Dày nhẹ', 'Dày vừa']
  },

  /* ----- Xem nhanh (toàn màn hình, lăn chuột chuyển phiếu) ----- */
  quick: {
    wheelStep: 80,         // lăn đủ số này (1 nấc chuột ≈ 100) thì chuyển 1 phiếu
    wheelLockMs: 140,      // nghỉ ngắn sau mỗi lần chuyển (tránh nhảy quá tay với bàn di chuột)
    keep: 2,               // giữ sẵn (xử lý trước) số phiếu mỗi bên phiếu đang xem
    maxUpscale: 2          // không phóng to quá mức này khi lấp đầy màn hình
  },

  /* ----- Phân tích tờ scan (cắt + nắn thẳng) ----- */
  analysis: {
    k: 0.4,                // phân tích trên ảnh thu nhỏ còn 40% cho nhanh
    blockPx: 6,            // chia ô 6x6 điểm để loại bụi li ti
    blockMin: 4,           // ô có ít hơn số điểm tối này bị coi là bụi
    textDrop: 55,          // điểm tối = nền trừ số này (bắt cả chữ ký xanh nhạt)
    strictDrop: 90,        // ngưỡng chặt hơn (chữ đậm, nét kẻ) dùng khi nắn thẳng và kiểm tra mất nét
    minThr: 90,
    edgeStrip: 0.006,      // luôn bỏ dải 0,6% sát mép giấy (~1,3 mm)
    edgeMinSpan: 0.4,      // viền đen mép giấy phải dài hơn 40% cạnh mới bị xóa
    edgeMaxThick: 0.08,    // viền dày hơn 8% trang thì không xóa (tránh xóa nhầm nội dung)
    edgeMaxArea: 0.2,
    edgeGrow: 3,           // nở thêm vài điểm quanh viền khi xóa
    angleMax: 4,           // chỉ nắn thẳng trong khoảng ±4 độ
    angleMin: 0.1,         // nghiêng ít hơn số này thì bỏ qua
    angleGain: 1.02,       // phải rõ hơn 2% so với không xoay mới tin
    qualWin: 600,          // đo độ nét trên vùng 600x600 điểm (300 dpi) nhiều chữ nhất
    sharpWarn: 0.60,       // độ nét thấp hơn mức này thì báo "có thể mờ" (scan tốt đo được 0,98; mờ vừa 0,46)
    contrastWarn: 140,     // chênh sáng giữa nền và mực thấp hơn mức này thì báo "chữ nhạt"
    strayWarn: 25          // số điểm đậm nằm ngoài vùng cắt để báo "kiểm tra"
  }
};
