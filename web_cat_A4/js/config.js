/* config.js - Cài đặt chung của web "Cắt A4". Sửa số ở đây, không sửa trong code khác. */
window.CatA4 = window.CatA4 || {};
window.CatA4.CONFIG = {
  VERSION: 'v1.1',
  APP_NAME: 'Cắt A4 - In trắng đen',

  // Khổ A4
  A4_W_MM: 210,
  A4_H_MM: 297,
  A4_WIDTH_INCH: 8.27,
  A4_RATIO: 210 / 297,          // rộng / cao = 0.707
  A4_TOLERANCE: 0.07,           // sai lệch cho phép khi so với tỉ lệ A4 (7%)

  // Dò trang: làm việc trên bản thu nhỏ rộng bao nhiêu điểm ảnh
  ANALYSIS_WIDTH: 600,

  detect: {
    brightMin: 244,             // độ sáng tối thiểu của giấy trắng (nền điện thoại = 231, giấy >= 250)
    rowMinSpanFrac: 0.20,       // dòng quét phải có giấy rộng ít nhất 20% bề ngang ảnh
    rowMinBrightFrac: 0.10,     // trong phạm vi giấy, ít nhất 10% điểm phải sáng (dòng chữ đậm đặc vẫn tính)
    gapTolFrac: 0.006,          // cho phép đứt vài dòng (đường kẻ đen) mà không tách trang
    shiftTolFrac: 0.03,         // mép trái/phải nhảy quá 3% bề ngang => sang trang/khối khác
    shiftPersist: 3,            // phải nhảy liên tiếp 3 dòng mới tính (tránh nhiễu)
    rectMinFrac: 0.90,          // 90% số dòng phải có mép thẳng thì mới coi là tờ chữ nhật
    chromeMaxRatio: 2.6,        // khối rộng/cao > 2.6 là thanh điện thoại, không phải trang
    minWidthFrac: 0.25,         // trang phải rộng ít nhất 25% ảnh
    quadFillMin: 0.85           // ảnh camera: độ đầy của hình 4 góc, thấp hơn thì "Cần xem lại"
  },

  // Độ rõ (mức tham khảo ban đầu, sẽ hiệu chỉnh bằng hình thật)
  quality: {
    dpiRed: 120,                // dưới số này = MỜ (đỏ)
    dpiYellow: 200,             // dưới số này = Tạm được (vàng), từ số này trở lên = Rõ (xanh)
    evalWidth: 1240,            // đo độ nét ở cỡ tối đa rộng 1240 điểm ảnh (A4 150dpi)
    sharpRed: 0,                // độ nét dưới số này thì hạ 1 bậc (0 = chưa dùng)
    edgeBandPx: 3,              // vùng sát mép để kiểm tra chữ bị cắt
    edgeDark: 110,              // điểm tối hơn mức này coi là chữ
    edgeMinCount: 4,            // ít nhất 4 dòng/cột có điểm tối sát mép mới cảnh báo
    edgeLineFrac: 0.08          // nét tối liền mạch dài hơn 8% chiều dài cạnh = đường viền/khung, không phải chữ
  },

  // Chỉnh trắng đen
  enhance: {
    defaults: { mode: 'balanced', bold: 0, clean: 50, sharpen: 0, color: 'keep', saver: false, trimEdge: false },
    lossWarnPct: 2,             // mất quá 2% chấm/nét nhỏ thì cảnh báo đỏ
    boldMaxWidth: 3200,         // kiểu "Chữ đậm" phóng gấp 2 nếu ảnh sau phóng không rộng quá số này
    boldMinSharpen: 40,         // kiểu "Chữ đậm" luôn làm nét nhẹ tối thiểu trước khi tách ngưỡng
    boldK0: 0.10, boldKRange: 0.30, boldKSaver: 0.38,
    edgeScan: 14,               // tìm viền đen trong 14 điểm sát mép
    edgeDark: 150, edgeLineFrac: 0.20   // nét tối liền dài >= 20% chiều dài cạnh mới coi là viền
  },

  THUMB_WIDTH: 150,
  RESULT_MAX_LONG: 1500,        // cỡ hình xem trước trang đã cắt
  CACHE_SOURCES: 3              // giữ tối đa 3 hình gốc trong bộ nhớ
};
