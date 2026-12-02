/* quality.js - Chấm "Độ rõ" của trang (độ phân giải quy ra A4 + độ nét) và kiểm tra chữ sát mép. */
(function () {
  var NS = window.CatA4 = window.CatA4 || {};

  function toGray(cv) {
    var w = cv.width, h = cv.height;
    var ctx = cv.getContext('2d', { willReadFrequently: true });
    var d = ctx.getImageData(0, 0, w, h).data;
    var g = new Uint8Array(w * h);
    for (var i = 0, j = 0; i < g.length; i++, j += 4) g[i] = (d[j] * 77 + d[j + 1] * 150 + d[j + 2] * 29) >> 8;
    return { g: g, w: w, h: h };
  }

  /** Đo độ nét (phương sai Laplacian trên vùng có chữ) và chữ sát mép. cv = trang đã cắt (đã giới hạn cỡ). */
  function analyze(cv) {
    var C = NS.CONFIG.quality;
    var gr = toGray(cv), g = gr.g, w = gr.w, h = gr.h;
    var B = 24, n = 0, sum = 0, sumsq = 0, textBlocks = 0, totalBlocks = 0;
    for (var by = 1; by + B < h - 1; by += B) {
      for (var bx = 1; bx + B < w - 1; bx += B) {
        totalBlocks++;
        var mn = 255, mx = 0;
        for (var y = by; y < by + B; y++) {
          var o = y * w + bx;
          for (var x = 0; x < B; x++) { var v = g[o + x]; if (v < mn) mn = v; if (v > mx) mx = v; }
        }
        if (mx - mn >= 90 && mn < 120) {
          textBlocks++;
          for (var y2 = by; y2 < by + B; y2++) {
            var o2 = y2 * w + bx;
            for (var x2 = 0; x2 < B; x2++) {
              var p = o2 + x2;
              var lap = 4 * g[p] - g[p - 1] - g[p + 1] - g[p - w] - g[p + w];
              sum += lap; sumsq += lap * lap; n++;
            }
          }
        }
      }
    }
    var sharp = 0;
    if (n > 0) { var mean = sum / n; sharp = sumsq / n - mean * mean; }

    // Chữ sát mép: dòng/cột nào có điểm tối trong dải 3 điểm ảnh sát mép.
    // Nét tối DÀI liền mạch (viền trang, bóng trang, khung bảng) không phải chữ bị cắt nên bỏ qua;
    // chữ bị cắt thì chỉ để lại các đoạn ngắn.
    var band = Math.min(Math.max(2, C.edgeBandPx), Math.floor(Math.min(w, h) / 4));
    // Bỏ qua 12 điểm ở mỗi góc (viền bóng của trang hay chạy qua góc), nối các đoạn tối cách nhau rất gần.
    var CORNER = 12;
    function darkCount(lines, get) {
      var lo = Math.min(Math.max(CORNER, Math.round(lines * 0.03)), lines >> 2), hi = lines - lo;
      var longRun = Math.max(8, Math.round(lines * C.edgeLineFrac)), mergeGap = Math.max(6, Math.round(lines * 0.004));
      var runs = [], start = -1, last = -1;
      for (var a = lo; a < hi; a++) {
        var dark = false;
        for (var i = 0; i < band; i++) { if (get(a, i) < C.edgeDark) { dark = true; break; } }
        if (dark) { if (start < 0) start = a; else if (a - last > mergeGap + 1) { runs.push([start, last]); start = a; } last = a; }
      }
      if (start >= 0) runs.push([start, last]);
      var n = 0;
      for (var r = 0; r < runs.length; r++) { var len = runs[r][1] - runs[r][0] + 1; if (len < longRun) n += len; }
      return n >= C.edgeMinCount ? n : 0;
    }
    var cnt = {
      top: darkCount(w, function (x, i) { return g[i * w + x]; }),
      bottom: darkCount(w, function (x, i) { return g[(h - 1 - i) * w + x]; }),
      left: darkCount(h, function (y, i) { return g[y * w + i]; }),
      right: darkCount(h, function (y, i) { return g[y * w + (w - 1 - i)]; })
    };
    var edges = [];
    if (cnt.top) edges.push('trên');
    if (cnt.bottom) edges.push('dưới');
    if (cnt.left) edges.push('trái');
    if (cnt.right) edges.push('phải');
    return { sharp: sharp, textBlocks: textBlocks, totalBlocks: totalBlocks, edges: edges, edgeCounts: cnt };
  }

  var ORDER = ['red', 'yellow', 'green'];
  function level(dpi, sharp) {
    var C = NS.CONFIG.quality;
    var lv = dpi < C.dpiRed ? 'red' : (dpi < C.dpiYellow ? 'yellow' : 'green');
    if (C.sharpRed > 0 && sharp < C.sharpRed) lv = ORDER[Math.max(0, ORDER.indexOf(lv) - 1)];
    return lv;
  }
  var LABEL = { green: 'Rõ', yellow: 'Tạm được', red: 'MỜ' };
  var LONG = {
    green: 'Rõ',
    yellow: 'Tạm được, chữ nhỏ có thể khó đọc',
    red: 'MỜ - có thể không đọc được số nhỏ'
  };

  NS.Quality = { analyze: analyze, level: level, LABEL: LABEL, LONG: LONG };
})();
