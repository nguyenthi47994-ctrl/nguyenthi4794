/* refine.js - Làm chuẩn 4 cạnh của trang đã tự tìm: bám đúng mép giấy ở độ phân giải gốc (không phải bản thu nhỏ),
 * bỏ phần nền xám và vệt đen/bóng DÀI sát mép (bóng trang của app xem PDF).
 * AN TOÀN CHO CHỮ: cạnh chỉ dịch vào trong tối đa 14 điểm, dừng ở cột/dòng giấy trắng sạch đầu tiên.
 * Nếu cột/dòng phải bỏ qua có dạng CHỮ (các đoạn tối ngắn) thì KHÔNG dịch cạnh đó, giữ nguyên. */
(function () {
  var NS = window.CatA4 = window.CatA4 || {};
  var OUT = 3, IN = 14, FRAC = 0.90, DARK = 170, LINE_FRAC = 0.04;

  function region(src, rx, ry, rw, rh) {
    var c = NS.Warp.newCanvas(rw, rh), ctx = c.getContext('2d', { willReadFrequently: true });
    ctx.drawImage(src, rx, ry, rw, rh, 0, 0, rw, rh);
    var d = ctx.getImageData(0, 0, rw, rh).data, g = new Uint8Array(rw * rh);
    for (var i = 0, j = 0; i < g.length; i++, j += 4) g[i] = (d[j] * 77 + d[j + 1] * 150 + d[j + 2] * 29) >> 8;
    return g;
  }

  function edges(src, quad) {
    var none = { quad: quad, delta: null };
    if (!NS.Warp.isAxisAligned(quad)) return none;
    var b = NS.Warp.bounds(quad), W = src.width, H = src.height;
    var x0 = Math.round(b.x0), x1 = Math.round(b.x1), y0 = Math.round(b.y0), y1 = Math.round(b.y1);
    var M = Math.max(OUT, 0) + 3, rx0 = Math.max(0, x0 - M), ry0 = Math.max(0, y0 - M), rx1 = Math.min(W, x1 + M), ry1 = Math.min(H, y1 + M);
    var rw = rx1 - rx0, rh = ry1 - ry0;
    if (rw < 60 || rh < 60) return none;
    var g = region(src, rx0, ry0, rw, rh);
    var cx = x0 - rx0, cy = y0 - ry0, bw = x1 - x0, bh = y1 - y0, samp = [];
    for (var yy = cy + bh * 0.2; yy < cy + bh * 0.8; yy += 9) for (var xx = cx + bw * 0.2; xx < cx + bw * 0.8; xx += 9) samp.push(g[(yy | 0) * rw + (xx | 0)]);
    samp.sort(function (a, c) { return a - c; });
    var paper = samp[samp.length >> 1] || 0;
    if (paper < 200) return none;
    var T = Math.min(244, paper - 6);

    var ya = Math.max(0, Math.round(cy + bh * 0.03)), yb = Math.min(rh, Math.round(cy + bh * 0.97));
    var xa = Math.max(0, Math.round(cx + bw * 0.03)), xb = Math.min(rw, Math.round(cx + bw * 0.97));

    // thống kê 1 cột (hoặc 1 dòng): tỉ lệ điểm sáng + đoạn tối liền dài nhất
    function stat(isCol, idx) {
      var from = isCol ? ya : xa, to = isCol ? yb : xb, n = 0, best = 0, run = 0, gap = 0;
      for (var k = from; k < to; k++) {
        var v = isCol ? g[k * rw + idx] : g[idx * rw + k];
        if (v >= T) n++;
        if (v < DARK) { run += 1 + gap; gap = 0; if (run > best) best = run; }
        else if (run > 0) { gap++; if (gap > 3) { run = 0; gap = 0; } }
      }
      return { bright: n / (to - from), line: best / (to - from) };
    }
    function inRange(isCol, i) { return isCol ? (i >= 0 && i < rw) : (i >= 0 && i < rh); }
    function clean(isCol, i) { if (!inRange(isCol, i)) return false; var s = stat(isCol, i); return s.bright >= FRAC && s.line < LINE_FRAC; }
    // đi từ ngoài vào trong theo bước dir (+1/-1) từ vị trí start; trả về vị trí cạnh mới, hoặc null nếu gặp CHỮ / không tìm thấy
    function scan(isCol, start, dir, limit) {
      var lastLine = -99;
      for (var i = start, steps = 0; steps <= limit; i += dir, steps++) {
        if (!inRange(isCol, i)) { if (steps === 0) continue; return null; }
        // cột/dòng i là giấy sạch (và 2 cái kế tiếp trong cũng sạch)?
        if (clean(isCol, i) && clean(isCol, i + dir) && clean(isCol, i + 2 * dir)) return i;
        var s = stat(isCol, i);
        if (s.bright < 0.3 || s.line >= LINE_FRAC) { lastLine = steps; continue; }   // nền xám hoặc nét dài liền
        if (s.bright >= 0.75 && steps - lastLine <= 4) continue;                        // viền mờ ngay sát nét dài (răng cưa của bóng)
        return null;                                                                   // có thể là chữ: dừng, không dịch cạnh này
      }
      return null;
    }
    var nx0 = x0, nx1 = x1, ny0 = y0, ny1 = y1, r;
    r = scan(true, Math.max(0, cx - OUT), 1, IN + OUT); if (r !== null) nx0 = rx0 + r;
    r = scan(true, Math.min(rw, x1 - rx0 + OUT) - 1, -1, IN + OUT); if (r !== null) nx1 = rx0 + r + 1;
    r = scan(false, Math.max(0, cy - OUT), 1, IN + OUT); if (r !== null) ny0 = ry0 + r;
    r = scan(false, Math.min(rh, y1 - ry0 + OUT) - 1, -1, IN + OUT); if (r !== null) ny1 = ry0 + r + 1;

    nx0 = Math.max(0, nx0); ny0 = Math.max(0, ny0); nx1 = Math.min(W, nx1); ny1 = Math.min(H, ny1);
    if (nx1 - nx0 < bw * 0.5 || ny1 - ny0 < bh * 0.5) return none;
    return { quad: [{ x: nx0, y: ny0 }, { x: nx1, y: ny0 }, { x: nx1, y: ny1 }, { x: nx0, y: ny1 }], delta: { l: nx0 - x0, r: x1 - nx1, t: ny0 - y0, b: y1 - ny1 } };
  }
  NS.Refine = { edges: edges };
})();
