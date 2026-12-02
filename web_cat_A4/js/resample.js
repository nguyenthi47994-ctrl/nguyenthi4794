/* resample.js - Phóng to / thu nhỏ ảnh xám bằng Lanczos-3 (nội suy thuần, KHÔNG thêm nét mới).
 * Dùng khi dàn tờ in 300 dpi: nét chữ sắc hơn so với phóng của trình duyệt. */
(function () {
  var NS = window.CatA4 = window.CatA4 || {};

  function lanczos(t) {
    if (t === 0) return 1;
    if (t <= -3 || t >= 3) return 0;
    var pt = Math.PI * t;
    return 3 * Math.sin(pt) * Math.sin(pt / 3) / (pt * pt);
  }
  function weights(srcN, dstN) {
    var scale = srcN / dstN, f = Math.max(1, scale), sup = 3 * f, res = new Array(dstN);
    for (var i = 0; i < dstN; i++) {
      var c = (i + 0.5) * scale - 0.5, a = Math.floor(c - sup) + 1, b = Math.floor(c + sup), n = b - a + 1, w = new Float32Array(n), sum = 0;
      for (var k = 0; k < n; k++) { w[k] = lanczos((a + k - c) / f); sum += w[k]; }
      for (var k2 = 0; k2 < n; k2++) w[k2] /= sum;
      res[i] = { a: a, w: w };
    }
    return res;
  }
  /** src: Float32Array (xám 0-255) cỡ sw x sh. Trả về Float32Array cỡ dw x dh. */
  function resizeGray(src, sw, sh, dw, dh) {
    var wx = weights(sw, dw), wy = weights(sh, dh), tmp = new Float32Array(dw * sh), out = new Float32Array(dw * dh), x, y, k;
    for (y = 0; y < sh; y++) {
      var ro = y * sw, to = y * dw;
      for (x = 0; x < dw; x++) {
        var q = wx[x], acc = 0;
        for (k = 0; k < q.w.length; k++) { var xi = q.a + k; xi = xi < 0 ? 0 : (xi >= sw ? sw - 1 : xi); acc += q.w[k] * src[ro + xi]; }
        tmp[to + x] = acc;
      }
    }
    for (y = 0; y < dh; y++) {
      var q2 = wy[y], oo = y * dw;
      for (x = 0; x < dw; x++) {
        var acc2 = 0;
        for (k = 0; k < q2.w.length; k++) { var yi = q2.a + k; yi = yi < 0 ? 0 : (yi >= sh ? sh - 1 : yi); acc2 += q2.w[k] * tmp[yi * dw + x]; }
        out[oo + x] = acc2 < 0 ? 0 : (acc2 > 255 ? 255 : acc2);
      }
    }
    return out;
  }
  NS.Resample = { resizeGray: resizeGray };
})();
