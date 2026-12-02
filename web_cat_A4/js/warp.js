/* warp.js - Cắt và làm thẳng trang (chỉ phép toán thuần: cắt + nội suy, không thêm nét mới). */
(function () {
  var NS = window.CatA4 = window.CatA4 || {};

  function dist(a, b) { var dx = a.x - b.x, dy = a.y - b.y; return Math.sqrt(dx * dx + dy * dy); }

  // quad = [TL, TR, BR, BL] theo toạ độ ảnh gốc
  function quadSize(q) {
    return {
      w: (dist(q[0], q[1]) + dist(q[3], q[2])) / 2,
      h: (dist(q[0], q[3]) + dist(q[1], q[2])) / 2
    };
  }
  function isAxisAligned(q, tol) {
    tol = tol === undefined ? 0.75 : tol;
    return Math.abs(q[0].y - q[1].y) <= tol && Math.abs(q[3].y - q[2].y) <= tol &&
      Math.abs(q[0].x - q[3].x) <= tol && Math.abs(q[1].x - q[2].x) <= tol;
  }
  function bounds(q) {
    var x0 = Infinity, y0 = Infinity, x1 = -Infinity, y1 = -Infinity;
    for (var i = 0; i < 4; i++) { x0 = Math.min(x0, q[i].x); y0 = Math.min(y0, q[i].y); x1 = Math.max(x1, q[i].x); y1 = Math.max(y1, q[i].y); }
    return { x0: x0, y0: y0, x1: x1, y1: y1 };
  }
  function cloneQuad(q) { return q.map(function (p) { return { x: p.x, y: p.y }; }); }

  function newCanvas(w, h) { var c = document.createElement('canvas'); c.width = Math.max(1, w); c.height = Math.max(1, h); return c; }

  // Ánh xạ hình vuông đơn vị (u,v) -> 4 góc (Heckbert)
  function homography(q) {
    var x0 = q[0].x, y0 = q[0].y, x1 = q[1].x, y1 = q[1].y, x2 = q[2].x, y2 = q[2].y, x3 = q[3].x, y3 = q[3].y;
    var sx = x0 - x1 + x2 - x3, sy = y0 - y1 + y2 - y3;
    var a, b, c, d, e, f, g, h;
    if (Math.abs(sx) < 1e-9 && Math.abs(sy) < 1e-9) {
      a = x1 - x0; b = x3 - x0; c = x0; d = y1 - y0; e = y3 - y0; f = y0; g = 0; h = 0;
    } else {
      var dx1 = x1 - x2, dx2 = x3 - x2, dy1 = y1 - y2, dy2 = y3 - y2;
      var det = dx1 * dy2 - dx2 * dy1;
      g = (sx * dy2 - dx2 * sy) / det;
      h = (dx1 * sy - sx * dy1) / det;
      a = x1 - x0 + g * x1; b = x3 - x0 + h * x3; c = x0;
      d = y1 - y0 + g * y1; e = y3 - y0 + h * y3; f = y0;
    }
    return { a: a, b: b, c: c, d: d, e: e, f: f, g: g, h: h };
  }

  /**
   * Vẽ trang đã cắt ra canvas.
   * opts.maxW / opts.maxLong: giới hạn cỡ (nếu không đặt = giữ nguyên cỡ gốc).
   * Trả về canvas. Không bao giờ phóng to ở bước xem trước.
   */
  function render(src, quad, opts) {
    opts = opts || {};
    var size = quadSize(quad), aligned = isAxisAligned(quad), ax0 = 0, ay0 = 0;
    if (aligned) {   // cắt thẳng: bám đúng ranh giới điểm ảnh để KHÔNG bị nhòe do lệch nửa điểm
      var bb = bounds(quad); ax0 = Math.round(bb.x0); ay0 = Math.round(bb.y0);
      size = { w: Math.max(1, Math.round(bb.x1) - ax0), h: Math.max(1, Math.round(bb.y1) - ay0) };
    }
    var outW = Math.max(1, Math.round(size.w)), outH = Math.max(1, Math.round(size.h));
    var scale = 1;
    if (opts.maxW && outW > opts.maxW) scale = Math.min(scale, opts.maxW / outW);
    if (opts.maxLong && Math.max(outW, outH) > opts.maxLong) scale = Math.min(scale, opts.maxLong / Math.max(outW, outH));
    if (opts.scaleUp && opts.scaleUp > 1) scale = opts.scaleUp;
    if (opts.scale) scale = opts.scale;
    var w = Math.max(1, Math.round(outW * scale)), h = Math.max(1, Math.round(outH * scale));
    var out = newCanvas(w, h);
    var ctx = out.getContext('2d');
    ctx.fillStyle = '#fff'; ctx.fillRect(0, 0, w, h);

    if (aligned) {
      ctx.imageSmoothingEnabled = true; ctx.imageSmoothingQuality = 'high';
      ctx.drawImage(src, ax0, ay0, outW, outH, 0, 0, w, h);
      return out;
    }
    return perspective(src, quad, out, w, h);
  }

  function perspective(src, quad, out, w, h) {
    var bx = bounds(quad);
    var rx0 = Math.max(0, Math.floor(bx.x0) - 2), ry0 = Math.max(0, Math.floor(bx.y0) - 2);
    var rx1 = Math.min(src.width, Math.ceil(bx.x1) + 2), ry1 = Math.min(src.height, Math.ceil(bx.y1) + 2);
    var rw = rx1 - rx0, rh = ry1 - ry0;
    var tmp = newCanvas(rw, rh);
    var tctx = tmp.getContext('2d', { willReadFrequently: true });
    tctx.drawImage(src, rx0, ry0, rw, rh, 0, 0, rw, rh);
    var sd = tctx.getImageData(0, 0, rw, rh).data;

    var H = homography(quad);
    var octx = out.getContext('2d');
    var od = octx.createImageData(w, h);
    var o = od.data;
    var a = H.a, b = H.b, c = H.c, d = H.d, e = H.e, f = H.f, g = H.g, hh = H.h;
    for (var y = 0; y < h; y++) {
      var v = (y + 0.5) / h;
      for (var x = 0; x < w; x++) {
        var u = (x + 0.5) / w;
        var den = g * u + hh * v + 1;
        var sx = (a * u + b * v + c) / den - rx0 - 0.5;
        var sy = (d * u + e * v + f) / den - ry0 - 0.5;
        var oi = (y * w + x) * 4;
        if (sx < 0) sx = 0; else if (sx > rw - 1) sx = rw - 1;
        if (sy < 0) sy = 0; else if (sy > rh - 1) sy = rh - 1;
        var ix = sx | 0, iy = sy | 0, fx = sx - ix, fy = sy - iy;
        var ix1 = ix + 1 < rw ? ix + 1 : ix, iy1 = iy + 1 < rh ? iy + 1 : iy;
        var p00 = (iy * rw + ix) * 4, p10 = (iy * rw + ix1) * 4, p01 = (iy1 * rw + ix) * 4, p11 = (iy1 * rw + ix1) * 4;
        var w00 = (1 - fx) * (1 - fy), w10 = fx * (1 - fy), w01 = (1 - fx) * fy, w11 = fx * fy;
        o[oi] = sd[p00] * w00 + sd[p10] * w10 + sd[p01] * w01 + sd[p11] * w11;
        o[oi + 1] = sd[p00 + 1] * w00 + sd[p10 + 1] * w10 + sd[p01 + 1] * w01 + sd[p11 + 1] * w11;
        o[oi + 2] = sd[p00 + 2] * w00 + sd[p10 + 2] * w10 + sd[p01 + 2] * w01 + sd[p11 + 2] * w11;
        o[oi + 3] = 255;
      }
    }
    octx.putImageData(od, 0, 0);
    return out;
  }

  /** Xoay canvas theo bội số 90 độ (chiều kim đồng hồ). Không đổi điểm ảnh nào, chỉ đổi chỗ. */
  function rotate(cv, deg) {
    deg = ((deg % 360) + 360) % 360;
    if (!deg) return cv;
    var swap = deg === 90 || deg === 270;
    var out = newCanvas(swap ? cv.height : cv.width, swap ? cv.width : cv.height), ctx = out.getContext('2d');
    ctx.translate(out.width / 2, out.height / 2); ctx.rotate(deg * Math.PI / 180);
    ctx.drawImage(cv, -cv.width / 2, -cv.height / 2);
    return out;
  }

  NS.Warp = { rotate: rotate, quadSize: quadSize, isAxisAligned: isAxisAligned, bounds: bounds, cloneQuad: cloneQuad, render: render, newCanvas: newCanvas, homography: homography };
})();
