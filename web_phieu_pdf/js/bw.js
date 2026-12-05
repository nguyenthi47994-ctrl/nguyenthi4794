/* ===== Làm rõ trắng đen cho máy in đen trắng =====
   Các bước (chỉ phép toán thuần, không đoán chữ):
   1. Lấy mức "đậm" nhất trong 3 màu (mực đỏ/xanh/xanh nhạt đều thành đậm).
   2. Chia cho độ sáng nền từng vùng -> nền giấy đều, bỏ bóng và ố vàng.
   3. Đường cong độ đậm: nền thành trắng tinh, nét chữ đen đậm.
   4. (tùy chọn) làm dày nét chữ mảnh. */
var Bw = (function () {
  'use strict';

  var CFG = CONFIG.bw;
  var SHIFT = 4, C = 1 << SHIFT;      // ô 16x16 điểm để ước lượng nền

  /* Bước 1 + 2: tạo ảnh xám đã làm phẳng nền. Chạy 1 lần cho mỗi tờ. */
  function prepare(canvas) {
    var w = canvas.width, h = canvas.height, n = w * h;
    var d = canvas.getContext('2d', { willReadFrequently: true }).getImageData(0, 0, w, h).data;
    var g = new Uint8Array(n), i, j, x, y;

    for (i = 0, j = 0; j < n; j++, i += 4) {
      var m = d[i], gg = d[i + 1], b = d[i + 2];
      if (gg < m) m = gg;
      if (b < m) m = b;
      g[j] = m;
    }

    var gw = Math.ceil(w / C), gh = Math.ceil(h / C);
    var sum = new Float64Array(gw * gh), cnt = new Float64Array(gw * gh);
    for (y = 0; y < h; y++) {
      var by = (y >> SHIFT) * gw, row = y * w;
      for (x = 0; x < w; x++) {
        var bi = by + (x >> SHIFT);
        sum[bi] += g[row + x]; cnt[bi]++;
      }
    }
    var mean = new Float32Array(gw * gh);
    for (i = 0; i < mean.length; i++) mean[i] = cnt[i] ? sum[i] / cnt[i] : 255;

    // nền = giá trị sáng nhất lân cận (bỏ qua chữ), rồi làm mượt
    var mx = new Float32Array(gw * gh), R = 2, yy, xx, v;
    for (y = 0; y < gh; y++) for (x = 0; x < gw; x++) {
      v = 0;
      for (yy = Math.max(0, y - R); yy <= Math.min(gh - 1, y + R); yy++)
        for (xx = Math.max(0, x - R); xx <= Math.min(gw - 1, x + R); xx++)
          if (mean[yy * gw + xx] > v) v = mean[yy * gw + xx];
      mx[y * gw + x] = v;
    }
    var bg = new Float32Array(gw * gh);
    for (y = 0; y < gh; y++) for (x = 0; x < gw; x++) {
      var s = 0, c = 0;
      for (yy = Math.max(0, y - 1); yy <= Math.min(gh - 1, y + 1); yy++)
        for (xx = Math.max(0, x - 1); xx <= Math.min(gw - 1, x + 1); xx++) { s += mx[yy * gw + xx]; c++; }
      bg[y * gw + x] = Math.max(CFG.bgMin, s / c);
    }

    // nội suy nền cho từng điểm ảnh rồi chia
    var x0 = new Int32Array(w), x1 = new Int32Array(w), xt = new Float32Array(w);
    for (x = 0; x < w; x++) {
      var fx = (x + 0.5) / C - 0.5;
      var a = Math.floor(fx); if (a < 0) a = 0; if (a > gw - 1) a = gw - 1;
      x0[x] = a; x1[x] = Math.min(a + 1, gw - 1);
      var t = fx - a; xt[x] = t < 0 ? 0 : (t > 1 ? 1 : t);
    }
    var norm = new Uint8Array(n);
    for (y = 0; y < h; y++) {
      var fy = (y + 0.5) / C - 0.5;
      var y0 = Math.floor(fy); if (y0 < 0) y0 = 0; if (y0 > gh - 1) y0 = gh - 1;
      var y1 = Math.min(y0 + 1, gh - 1);
      var ty = fy - y0; ty = ty < 0 ? 0 : (ty > 1 ? 1 : ty);
      var r0 = y0 * gw, r1 = y1 * gw, o = y * w;
      for (x = 0; x < w; x++) {
        var t0 = bg[r0 + x0[x]] + (bg[r0 + x1[x]] - bg[r0 + x0[x]]) * xt[x];
        var t1 = bg[r1 + x0[x]] + (bg[r1 + x1[x]] - bg[r1 + x0[x]]) * xt[x];
        var bgv = t0 + (t1 - t0) * ty;
        var q = g[o + x] * 255 / bgv;
        norm[o + x] = q > 255 ? 255 : q;
      }
    }
    return { w: w, h: h, norm: norm };
  }

  function thicken(src, w, h, mode) {
    var tmp = new Uint8Array(w * h), dst = new Uint8Array(w * h), x, y, i, a, l, r;
    for (y = 0; y < h; y++) for (x = 0; x < w; x++) {
      i = y * w + x; a = src[i];
      l = x > 0 ? src[i - 1] : a; r = x < w - 1 ? src[i + 1] : a;
      if (l < a) a = l; if (r < a) a = r;
      tmp[i] = a;
    }
    for (y = 0; y < h; y++) for (x = 0; x < w; x++) {
      i = y * w + x; a = tmp[i];
      l = y > 0 ? tmp[i - w] : a; r = y < h - 1 ? tmp[i + w] : a;
      if (l < a) a = l; if (r < a) a = r;
      dst[i] = mode === 1 ? ((src[i] + a) >> 1) : a;
    }
    return dst;
  }

  /* Bước 3 + 4: ra ảnh xám 8 bit. params = { level 1..5, thick 0..2 }, region tùy chọn {x,y,w,h} */
  function gray(p, params, rg) {
    var rx = rg ? rg.x : 0, ry = rg ? rg.y : 0, rw = rg ? rg.w : p.w, rh = rg ? rg.h : p.h;
    var L = CFG.levels[params.level] || CFG.levels[CFG.defaultLevel];
    var lut = new Uint8Array(256), v, t;
    for (v = 0; v < 256; v++) {
      t = (v - L.bp) / (CFG.whitePoint - L.bp);
      t = t < 0 ? 0 : (t > 1 ? 1 : t);
      lut[v] = Math.round(255 * Math.pow(t, L.gamma));
    }
    var out = new Uint8Array(rw * rh), x, y;
    for (y = 0; y < rh; y++) {
      var so = (ry + y) * p.w + rx, o = y * rw;
      for (x = 0; x < rw; x++) out[o + x] = lut[p.norm[so + x]];
    }
    if (params.thick > 0) out = thicken(out, rw, rh, params.thick);
    return out;
  }

  function toCanvas(g, w, h) {
    var c = document.createElement('canvas');
    c.width = w; c.height = h;
    var ctx = c.getContext('2d');
    var im = ctx.createImageData(w, h);
    var p32 = new Uint32Array(im.data.buffer);
    for (var i = 0, n = w * h; i < n; i++) { var v = g[i]; p32[i] = 0xFF000000 | (v << 16) | (v << 8) | v; }
    ctx.putImageData(im, 0, 0);
    return c;
  }

  return { prepare: prepare, gray: gray, toCanvas: toCanvas };
})();
