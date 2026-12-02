/* enhance.js - Chỉnh trắng đen cho trang đã cắt.
 * QUY TẮC VÀNG: chỉ dùng phép toán "thuần" KHÔNG thêm nét mới:
 *   chuyển xám, chia nền (xóa bóng), kéo mức sáng/tối, gamma, phóng to nội suy, làm nét nhẹ có giới hạn,
 *   tách ngưỡng theo vùng (Sauvola, chỉ ở kiểu "Chữ đậm"), giãn nét 1 điểm (chỉ khi Thi chọn đậm nhiều).
 * KHÔNG: OCR, AI phóng to, vá ảnh, đổi font.
 * Sau khi xử lý luôn có KIỂM TRA MẤT NÉT: đếm chấm/nét nhỏ của ảnh gốc, xem còn thấy ở ảnh sau không.
 */
(function () {
  var NS = window.CatA4 = window.CatA4 || {};
  var E = {};

  function clamp(v, a, b) { return v < a ? a : (v > b ? b : v); }

  // ------------------------------------------------------------ chuyển xám
  // color: 'keep' = xám bình thường; 'dark' = mực màu (đỏ, xanh) kéo thành đen hơn.
  function toGray(cv, color) {
    var w = cv.width, h = cv.height;
    var d = cv.getContext('2d', { willReadFrequently: true }).getImageData(0, 0, w, h).data;
    var g = new Float32Array(w * h);
    for (var i = 0, j = 0; i < g.length; i++, j += 4) {
      var r = d[j], gg = d[j + 1], b = d[j + 2];
      var lum = 0.299 * r + 0.587 * gg + 0.114 * b;
      if (color === 'dark' && lum < 215) {
        var mx = r > gg ? (r > b ? r : b) : (gg > b ? gg : b);
        var mn = r < gg ? (r < b ? r : b) : (gg < b ? gg : b);
        var ch = mx - mn;
        if (ch > 25) { var t = ch >= 60 ? 1 : (ch - 25) / 35; lum *= (1 - 0.6 * t); }
      }
      g[i] = lum;
    }
    return { g: g, w: w, h: h };
  }

  // ------------------------------------------------------------ ước lượng nền (để xóa bóng)
  function boxBlurSep(src, w, h, r, out) {
    var tmp = new Float32Array(w * h), x, y, k, acc, cnt;
    for (y = 0; y < h; y++) {
      acc = 0; cnt = 0; var o = y * w;
      for (k = 0; k <= Math.min(r, w - 1); k++) { acc += src[o + k]; cnt++; }
      for (x = 0; x < w; x++) {
        tmp[o + x] = acc / cnt;
        var add = x + r + 1, sub = x - r;
        if (add < w) { acc += src[o + add]; cnt++; }
        if (sub >= 0) { acc -= src[o + sub]; cnt--; }
      }
    }
    for (x = 0; x < w; x++) {
      acc = 0; cnt = 0;
      for (k = 0; k <= Math.min(r, h - 1); k++) { acc += tmp[k * w + x]; cnt++; }
      for (y = 0; y < h; y++) {
        out[y * w + x] = acc / cnt;
        var add2 = y + r + 1, sub2 = y - r;
        if (add2 < h) { acc += tmp[add2 * w + x]; cnt++; }
        if (sub2 >= 0) { acc -= tmp[sub2 * w + x]; cnt--; }
      }
    }
    return out;
  }
  function maxFilterSep(src, w, h, r) {
    var tmp = new Float32Array(w * h), out = new Float32Array(w * h), x, y, k;
    for (y = 0; y < h; y++) for (x = 0; x < w; x++) {
      var m = 0, a = Math.max(0, x - r), b = Math.min(w - 1, x + r);
      for (k = a; k <= b; k++) { var v = src[y * w + k]; if (v > m) m = v; }
      tmp[y * w + x] = m;
    }
    for (y = 0; y < h; y++) for (x = 0; x < w; x++) {
      var m2 = 0, a2 = Math.max(0, y - r), b2 = Math.min(h - 1, y + r);
      for (k = a2; k <= b2; k++) { var v2 = tmp[k * w + x]; if (v2 > m2) m2 = v2; }
      out[y * w + x] = m2;
    }
    return out;
  }
  /** Bản đồ độ sáng của nền giấy (đã loại chữ), cùng cỡ ảnh. Giới hạn: nền không được tối hơn 78% mức giấy chung. */
  function backgroundMap(g, w, h) {
    var maxd = Math.max(w, h), sc = Math.min(1, 480 / maxd);
    var sw = Math.max(8, Math.round(w * sc)), sh = Math.max(8, Math.round(h * sc));
    var small = new Float32Array(sw * sh), x, y, i;
    for (y = 0; y < sh; y++) {
      var y0 = Math.floor(y * h / sh), y1 = Math.max(y0 + 1, Math.floor((y + 1) * h / sh));
      for (x = 0; x < sw; x++) {
        var x0 = Math.floor(x * w / sw), x1 = Math.max(x0 + 1, Math.floor((x + 1) * w / sw));
        var acc = 0, n = 0, stepY = Math.max(1, (y1 - y0) >> 2), stepX = Math.max(1, (x1 - x0) >> 2);
        for (var yy = y0; yy < y1; yy += stepY) for (var xx = x0; xx < x1; xx += stepX) { acc += g[yy * w + xx]; n++; }
        small[y * sw + x] = acc / n;
      }
    }
    var r = Math.max(3, Math.round(sw * 0.03));
    var mx = maxFilterSep(small, sw, sh, r);
    var bl = new Float32Array(sw * sh); boxBlurSep(mx, sw, sh, r, bl);
    var sorted = Array.prototype.slice.call(bl).sort(function (a, b) { return a - b; });
    var paper = sorted[Math.floor(sorted.length * 0.9)];
    var floorV = Math.max(30, 0.78 * paper);
    var out = new Float32Array(w * h);
    for (y = 0; y < h; y++) {
      var fy = (y + 0.5) * sh / h - 0.5, y0b = clamp(Math.floor(fy), 0, sh - 1), y1b = Math.min(sh - 1, y0b + 1), ty = clamp(fy - y0b, 0, 1);
      for (x = 0; x < w; x++) {
        var fx = (x + 0.5) * sw / w - 0.5, x0b = clamp(Math.floor(fx), 0, sw - 1), x1b = Math.min(sw - 1, x0b + 1), tx = clamp(fx - x0b, 0, 1);
        var v = (bl[y0b * sw + x0b] * (1 - tx) + bl[y0b * sw + x1b] * tx) * (1 - ty) + (bl[y1b * sw + x0b] * (1 - tx) + bl[y1b * sw + x1b] * tx) * ty;
        out[y * w + x] = v < floorV ? floorV : v;
      }
    }
    return out;
  }
  function divideBy(g, bg) {
    var n = new Float32Array(g.length);
    for (var i = 0; i < g.length; i++) { var v = g[i] / bg[i] * 255; n[i] = v > 255 ? 255 : v; }
    return n;
  }

  // ------------------------------------------------------------ kéo mức sáng/tối + gamma
  function gammaOf(b) { return b >= 0 ? 1 + 0.18 * b : 1 / (1 + 0.18 * (-b)); }
  function levels(n, bp, wp, gamma) {
    var lut = new Float32Array(256), i;
    for (i = 0; i < 256; i++) {
      var t = (i - bp) / (wp - bp); t = t < 0 ? 0 : (t > 1 ? 1 : t);
      lut[i] = Math.pow(t, gamma) * 255;
    }
    var out = new Float32Array(n.length);
    for (i = 0; i < n.length; i++) {
      var v = n[i], f = v | 0, fr = v - f, a = lut[f > 255 ? 255 : f], b = lut[f >= 255 ? 255 : f + 1];
      out[i] = a + (b - a) * fr;
    }
    return out;
  }
  function percentileOf(arr, p) {
    var hist = new Int32Array(256), i;
    for (i = 0; i < arr.length; i++) { var v = arr[i]; hist[v < 0 ? 0 : (v > 255 ? 255 : v | 0)]++; }
    var target = arr.length * p, acc = 0;
    for (i = 0; i < 256; i++) { acc += hist[i]; if (acc >= target) return i; }
    return 255;
  }

  // ------------------------------------------------------------ làm nét nhẹ CÓ GIỚI HẠN
  // Kết quả luôn nằm trong khoảng [nhỏ nhất, lớn nhất] của 9 điểm lân cận => không tạo viền sáng/tối mới.
  function unsharpLimited(y, w, h, amount) {
    if (amount <= 0) return y;
    var bl = new Float32Array(w * h);
    boxBlurSep(y, w, h, 1, bl);
    var tmin = new Float32Array(w * h), tmax = new Float32Array(w * h), out = new Float32Array(w * h), i, x, yy;
    for (yy = 0; yy < h; yy++) for (x = 0; x < w; x++) {
      var mn = 255, mx = 0;
      for (var dx = -1; dx <= 1; dx++) { var xx = x + dx; if (xx < 0 || xx >= w) continue; var v = y[yy * w + xx]; if (v < mn) mn = v; if (v > mx) mx = v; }
      tmin[yy * w + x] = mn; tmax[yy * w + x] = mx;
    }
    for (yy = 0; yy < h; yy++) for (x = 0; x < w; x++) {
      var mn2 = 255, mx2 = 0;
      for (var dy = -1; dy <= 1; dy++) { var y2 = yy + dy; if (y2 < 0 || y2 >= h) continue; var a = tmin[y2 * w + x], b = tmax[y2 * w + x]; if (a < mn2) mn2 = a; if (b > mx2) mx2 = b; }
      i = yy * w + x;
      var s = y[i] + amount * (y[i] - bl[i]);
      out[i] = s < mn2 ? mn2 : (s > mx2 ? mx2 : s);
    }
    return out;
  }

  // ------------------------------------------------------------ tách ngưỡng theo vùng (Sauvola)
  function sauvola(y, w, h, win, k) {
    var r = Math.max(2, win >> 1), sq = new Float32Array(w * h), i;
    for (i = 0; i < y.length; i++) sq[i] = y[i] * y[i];
    var m = new Float32Array(w * h), m2 = new Float32Array(w * h);
    boxBlurSep(y, w, h, r, m); boxBlurSep(sq, w, h, r, m2);
    var out = new Uint8Array(w * h);
    for (i = 0; i < out.length; i++) {
      var sd = Math.sqrt(Math.max(0, m2[i] - m[i] * m[i]));
      var T = m[i] * (1 + k * (sd / 128 - 1));
      out[i] = y[i] > T ? 255 : 0;
    }
    return out;
  }
  function dilateInk(bin, w, h, passes) {
    var cur = bin;
    for (var p = 0; p < passes; p++) {
      var out = new Uint8Array(cur.length);
      for (var y = 0; y < h; y++) for (var x = 0; x < w; x++) {
        var i = y * w + x, v = cur[i];
        if (v !== 0) {
          if ((x > 0 && cur[i - 1] === 0) || (x < w - 1 && cur[i + 1] === 0) || (y > 0 && cur[i - w] === 0) || (y < h - 1 && cur[i + w] === 0)) v = 0;
        }
        out[i] = v;
      }
      cur = out;
    }
    return cur;
  }

  // ------------------------------------------------------------ KIỂM TRA MẤT NÉT
  // Đếm "chấm/nét nhỏ" (thành phần liên thông nhỏ) tối rõ của ảnh gốc (đã chia nền);
  // chấm nào mà ảnh sau xử lý không còn điểm tối ở đúng chỗ đó = mất.
  var INK = 128, PRESERVED = 150;
  function lossCheck(nKeep, w, h, proc, pw, ph) {
    var f = w / 1240, S = Math.max(14, Math.round(45 * f * f));
    var label = new Int32Array(w * h), stack = new Int32Array(w * h);
    var sx = pw / w, sy = ph / h;
    var smallN = 0, lostN = 0, boxes = [], cur = 0;
    for (var s = 0; s < label.length; s++) {
      if (label[s] || nKeep[s] >= INK) continue;
      cur++;
      var sp = 0, area = 0, minx = w, miny = h, maxx = 0, maxy = 0, keep = true, preserved = false;
      stack[sp++] = s; label[s] = cur;
      var members = [];
      while (sp) {
        var p = stack[--sp]; area++;
        var px = p % w, py = (p - px) / w;
        if (area <= S) members.push(p);
        if (px < minx) minx = px; if (px > maxx) maxx = px; if (py < miny) miny = py; if (py > maxy) maxy = py;
        for (var dy = -1; dy <= 1; dy++) {
          var ny = py + dy; if (ny < 0 || ny >= h) continue;
          for (var dx = -1; dx <= 1; dx++) {
            if (!dx && !dy) continue;
            var nx = px + dx; if (nx < 0 || nx >= w) continue;
            var q = ny * w + nx;
            if (!label[q] && nKeep[q] < INK) { label[q] = cur; stack[sp++] = q; }
          }
        }
      }
      if (area < 2 || area > S) continue;      // chỉ xét chấm/nét NHỎ (dấu chấm, dấu phẩy, dấu thanh...)
      smallN++;
      for (var m = 0; m < members.length && !preserved; m++) {
        var mp = members[m], mx = mp % w, my = (mp - mx) / w;
        var qx0 = Math.floor(mx * sx), qx1 = Math.max(qx0, Math.ceil((mx + 1) * sx) - 1);
        var qy0 = Math.floor(my * sy), qy1 = Math.max(qy0, Math.ceil((my + 1) * sy) - 1);
        for (var yy = qy0; yy <= qy1 && !preserved; yy++) for (var xx = qx0; xx <= qx1; xx++) {
          if (proc[Math.min(ph - 1, yy) * pw + Math.min(pw - 1, xx)] < PRESERVED) { preserved = true; break; }
        }
      }
      if (!preserved) { lostN++; if (boxes.length < 600) boxes.push({ x: minx, y: miny, w: maxx - minx + 1, h: maxy - miny + 1 }); }
    }
    var pct = smallN ? lostN / smallN * 100 : 0;
    return { smallN: smallN, lostN: lostN, pct: pct, flag: pct > NS.CONFIG.enhance.lossWarnPct, boxes: boxes, smallArea: S };
  }

  // ------------------------------------------------------------ viền đen sát mép (bóng trang)
  function detectEdgeLines(cv) {
    var gr = toGray(cv, 'keep'), g = gr.g, w = gr.w, h = gr.h, C = NS.CONFIG.enhance;
    var R = Math.min(C.edgeScan, (Math.min(w, h) >> 3));
    function scan(count, len, get) {
      var lo = Math.min(12, len >> 2), hi = len - lo, n = 0, gapMax = Math.max(6, Math.round(len * 0.004));
      for (var i = 0; i < R; i++) {
        var best = 0, run = 0, gap = 0;
        for (var a = lo; a < hi; a++) {
          if (get(a, i) < C.edgeDark) { run += 1 + gap; gap = 0; if (run > best) best = run; }
          else if (run > 0) { gap++; if (gap > gapMax) { run = 0; gap = 0; } }
        }
        if (best >= (hi - lo) * C.edgeLineFrac) n = i + 1; else break;
      }
      return n > 0 ? Math.min(R, n + 1) : 0;
    }
    return {
      l: scan(R, h, function (y, i) { return g[y * w + i]; }),
      r: scan(R, h, function (y, i) { return g[y * w + (w - 1 - i)]; }),
      t: scan(R, w, function (x, i) { return g[i * w + x]; }),
      b: scan(R, w, function (x, i) { return g[(h - 1 - i) * w + x]; })
    };
  }
  function trimCanvas(cv, t) {
    var w = cv.width - t.l - t.r, h = cv.height - t.t - t.b;
    if (w < 50 || h < 50 || (!t.l && !t.r && !t.t && !t.b)) return cv;
    var out = NS.Warp.newCanvas(w, h);
    out.getContext('2d').drawImage(cv, t.l, t.t, w, h, 0, 0, w, h);
    return out;
  }

  // ------------------------------------------------------------ chạy toàn bộ
  function grayToCanvas(arr, w, h, isByte) {
    var cv = NS.Warp.newCanvas(w, h), ctx = cv.getContext('2d'), id = ctx.createImageData(w, h), d = id.data;
    for (var i = 0, j = 0; i < arr.length; i++, j += 4) {
      var v = isByte ? arr[i] : arr[i] + 0.5; v = v < 0 ? 0 : (v > 255 ? 255 : v | 0);
      d[j] = v; d[j + 1] = v; d[j + 2] = v; d[j + 3] = 255;
    }
    ctx.putImageData(id, 0, 0);
    return cv;
  }
  function upscale(y, w, h, f) {
    var src = grayToCanvas(y, w, h, false), nw = Math.round(w * f), nh = Math.round(h * f);
    var big = NS.Warp.newCanvas(nw, nh), ctx = big.getContext('2d', { willReadFrequently: true });
    ctx.imageSmoothingEnabled = true; ctx.imageSmoothingQuality = 'high';
    ctx.drawImage(src, 0, 0, nw, nh);
    var d = ctx.getImageData(0, 0, nw, nh).data, out = new Float32Array(nw * nh);
    for (var i = 0, j = 0; i < out.length; i++, j += 4) out[i] = d[j];
    return { y: out, w: nw, h: nh };
  }

  /**
   * src: canvas trang đã cắt (màu). st: cài đặt. Trả về {after, before, loss, trim, params}.
   */
  E.run = function (src, st) {
    var C = NS.CONFIG.enhance;
    var t0 = performance.now();
    var before = src, trim = { l: 0, r: 0, t: 0, b: 0 };
    if (st.trimEdge) { trim = detectEdgeLines(src); before = trimCanvas(src, trim); }
    var w = before.width, h = before.height;
    var gKeep = toGray(before, 'keep').g;
    var gUse = st.color === 'dark' ? toGray(before, 'dark').g : gKeep;
    var bg = backgroundMap(gKeep, w, h);
    var nKeep = divideBy(gKeep, bg);
    var gamma = gammaOf(st.bold);
    var proc, pw = w, ph = h, isByte = false, y;

    if (st.mode === 'photo') {
      var lo = percentileOf(gUse, 0.005), hi = percentileOf(gUse, 0.995);
      if (hi - lo < 30) { lo = 0; hi = 255; }
      var wpP = 255 - st.clean * 0.2; if (st.saver) wpP = Math.min(wpP, 215);
      y = levels(gUse, lo, Math.min(255, hi) * (wpP / 255) + (1 - wpP / 255) * lo, gamma);
      y = unsharpLimited(y, w, h, st.sharpen / 100 * 1.2);
      proc = y;
    } else if (st.mode === 'bold') {
      var n = divideBy(gUse, bg);
      var f = (w * 2 <= C.boldMaxWidth) ? 2 : 1;
      var up = f === 2 ? upscale(n, w, h, 2) : { y: n, w: w, h: h };
      var amt = Math.max(st.sharpen, C.boldMinSharpen) / 100 * 1.2;
      var ys = unsharpLimited(up.y, up.w, up.h, amt);
      var k = C.boldK0 + st.clean / 100 * C.boldKRange; if (st.saver) k = Math.max(k, C.boldKSaver);
      var win = Math.max(15, Math.round(up.w * 0.022)) | 1;
      var bin = sauvola(ys, up.w, up.h, win, k);
      var passes = st.bold >= 4 ? 2 : (st.bold >= 2 ? 1 : 0);
      proc = dilateInk(bin, up.w, up.h, passes); pw = up.w; ph = up.h; isByte = true;
    } else {
      var nn = divideBy(gUse, bg);
      var wp = 250 - st.clean * 0.5, bp = 0;
      if (st.saver) { wp = Math.min(wp, 200); bp = 12; }
      y = levels(nn, bp, wp, gamma);
      y = unsharpLimited(y, w, h, st.sharpen / 100 * 1.2);
      proc = y;
    }

    var loss = lossCheck(nKeep, w, h, proc, pw, ph);
    var after = grayToCanvas(proc, pw, ph, isByte);
    return { after: after, before: before, loss: loss, trim: trim, scale: pw / w, ms: Math.round(performance.now() - t0) };
  };

  E.unsharpLimited = unsharpLimited;
  E.detectEdgeLines = detectEdgeLines;
  E.defaults = function () { return Object.assign({}, NS.CONFIG.enhance.defaults); };
  E.MODES = { balanced: 'Cân bằng', bold: 'Chữ đậm', photo: 'Giữ ảnh' };
  NS.Enhance = E;
})();
