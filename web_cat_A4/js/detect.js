/* detect.js - Tự tìm và tách trang giấy (JavaScript thuần, không cần thư viện ngoài).
 * Cách 1 "rows"  : ảnh chụp màn hình (giấy trắng trên nền xám, có thể 2 trang xếp dọc). Quét từng dòng.
 * Cách 2 "camera": ảnh chụp giấy (có thể nghiêng). Tìm mảng sáng lớn nhất rồi lấy 4 góc.
 * Cách 3 "whole" : không tìm được gì thì lấy cả hình và báo "Cần xem lại".
 * Toàn bộ toạ độ trả về là toạ độ của bản thu nhỏ; loader quy về ảnh gốc.
 */
(function () {
  var NS = window.CatA4 = window.CatA4 || {};

  function median(arr) {
    var a = arr.slice().sort(function (x, y) { return x - y; });
    return a[a.length >> 1];
  }
  function percentile(arr, p) {
    var a = Array.prototype.slice.call(arr).sort(function (x, y) { return x - y; });
    var i = Math.max(0, Math.min(a.length - 1, Math.round(p * (a.length - 1))));
    return a[i];
  }

  // ---------------- Cách 1: quét dòng ----------------
  function detectByRows(gray, w, h) {
    var cfg = NS.CONFIG.detect;
    var T = cfg.brightMin;
    var minRun = Math.max(2, Math.round(w * 0.004));
    var Ls = new Int32Array(h), Rs = new Int32Array(h), valid = new Uint8Array(h);

    for (var y = 0; y < h; y++) {
      var first = -1, last = -1, bright = 0, rs = -1, off = y * w;
      for (var x = 0; x <= w; x++) {
        var b = x < w && gray[off + x] >= T;
        if (b) { if (rs < 0) rs = x; }
        else if (rs >= 0) {
          var len = x - rs;
          if (len >= minRun) { if (first < 0) first = rs; last = x - 1; bright += len; }
          rs = -1;
        }
      }
      if (first >= 0) {
        var span = last - first + 1;
        if (span >= w * cfg.rowMinSpanFrac && bright >= span * cfg.rowMinBrightFrac) {
          valid[y] = 1; Ls[y] = first; Rs[y] = last;
        }
      }
    }

    var gapTol = Math.max(2, Math.round(w * cfg.gapTolFrac));
    var shiftTol = w * cfg.shiftTolFrac;
    var blocks = [];
    var cur = null, gap = 0, dev = [];

    function startBlock(y) { return { y0: y, y1: y, rows: [y], L: [Ls[y]], R: [Rs[y]] }; }
    function closeBlock() { if (cur) { blocks.push(cur); cur = null; } gap = 0; dev = []; }

    for (var yy = 0; yy < h; yy++) {
      if (valid[yy]) {
        if (!cur) { cur = startBlock(yy); gap = 0; dev = []; continue; }
        gap = 0;
        var n = Math.min(9, cur.L.length);
        var refL = median(cur.L.slice(cur.L.length - n)), refR = median(cur.R.slice(cur.R.length - n));
        var deviant = Math.abs(Ls[yy] - refL) > shiftTol || Math.abs(Rs[yy] - refR) > shiftTol;
        if (!deviant) {
          // dòng bất thường lẻ loi trước đó vẫn thuộc khối này
          for (var k = 0; k < dev.length; k++) { cur.rows.push(dev[k]); }
          dev = [];
          cur.rows.push(yy); cur.L.push(Ls[yy]); cur.R.push(Rs[yy]); cur.y1 = yy;
        } else {
          dev.push(yy);
          if (dev.length >= cfg.shiftPersist) {
            // mép nhảy ổn định => sang khối mới. Khối cũ kết thúc ngay trước dòng lệch đầu tiên.
            var firstDev = dev[0];
            cur.y1 = firstDev - 1;
            blocks.push(cur);
            cur = startBlock(firstDev);
            for (var m = 1; m < dev.length; m++) { cur.rows.push(dev[m]); cur.L.push(Ls[dev[m]]); cur.R.push(Rs[dev[m]]); cur.y1 = dev[m]; }
            dev = [];
          }
        }
      } else if (cur) {
        gap++;
        if (gap > gapTol) {
          // dòng lệch lẻ loi (chưa đủ 3) cuối khối vẫn tính vào khối
          closeBlock();
        }
      }
    }
    closeBlock();

    // Lọc: bỏ thanh điện thoại (rộng, thấp), khối quá hẹp
    var pages = [], rectOk = true;
    for (var i = 0; i < blocks.length; i++) {
      var bl = blocks[i];
      var L = percentile(bl.L, 0.05), R = percentile(bl.R, 0.95) + 1;
      var y0 = bl.y0, y1 = bl.y1 + 1;
      var bw = R - L, bh = y1 - y0;
      if (bw < w * cfg.minWidthFrac || bh < 4) continue;
      if (bw / bh > cfg.chromeMaxRatio) continue;                    // thanh trạng thái / thanh tiêu đề
      // độ thẳng của mép
      var medL = median(bl.L), medR = median(bl.R), okRows = 0;
      for (var r = 0; r < bl.L.length; r++) if (Math.abs(bl.L[r] - medL) <= shiftTol && Math.abs(bl.R[r] - medR) <= shiftTol) okRows++;
      var rect = okRows / bl.L.length;
      if (rect < cfg.rectMinFrac) rectOk = false;
      pages.push({
        quad: [{ x: L, y: y0 }, { x: R, y: y0 }, { x: R, y: y1 }, { x: L, y: y1 }],
        method: 'rows', rect: rect, confidence: rect
      });
    }
    if (!pages.length || !rectOk) return null;
    return { method: 'rows', pages: pages };
  }

  // ---------------- Cách 2: ảnh camera (4 góc của mảng sáng lớn nhất) ----------------
  function otsu(gray, n) {
    var hist = new Int32Array(256);
    for (var i = 0; i < n; i++) hist[gray[i]]++;
    var total = n, sum = 0;
    for (var t = 0; t < 256; t++) sum += t * hist[t];
    var sumB = 0, wB = 0, best = 0, thr = 128;
    for (var k = 0; k < 256; k++) {
      wB += hist[k]; if (!wB) continue;
      var wF = total - wB; if (!wF) break;
      sumB += k * hist[k];
      var mB = sumB / wB, mF = (sum - sumB) / wF;
      var between = wB * wF * (mB - mF) * (mB - mF);
      if (between > best) { best = between; thr = k; }
    }
    return thr;
  }

  function detectByQuad(gray, w, h) {
    var cfg = NS.CONFIG.detect;
    var n = w * h;
    var thr = Math.max(110, Math.min(235, otsu(gray, n)));
    var mask = new Uint8Array(n);
    for (var i = 0; i < n; i++) mask[i] = gray[i] >= thr ? 1 : 0;

    var label = new Int32Array(n), stack = new Int32Array(n);
    var areas = [0], cur = 0;
    for (var s = 0; s < n; s++) {
      if (!mask[s] || label[s]) continue;
      cur++;
      var sp = 0, area = 0; stack[sp++] = s; label[s] = cur;
      while (sp) {
        var p = stack[--sp]; area++;
        var px = p % w, py = (p - px) / w;
        if (px > 0 && mask[p - 1] && !label[p - 1]) { label[p - 1] = cur; stack[sp++] = p - 1; }
        if (px < w - 1 && mask[p + 1] && !label[p + 1]) { label[p + 1] = cur; stack[sp++] = p + 1; }
        if (py > 0 && mask[p - w] && !label[p - w]) { label[p - w] = cur; stack[sp++] = p - w; }
        if (py < h - 1 && mask[p + w] && !label[p + w]) { label[p + w] = cur; stack[sp++] = p + w; }
      }
      areas[cur] = area;
    }
    var bestArea = 0, bestLabel = 0;
    for (var l = 1; l <= cur; l++) if (areas[l] > bestArea) { bestArea = areas[l]; bestLabel = l; }
    if (!bestLabel || bestArea < n * 0.08) return null;

    // Nhiều tờ giấy trong 1 hình: lấy mọi mảng sáng đủ lớn (tối đa 8), xếp theo thứ tự đọc (trên xuống dưới, trái sang phải)
    var chosen = [];
    for (var c = 1; c <= cur; c++) if (areas[c] >= Math.max(n * 0.06, bestArea * 0.2)) chosen.push(c);
    chosen.sort(function (a, b) { return areas[b] - areas[a]; });
    chosen = chosen.slice(0, 8);
    var idxOf = {}; chosen.forEach(function (c, i) { idxOf[c] = i; });
    var cs = chosen.map(function () { return { tl: null, tr: null, br: null, bl: null, vTL: Infinity, vTR: -Infinity, vBR: -Infinity, vBL: Infinity }; });
    for (var q = 0; q < n; q++) {
      var ci = idxOf[label[q]];
      if (ci === undefined) continue;
      var o = cs[ci], x = q % w, y = (q - x) / w, a1 = x + y, b1 = x - y;
      if (a1 < o.vTL) { o.vTL = a1; o.tl = { x: x, y: y }; }
      if (a1 > o.vBR) { o.vBR = a1; o.br = { x: x + 1, y: y + 1 }; }
      if (b1 > o.vTR) { o.vTR = b1; o.tr = { x: x + 1, y: y }; }
      if (b1 < o.vBL) { o.vBL = b1; o.bl = { x: x, y: y + 1 }; }
    }
    var multi = chosen.length > 1, pages = [];
    chosen.forEach(function (c, i) {
      var o = cs[i], quad = [o.tl, o.tr, o.br, o.bl], qa = Math.abs(polyArea(quad)), fill = qa > 0 ? areas[c] / qa : 0;
      pages.push({ quad: quad, method: 'camera', fill: fill, confidence: Math.min(1, fill), threshold: thr, multi: multi });
    });
    pages.sort(function (a, b) {
      var ay = (a.quad[0].y + a.quad[2].y) / 2, by = (b.quad[0].y + b.quad[2].y) / 2, tol = h * 0.12;
      if (Math.abs(ay - by) > tol) return ay - by;
      return (a.quad[0].x + a.quad[2].x) / 2 - (b.quad[0].x + b.quad[2].x) / 2;
    });
    return { method: 'camera', pages: pages };
  }

  function polyArea(q) {
    var s = 0;
    for (var i = 0; i < q.length; i++) { var j = (i + 1) % q.length; s += q[i].x * q[j].y - q[j].x * q[i].y; }
    return s / 2;
  }

  // ---------------- Tổng hợp ----------------
  function detectPages(gray, w, h, opts) {
    opts = opts || {};
    var res = null;
    if (opts.force !== 'camera') res = detectByRows(gray, w, h);
    if ((!res || !res.pages.length) && opts.force !== 'rows') res = detectByQuad(gray, w, h);
    if (!res || !res.pages.length) {
      res = { method: 'whole', pages: [{ quad: [{ x: 0, y: 0 }, { x: w, y: 0 }, { x: w, y: h }, { x: 0, y: h }], method: 'whole', confidence: 0 }] };
    }
    return res;
  }

  /** Nhận xét hình học của 1 trang (toạ độ ảnh gốc). Trả về {status, flags}. Cờ "chữ sát mép" do quality.js thêm. */
  function judge(quad, imgW, imgH, method, info) {
    var C = NS.CONFIG, flags = [], status = 'auto';
    if (info && info.manual) method = 'rows';   // Thi đã chỉnh tay: chỉ kiểm tra hình dạng (cụt / quá cao)
    var size = NS.Warp.quadSize(quad);
    var ratio = size.w / size.h;
    var lo = C.A4_RATIO * (1 - C.A4_TOLERANCE), hi = C.A4_RATIO * (1 + C.A4_TOLERANCE);

    if (method === 'whole') {
      status = 'review';
      flags.push({ code: 'nopage', level: 'warn', text: 'Không tìm thấy tờ giấy. Đang lấy cả hình, hãy kéo 4 góc cho đúng.' });
    } else if (method === 'rows') {
      if (ratio > hi) flags.push({ code: 'cut', level: 'warn', text: 'TRANG CỤT - thiếu một phần (có thể thiếu phần dưới hoặc phần trên). Web không tự bịa phần thiếu.' });
      else if (ratio < lo) { status = 'review'; flags.push({ code: 'tall', level: 'warn', text: 'Trang cao hơn khổ A4. Có thể đang dính 2 trang hoặc dính thanh điện thoại.' }); }
    } else if (method === 'camera') {
      status = 'review';
      flags.push({ code: 'camera', level: 'info', text: 'Ảnh chụp giấy: tự cắt theo 4 góc tìm được. Hãy xem kỹ 4 góc.' });
      if (info && info.multi) flags.push({ code: 'multi', level: 'warn', text: 'Hình có nhiều tờ giấy: web đã tách từng tờ (có thể sai khoảng 30%). Hãy xem kỹ từng tờ và thứ tự trang.' });
      if (info && info.fill !== undefined && info.fill < C.detect.quadFillMin) flags.push({ code: 'fill', level: 'warn', text: 'Hình tìm được không đều (bóng, nền sáng?). Hãy kéo 4 góc cho đúng.' });
      if (ratio < lo * 0.95 || ratio > hi * 1.05) flags.push({ code: 'ratio', level: 'warn', text: 'Tỉ lệ trang khác khổ A4 khá nhiều. Hãy kiểm tra 4 góc.' });
    }
    if (ratio > 1.0 && method !== 'rows') flags.push({ code: 'landscape', level: 'info', text: 'Trang đang nằm ngang (chưa có nút xoay ở bản v1.0).' });
    return { status: status, flags: flags, ratio: ratio, size: size };
  }

  NS.Detect = { detectPages: detectPages, judge: judge, detectByRows: detectByRows, detectByQuad: detectByQuad };
})();
