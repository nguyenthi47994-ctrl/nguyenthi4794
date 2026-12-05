/* ===== Dựng "tờ in A4": bỏ viền đen mép, nắn thẳng, cắt trắng thừa, phóng vừa tờ ===== */
/* Chỉ dùng phép toán thuần (xoay, cắt, co giãn đều), KHÔNG đoán hay sửa chữ. */
var Sheet = (function () {
  'use strict';

  var P = CONFIG.print, AN = CONFIG.analysis;
  var A4W = Math.round(210 / 25.4 * P.dpi);   // 2480 điểm
  var A4H = Math.round(297 / 25.4 * P.dpi);   // 3508 điểm
  var work = null;      // dữ liệu của trang đang xem (giữ lại để đổi lề/căn lề cho nhanh)
  var token = 0;

  function mm(v) { return v / 25.4 * P.dpi; }
  function newCanvas(w, h) { var c = document.createElement('canvas'); c.width = w; c.height = h; return c; }
  function tick() { return new Promise(function (r) { setTimeout(r, 0); }); }

  /* ---------- 1. vẽ trang PDF ở 300 dpi ---------- */
  function renderSource(item) {
    return Viewer.getPage(item).then(function (page) {
      var b = page.getViewport({ scale: 1 });
      var scale = P.dpi / 72;
      var longest = Math.max(b.width, b.height) * scale;
      if (longest > P.maxSidePx) scale *= P.maxSidePx / longest;
      var vp = page.getViewport({ scale: scale });
      var c = newCanvas(Math.round(vp.width), Math.round(vp.height));
      var ctx = c.getContext('2d');
      ctx.fillStyle = '#fff';
      ctx.fillRect(0, 0, c.width, c.height);
      return page.render({ canvasContext: ctx, viewport: vp }).promise.then(function () { return c; });
    });
  }

  function rotated(src, rot) {
    if (!rot) return src;
    var w = src.width, h = src.height, swap = (rot % 2) === 1;
    var c = newCanvas(swap ? h : w, swap ? w : h);
    var ctx = c.getContext('2d');
    ctx.translate(c.width / 2, c.height / 2);
    ctx.rotate(rot * Math.PI / 2);
    ctx.drawImage(src, -w / 2, -h / 2);
    return c;
  }

  /* ---------- 2. phân tích trên ảnh thu nhỏ ---------- */

  /* Tìm viền đen sát mép giấy (do máy scan) và xóa thành trắng.
     Chỉ xóa nét đen DÀI chạm mép ảnh; nét kẻ bảng / chữ nằm bên trong không bị đụng. */
  function removeEdges(dark, w, h) {
    var n = w * h, seen = new Uint8Array(n), q = new Int32Array(n), mask = null, names = [];

    function grow(s) {
      var head = 0, tail = 0, minX = w, maxX = 0, minY = h, maxY = 0;
      q[tail++] = s; seen[s] = 1;
      while (head < tail) {
        var p = q[head++], x = p % w, y = (p / w) | 0;
        if (x < minX) minX = x; if (x > maxX) maxX = x;
        if (y < minY) minY = y; if (y > maxY) maxY = y;
        for (var dy = -1; dy <= 1; dy++) {
          var yy = y + dy; if (yy < 0 || yy >= h) continue;
          for (var dx = -1; dx <= 1; dx++) {
            var xx = x + dx; if (xx < 0 || xx >= w) continue;
            var pp = yy * w + xx;
            if (dark[pp] && !seen[pp]) { seen[pp] = 1; q[tail++] = pp; }
          }
        }
      }
      return { count: tail, minX: minX, maxX: maxX, minY: minY, maxY: maxY };
    }

    function consider(idx) {
      if (!dark[idx] || seen[idx]) return;
      var c = grow(idx);
      if (c.count > n * AN.edgeMaxArea) return;
      var spanX = c.maxX - c.minX + 1, spanY = c.maxY - c.minY + 1, side = [];
      if (c.minX <= 2 && spanY >= AN.edgeMinSpan * h && spanX <= AN.edgeMaxThick * w) side.push('trái');
      if (c.maxX >= w - 3 && spanY >= AN.edgeMinSpan * h && spanX <= AN.edgeMaxThick * w) side.push('phải');
      if (c.minY <= 2 && spanX >= AN.edgeMinSpan * w && spanY <= AN.edgeMaxThick * h) side.push('trên');
      if (c.maxY >= h - 3 && spanX >= AN.edgeMinSpan * w && spanY <= AN.edgeMaxThick * h) side.push('dưới');
      if (!side.length) return;
      if (!mask) mask = new Uint8Array(n);
      for (var i = 0; i < c.count; i++) mask[q[i]] = 1;
      side.forEach(function (s) { if (names.indexOf(s) === -1) names.push(s); });
    }

    var d = 3, x, y;
    for (y = 0; y < Math.min(d, h); y++) for (x = 0; x < w; x++) { consider(y * w + x); consider((h - 1 - y) * w + x); }
    for (x = 0; x < Math.min(d, w); x++) for (y = 0; y < h; y++) { consider(y * w + x); consider(y * w + (w - 1 - x)); }

    if (!mask) return { mask: null, names: [] };

    // nở mask ra vài điểm cho sạch vệt mờ quanh viền
    var r = AN.edgeGrow, grown = new Uint8Array(n);
    for (var p = 0; p < n; p++) {
      if (!mask[p]) continue;
      var px = p % w, py = (p / w) | 0;
      for (var yy = Math.max(0, py - r); yy <= Math.min(h - 1, py + r); yy++)
        for (var xx = Math.max(0, px - r); xx <= Math.min(w - 1, px + r); xx++) grown[yy * w + xx] = 1;
    }
    return { mask: grown, names: names };
  }

  function paintMask(base, mask, w, h) {
    var c = newCanvas(w, h), x = c.getContext('2d');
    var im = x.createImageData(w, h), dd = im.data;
    for (var p = 0, n = w * h; p < n; p++) {
      if (mask[p]) { var i = p * 4; dd[i] = dd[i + 1] = dd[i + 2] = 255; dd[i + 3] = 255; }
    }
    x.putImageData(im, 0, 0);
    var bx = base.getContext('2d');
    bx.imageSmoothingEnabled = false;
    bx.drawImage(c, 0, 0, base.width, base.height);
    bx.imageSmoothingEnabled = true;
  }

  /* Đo độ nét + độ tương phản trên vùng nhiều chữ nhất (ảnh gốc 300 dpi, đã bỏ viền) */
  function quality(base, p) {
    var B = 20, gw = Math.ceil(p.w / B), gh = Math.ceil(p.h / B), cnt = new Int32Array(gw * gh), x, y;
    for (y = 0; y < p.h; y++) for (x = 0; x < p.w; x++) if (p.dark[y * p.w + x]) cnt[((y / B) | 0) * gw + ((x / B) | 0)]++;
    var win = Math.max(2, Math.round(AN.qualWin * p.k / B)), best = -1, bx = 0, by = 0, yy, xx, s;
    if (win > gw) win = gw; if (win > gh) win = gh;
    for (y = 0; y + win <= gh; y += 2) for (x = 0; x + win <= gw; x += 2) {
      s = 0;
      for (yy = y; yy < y + win; yy++) for (xx = x; xx < x + win; xx++) s += cnt[yy * gw + xx];
      if (s > best) { best = s; bx = x; by = y; }
    }
    if (best < 200) return { sharp: 1, contrast: 255, none: true };   // gần như trắng: không đo
    var X = Math.max(0, Math.min(base.width - AN.qualWin, Math.round(bx * B / p.k)));
    var Y = Math.max(0, Math.min(base.height - AN.qualWin, Math.round(by * B / p.k)));
    var W = Math.min(AN.qualWin, base.width), H = Math.min(AN.qualWin, base.height);
    var d = base.getContext('2d', { willReadFrequently: true }).getImageData(X, Y, W, H).data;
    var g = new Uint8Array(W * H), hist = new Uint32Array(256), i, j, n = W * H;
    for (i = 0, j = 0; j < n; j++, i += 4) { var m = d[i], gg = d[i + 1], b = d[i + 2]; if (gg < m) m = gg; if (b < m) m = b; g[j] = m; hist[m]++; }
    function pct(q) { var a = 0, t = n * q; for (var v = 0; v < 256; v++) { a += hist[v]; if (a >= t) return v; } return 255; }
    var ink = pct(0.01), paper = pct(0.8), contrast = Math.max(1, paper - ink);
    var gh2 = new Uint32Array(256), tot = 0, gx, gy;
    for (y = 1; y < H - 1; y++) for (x = 1; x < W - 1; x++) {
      j = y * W + x;
      gx = Math.abs(g[j + 1] - g[j - 1]); gy = Math.abs(g[j + W] - g[j - W]);
      var gm = gx > gy ? gx : gy;
      if (gm > contrast * 0.1) { gh2[gm]++; tot++; }
    }
    var a2 = 0, gp = 0, tq = tot * 0.98;
    for (i = 0; i < 256; i++) { a2 += gh2[i]; if (a2 >= tq) { gp = i; break; } }
    return { sharp: Math.round(gp / contrast * 100) / 100, contrast: contrast, none: false };
  }

  function prep(base) {
    var k = AN.k;
    var w = Math.max(50, Math.round(base.width * k)), h = Math.max(50, Math.round(base.height * k));
    var sc = newCanvas(w, h);
    var sx = sc.getContext('2d', { willReadFrequently: true });
    sx.imageSmoothingEnabled = true; sx.imageSmoothingQuality = 'high';
    sx.drawImage(base, 0, 0, w, h);
    var d = sx.getImageData(0, 0, w, h).data, n = w * h;

    var gray = new Uint8Array(n), hist = new Uint32Array(256), i, j;
    for (i = 0, j = 0; j < n; i += 4, j++) {
      var g = (d[i] * 77 + d[i + 1] * 151 + d[i + 2] * 28) >> 8;
      gray[j] = g; hist[g]++;
    }
    var acc = 0, bg = 255, target = n * 0.6;
    for (i = 0; i < 256; i++) { acc += hist[i]; if (acc >= target) { bg = i; break; } }
    var thr1 = Math.max(AN.minThr, bg - AN.textDrop);
    var thr2 = Math.max(AN.minThr - 20, bg - AN.strictDrop);

    var dark = new Uint8Array(n);
    for (j = 0; j < n; j++) dark[j] = gray[j] < thr1 ? 1 : 0;

    var edge = removeEdges(dark, w, h);

    // luôn bỏ một dải rất mỏng sát mép giấy (vết bụi, vệt đứt đoạn của máy scan)
    var mask = edge.mask || new Uint8Array(n);
    var stx = Math.max(2, Math.round(w * AN.edgeStrip)), sty = Math.max(2, Math.round(h * AN.edgeStrip));
    for (j = 0; j < n; j++) {
      var jx = j % w, jy = (j / w) | 0;
      if (jx < stx || jx >= w - stx || jy < sty || jy >= h - sty) mask[j] = 1;
    }
    for (j = 0; j < n; j++) if (mask[j]) { gray[j] = 255; dark[j] = 0; }
    paintMask(base, mask, w, h);
    var P0 = { w: w, h: h, k: k, gray: gray, dark: dark, bg: bg, thr1: thr1, thr2: thr2, edges: edge.names };
    P0.quality = quality(base, P0);
    return P0;
  }

  /* Tìm góc nghiêng: xoay thử, góc nào làm các dòng chữ/nét kẻ thẳng hàng nhất thì chọn */
  function findAngle(p) {
    var w = p.w, h = p.h, n = w * h, cnt = 0, j;
    for (j = 0; j < n; j++) if (p.gray[j] < p.thr2) cnt++;
    var step = Math.max(1, Math.ceil(cnt / 150000));
    var xs = [], ys = [], seq = 0;
    for (j = 0; j < n; j++) {
      if (p.gray[j] < p.thr2) {
        if ((seq++ % step) === 0) { xs.push(j % w); ys.push((j / w) | 0); }
      }
    }
    if (xs.length < 200) return { deg: 0, conf: 0 };

    function score(th) {
      var s = Math.sin(th), c = Math.cos(th), off = Math.ceil(w * Math.abs(s)) + 3;
      var hs = new Int32Array(h + 2 * off + 6), i;
      for (i = 0; i < xs.length; i++) hs[Math.round(xs[i] * s + ys[i] * c) + off]++;
      var t = 0;
      for (i = 0; i < hs.length; i++) t += hs[i] * hs[i];
      return t;
    }
    var rad = Math.PI / 180, s0 = score(0), best = 0, bestS = s0, a;
    for (a = -AN.angleMax; a <= AN.angleMax + 1e-9; a += 0.25) {
      var sc = score(a * rad); if (sc > bestS) { bestS = sc; best = a; }
    }
    var c0 = best;
    for (a = c0 - 0.25; a <= c0 + 0.25 + 1e-9; a += 0.05) {
      var sc2 = score(a * rad); if (sc2 > bestS) { bestS = sc2; best = a; }
    }
    var gain = bestS / s0;
    if (gain < AN.angleGain || Math.abs(best) < AN.angleMin) return { deg: 0, conf: gain };
    return { deg: Math.round(best * 100) / 100, conf: gain };
  }

  /* Tìm khung chứa toàn bộ nội dung (sau khi nắn thẳng). Trả về khoảng cách so với tâm ảnh, tính bằng điểm ảnh gốc. */
  function findBox(p, theta) {
    var w = p.w, h = p.h, B = AN.blockPx;
    var s = Math.sin(theta), c = Math.cos(theta), cx = w / 2, cy = h / 2;
    var gw = Math.ceil(2 * w / B) + 2, gh = Math.ceil(2 * h / B) + 2;
    var grid = new Uint16Array(gw * gh), ox = w, oy = h, x, y, xr, yr, i = 0;

    for (y = 0; y < h; y++) {
      for (x = 0; x < w; x++, i++) {
        if (!p.dark[i]) continue;
        xr = (x - cx) * c - (y - cy) * s; yr = (x - cx) * s + (y - cy) * c;
        var gi = (((yr + oy) / B) | 0) * gw + (((xr + ox) / B) | 0);
        if (grid[gi] < 65535) grid[gi]++;
      }
    }
    var x0 = 1e9, y0 = 1e9, x1 = -1e9, y1 = -1e9, found = false;
    i = 0;
    for (y = 0; y < h; y++) {
      for (x = 0; x < w; x++, i++) {
        if (!p.dark[i]) continue;
        xr = (x - cx) * c - (y - cy) * s; yr = (x - cx) * s + (y - cy) * c;
        if (grid[(((yr + oy) / B) | 0) * gw + (((xr + ox) / B) | 0)] < AN.blockMin) continue;
        found = true;
        if (xr < x0) x0 = xr; if (xr > x1) x1 = xr; if (yr < y0) y0 = yr; if (yr > y1) y1 = yr;
      }
    }
    if (!found) return null;

    // KIỂM TRA MẤT NÉT: đếm điểm đậm nằm NGOÀI khung (sẽ bị cắt bỏ)
    var stray = 0; i = 0;
    for (y = 0; y < h; y++) {
      for (x = 0; x < w; x++, i++) {
        if (p.gray[i] >= p.thr2) continue;
        xr = (x - cx) * c - (y - cy) * s; yr = (x - cx) * s + (y - cy) * c;
        if (xr < x0 - 2 || xr > x1 + 2 || yr < y0 - 2 || yr > y1 + 2) stray++;
      }
    }
    var k = p.k;
    return { x0: x0 / k, y0: y0 / k, x1: x1 / k, y1: y1 / k, stray: stray };
  }

  function measure(p, deskewOn) {
    var ang = findAngle(p);
    var theta = deskewOn ? ang.deg * Math.PI / 180 : 0;
    var box = findBox(p, theta);
    return { detected: ang.deg, applied: deskewOn ? ang.deg : 0, theta: theta, box: box };
  }

  /* ---------- 3. ghép lên tờ A4 ---------- */
  function compose(base, meas, o) {
    var out = newCanvas(A4W, A4H), ctx = out.getContext('2d');
    ctx.fillStyle = '#fff';
    ctx.fillRect(0, 0, A4W, A4H);

    var m = (P.margins[o.margin] || P.margins[P.defaultMargin]).mm;
    var ml = mm(m + (o.bind ? P.bindMm : 0)), mr = mm(m), mt = mm(m), mb = mm(m);
    var availW = A4W - ml - mr, availH = A4H - mt - mb;

    var box = meas.box, theta = meas.theta, blank = false;
    if (!box) {   // trang trắng: dùng cả trang, không nắn
      blank = true; theta = 0;
      box = { x0: -base.width / 2, y0: -base.height / 2, x1: base.width / 2, y1: base.height / 2, stray: 0 };
    }
    var pad = mm(P.padMm);
    var bw = (box.x1 - box.x0) + 2 * pad, bh = (box.y1 - box.y0) + 2 * pad;
    var s = Math.min(availW / bw, availH / bh, P.maxScale);
    var dw = bw * s, dh = bh * s;
    var cx = ml + availW / 2;
    var cy = (o.align === 'tren') ? mt + dh / 2 : mt + availH / 2;

    ctx.save();
    ctx.beginPath();
    ctx.rect(cx - dw / 2, cy - dh / 2, dw, dh);
    ctx.clip();
    ctx.imageSmoothingEnabled = true;
    ctx.imageSmoothingQuality = 'high';
    ctx.translate(cx, cy);
    ctx.scale(s, s);
    ctx.translate(-(box.x0 + box.x1) / 2, -(box.y0 + box.y1) / 2);
    ctx.rotate(theta);
    ctx.drawImage(base, -base.width / 2, -base.height / 2);
    ctx.restore();

    return {
      out: out,
      info: {
        detected: meas.detected, applied: meas.applied, scale: s, blank: blank,
        rect: { x: cx - dw / 2, y: cy - dh / 2, w: dw, h: dh },   // vùng nội dung trên tờ A4 (điểm ảnh 300 dpi)
        cropWmm: (box.x1 - box.x0) / P.dpi * 25.4, cropHmm: (box.y1 - box.y0) / P.dpi * 25.4,
        stray: box.stray || 0, strayWarn: (box.stray || 0) > AN.strayWarn
      }
    };
  }

  function addQuality(info, p) {
    info.edges = p.edges;
    info.bgLow = p.bg < 140;
    var q = p.quality || {};
    info.sharp = q.sharp; info.contrast = q.contrast;
    info.blurWarn = !q.none && q.sharp < AN.sharpWarn;
    info.faintWarn = !q.none && q.contrast < AN.contrastWarn;
  }

  /* ---------- 4. hàm chính: lấy tờ in của 1 trang (có nhớ để đổi cài đặt cho nhanh) ---------- */
  /* opt: { rot, deskew, margin, bind, align } */
  function get(item, opt) {
    var tk = ++token, w;
    var first;
    if (work && work.id === item.id && work.src) {
      w = work; first = Promise.resolve();
    } else {
      w = work = { id: item.id, src: null };
      first = renderSource(item).then(function (c) { w.src = c; });
    }
    return first.then(tick).then(function () {
      if (w !== work) return { stale: true };

      var prepKey = (opt.rot || 0) + '';
      if (w.prepKey !== prepKey) {
        w.base = rotated(w.src, opt.rot || 0);
        w.prep = prep(w.base);
        w.prepKey = prepKey; w.measKey = null; w.outKey = null;
      }
      return tick().then(function () {
        if (w !== work) return { stale: true };
        var measKey = prepKey + '|' + (opt.deskew ? 1 : 0);
        if (w.measKey !== measKey) { w.meas = measure(w.prep, !!opt.deskew); w.measKey = measKey; w.outKey = null; }
        var outKey = measKey + '|' + opt.margin + '|' + (opt.bind ? 1 : 0) + '|' + opt.align;
        if (w.outKey !== outKey) {
          var r = compose(w.base, w.meas, opt);
          addQuality(r.info, w.prep);
          w.res = r; w.outKey = outKey; w.bwPrep = null; w.bwKey = null;
        }
        if (!opt.bw) {
          if (tk !== token) return { stale: true };
          return { out: w.res.out, info: w.res.info };
        }
        return tick().then(function () {
          if (w !== work) return { stale: true };
          // làm rõ trắng đen: bước nặng (làm phẳng nền) chỉ chạy 1 lần cho mỗi tờ,
          // đổi độ đậm / nét chỉ chạy lại bước nhẹ
          if (!w.bwPrep) w.bwPrep = Bw.prepare(w.res.out);
          var bwKey = outKey + '|' + opt.bw.level + '|' + opt.bw.thick;
          if (w.bwKey !== bwKey) {
            w.bwOut = Bw.toCanvas(Bw.gray(w.bwPrep, opt.bw), w.bwPrep.w, w.bwPrep.h);
            w.bwKey = bwKey;
          }
          if (tk !== token) return { stale: true };
          return { out: w.bwOut, info: w.res.info };
        });
      });
    });
  }

  /* Dựng 1 tờ màu độc lập (không dùng bộ nhớ đệm của trang đang xem): dùng cho in hàng loạt */
  function renderFull(item, opt) {
    return renderSource(item).then(function (src) { return tick().then(function () { return src; }); }).then(function (src) {
      var base = rotated(src, opt.rot || 0);
      var p = prep(base);
      var m = measure(p, !!opt.deskew);
      var r = compose(base, m, opt);
      addQuality(r.info, p);
      return r;
    });
  }

  function release() { work = null; token++; }
  function lastInfo() { return work && work.res ? work.res.info : null; }

  return { get: get, renderFull: renderFull, release: release, lastInfo: lastInfo, A4W: A4W, A4H: A4H };
})();
