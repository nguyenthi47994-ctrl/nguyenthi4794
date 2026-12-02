/* sheet.js - Dàn tờ A4 (300 dpi = 2480 x 3508): đặt trang vừa khít vùng in, GIỮ tỉ lệ, canh giữa; ghi tên/ngày/số trang ở cạnh dưới.
 * 1 trang = 1 tờ A4. KHÔNG có chế độ gộp nhiều trang trên 1 tờ. */
(function () {
  var NS = window.CatA4 = window.CatA4 || {};
  var C = NS.CONFIG;

  function pad(n) { return n < 10 ? '0' + n : '' + n; }
  function todayStr() { var d = new Date(); return pad(d.getDate()) + '/' + pad(d.getMonth() + 1) + '/' + d.getFullYear(); }
  function sheetPx(scale) { return { w: Math.round(C.A4_W_MM * C.print.dpi / 25.4 * scale), h: Math.round(C.A4_H_MM * C.print.dpi / 25.4 * scale) }; }
  function mm(v, scale) { return v * C.print.dpi / 25.4 * scale; }
  function pt(v, scale) { return v * C.print.dpi / 72 * scale; }

  function hasFooter(ps) { return !!((ps.showName && ps.name) || ps.showDate || ps.showNum); }
  function effectiveMargins(ps) {
    var m = { t: +ps.marginT, r: +ps.marginR, b: +ps.marginB, l: +ps.marginL };
    if (ps.maxFit) { var f = C.print.maxFitMm; m = { t: f, r: f, b: f, l: f }; }
    else if (ps.clampEdge === 'top') m.t = +ps.clampMm;
    else if (ps.clampEdge === 'left') m.l = +ps.clampMm;
    if (hasFooter(ps)) m.b = Math.max(m.b, C.print.footerMinBottomMm);
    return m;
  }
  function footerText(ps, n, N) {
    var parts = [];
    if (ps.showName && ps.name) parts.push(ps.name);
    if (ps.showDate) parts.push(ps.date || todayStr());
    if (ps.showNum) parts.push(n + '/' + N);
    return parts.join(' - ');
  }

  /**
   * In thật (300 dpi): phóng/thu bằng Lanczos-3, làm nét nhẹ CÓ GIỚI HẠN (không tạo nét mới), chốt nền trắng tuyệt đối.
   * Kiểu "Chữ đậm": thêm đường cong chốt đen/trắng để mép chữ gọn, rõ.
   */
  function drawFinal(ctx, proc, dx, dy, dw, dh, mode) {
    var pw = proc.width, ph = proc.height, tw = Math.max(1, Math.round(dw)), th = Math.max(1, Math.round(dh));
    var tc = NS.Warp.newCanvas(pw, ph), tx = tc.getContext('2d', { willReadFrequently: true });
    tx.drawImage(proc, 0, 0);
    var d = tx.getImageData(0, 0, pw, ph).data, g = new Float32Array(pw * ph), i, j;
    for (i = 0, j = 0; i < g.length; i++, j += 4) g[i] = d[j];
    var y = (tw === pw && th === ph) ? g : NS.Resample.resizeGray(g, pw, ph, tw, th);
    var bold = mode === 'bold';
    y = NS.Enhance.unsharpLimited(y, tw, th, bold ? 0.5 : 0.6);
    var id = ctx.createImageData(tw, th), o = id.data;
    for (i = 0, j = 0; i < y.length; i++, j += 4) {
      var v = y[i];
      if (bold) { var t = (v - 70) / 115; t = t < 0 ? 0 : (t > 1 ? 1 : t); v = t * t * (3 - 2 * t) * 255; }
      else if (v >= 244) v = 255;
      v = v < 0 ? 0 : (v > 255 ? 255 : v + 0.5) | 0;
      o[j] = v; o[j + 1] = v; o[j + 2] = v; o[j + 3] = 255;
    }
    ctx.putImageData(id, Math.round(dx), Math.round(dy));
  }

  /**
   * proc: ảnh trang đã chỉnh trắng đen (canvas/bitmap). o = {scale, ps, n, N, low, preview}
   * Trả về canvas tờ A4 (nền trắng tuyệt đối).
   */
  function compose(proc, o) {
    var s = o.scale || 1, ps = o.ps, sz = sheetPx(s), W = sz.w, H = sz.h;
    var cv = NS.Warp.newCanvas(W, H), ctx = cv.getContext('2d');
    ctx.fillStyle = '#fff'; ctx.fillRect(0, 0, W, H);
    var m = effectiveMargins(ps);
    var bx = mm(m.l, s), by = mm(m.t, s), bw = W - mm(m.l + m.r, s), bh = H - mm(m.t + m.b, s);
    var r = proc.width / proc.height, a4 = C.A4_RATIO;
    var dx, dy, dw, dh;
    if (ps.fillNearA4 && Math.abs(r - a4) / a4 <= 0.03) { dx = bx; dy = by; dw = bw; dh = bh; }
    else {
      var k = Math.min(bw / proc.width, bh / proc.height);
      dw = proc.width * k; dh = proc.height * k; dx = bx + (bw - dw) / 2; dy = by + (bh - dh) / 2;
    }
    if (s >= 0.99 && !o.legacy) drawFinal(ctx, proc, dx, dy, dw, dh, o.mode);
    else { ctx.imageSmoothingEnabled = true; ctx.imageSmoothingQuality = 'high'; ctx.drawImage(proc, dx, dy, dw, dh); }

    // dòng chân tờ ở cạnh DƯỚI (ngoài vùng trang)
    var txt = o.N ? footerText(ps, o.n, o.N) : '';
    ctx.fillStyle = '#000'; ctx.textBaseline = 'alphabetic';
    var base = H - mm(3.6, s);
    if (txt) { ctx.font = pt(8.5, s) + 'px "Segoe UI", Arial, sans-serif'; ctx.textAlign = 'center'; ctx.fillText(txt, W / 2, base); }
    if (o.low && ps.inkLabel) { ctx.font = 'bold ' + pt(7.5, s) + 'px "Segoe UI", Arial, sans-serif'; ctx.textAlign = 'right'; ctx.fillText('ĐỘ RÕ: THẤP', W - mm(Math.max(5, m.r), s), base); }

    if (o.preview) {   // chỉ để xem trên màn hình: đường chấm lề
      ctx.save(); ctx.setLineDash([Math.max(3, 6 * s * 3), Math.max(3, 6 * s * 3)]); ctx.lineWidth = Math.max(1, 2 * s); ctx.strokeStyle = '#0b6bcb';
      ctx.strokeRect(bx, by, bw, bh); ctx.restore();
    }
    return cv;
  }

  /** Tờ thử máy in: khung lề, vạch 0.1-0.5mm, chữ 6-8-10pt, thang xám, thước mm. */
  function testSheet(ps, scale, preview) {
    var s = scale || 1, sz = sheetPx(s), W = sz.w, H = sz.h;
    var cv = NS.Warp.newCanvas(W, H), ctx = cv.getContext('2d');
    ctx.fillStyle = '#fff'; ctx.fillRect(0, 0, W, H); ctx.fillStyle = '#000'; ctx.strokeStyle = '#000';
    var m = effectiveMargins(ps), L = mm(m.l, s), T = mm(m.t, s), R = W - mm(m.r, s), B = H - mm(m.b, s);
    ctx.lineWidth = Math.max(1, mm(0.2, s)); ctx.strokeRect(L, T, R - L, B - T);
    // dấu chữ thập 4 góc khung
    [[L, T], [R, T], [L, B], [R, B]].forEach(function (p) { ctx.beginPath(); ctx.moveTo(p[0] - mm(4, s), p[1]); ctx.lineTo(p[0] + mm(4, s), p[1]); ctx.moveTo(p[0], p[1] - mm(4, s)); ctx.lineTo(p[0], p[1] + mm(4, s)); ctx.stroke(); });
    // thước mm từ mỗi mép tờ vào 12mm
    ctx.font = pt(6, s) + 'px Arial'; ctx.textAlign = 'center';
    for (var i = 1; i <= 12; i++) {
      var len = i % 5 === 0 ? 3.5 : 2;
      ctx.lineWidth = Math.max(1, mm(0.15, s));
      ctx.beginPath(); ctx.moveTo(mm(i, s), mm(40, s)); ctx.lineTo(mm(i, s), mm(40 + len, s)); ctx.stroke();                         // mép trái
      ctx.beginPath(); ctx.moveTo(W - mm(i, s), mm(40, s)); ctx.lineTo(W - mm(i, s), mm(40 + len, s)); ctx.stroke();                 // mép phải
      ctx.beginPath(); ctx.moveTo(mm(60, s), mm(i, s)); ctx.lineTo(mm(60 + len, s), mm(i, s)); ctx.stroke();                          // mép trên
      ctx.beginPath(); ctx.moveTo(mm(60, s), H - mm(i, s)); ctx.lineTo(mm(60 + len, s), H - mm(i, s)); ctx.stroke();                  // mép dưới
      if (i % 5 === 0) { ctx.fillText(String(i), mm(i, s), mm(48, s)); ctx.fillText(String(i), W - mm(i, s), mm(48, s)); }
    }
    ctx.textAlign = 'left';
    ctx.font = 'bold ' + pt(14, s) + 'px "Segoe UI", Arial, sans-serif';
    ctx.fillText('TỜ THỬ MÁY IN - Cắt A4 ' + C.VERSION, L + mm(8, s), T + mm(14, s));
    ctx.font = pt(9, s) + 'px "Segoe UI", Arial, sans-serif';
    ['Cách xem: mép tờ nào thiếu thước mm / khung bị cụt = máy in KHÔNG in được tới mép đó.',
      'Hãy tăng lề tương ứng. Vạch mảnh nào mất = máy in không in được nét mảnh đó.'].forEach(function (t, k) { ctx.fillText(t, L + mm(8, s), T + mm(22 + k * 5.5, s)); });
    // vạch kẻ mảnh
    var y = T + mm(40, s); ctx.font = pt(8, s) + 'px Arial';
    [0.1, 0.2, 0.3, 0.5, 1].forEach(function (w) {
      ctx.lineWidth = Math.max(1, mm(w, s)); ctx.beginPath(); ctx.moveTo(L + mm(10, s), y); ctx.lineTo(L + mm(110, s), y); ctx.stroke();
      ctx.fillText(w + ' mm', L + mm(114, s), y + mm(1, s)); y += mm(7, s);
    });
    // chữ 6 - 8 - 10pt, có số, dấu chấm phẩy, dấu tiếng Việt
    y += mm(6, s);
    [6, 8, 10, 12].forEach(function (sz2) {
      ctx.font = pt(sz2, s) + 'px "Segoe UI", Arial, sans-serif';
      ctx.fillText(sz2 + 'pt: Số 1.500,25 kg · 0123456789 · ấ ế ổ ặ ữ ơ ừ Đ đ · ,.;:', L + mm(10, s), y); y += mm(sz2 * 0.55 + 4, s);
    });
    // thang xám 0-100%
    y += mm(6, s); var cell = mm(16, s);
    ctx.font = pt(7, s) + 'px Arial';
    for (var g = 0; g <= 5; g++) {
      var v = Math.round(255 * (1 - g / 5)); ctx.fillStyle = 'rgb(' + v + ',' + v + ',' + v + ')';
      ctx.fillRect(L + mm(10, s) + g * (cell + mm(3, s)), y, cell, cell);
      ctx.fillStyle = '#000'; ctx.strokeRect(L + mm(10, s) + g * (cell + mm(3, s)), y, cell, cell);
      ctx.fillText(g * 20 + '%', L + mm(10, s) + g * (cell + mm(3, s)), y + cell + mm(4, s));
    }
    // dòng chân
    ctx.font = pt(8.5, s) + 'px "Segoe UI", Arial, sans-serif'; ctx.textAlign = 'center';
    ctx.fillText('Dòng chân tờ nằm ở đây (cách mép dưới 3,6 mm)', W / 2, H - mm(3.6, s));
    if (preview) { ctx.save(); ctx.setLineDash([12 * s * 3, 12 * s * 3]); ctx.strokeStyle = '#0b6bcb'; ctx.lineWidth = Math.max(1, 2 * s); ctx.strokeRect(L, T, R - L, B - T); ctx.restore(); }
    return cv;
  }

  NS.Sheet = { compose: compose, testSheet: testSheet, effectiveMargins: effectiveMargins, footerText: footerText, hasFooter: hasFooter, todayStr: todayStr, sheetPx: sheetPx };
})();
