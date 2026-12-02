/* dup.js - Phát hiện hình trùng bằng dấu vân tay ảnh (dHash 256 bit) + so điểm ảnh bản thu nhỏ. KHÔNG đọc chữ, KHÔNG tự xóa. */
(function () {
  var NS = window.CatA4 = window.CatA4 || {};
  var TW = 68, TH = 96;
  function b64(u8) { var s = ''; for (var i = 0; i < u8.length; i++) s += String.fromCharCode(u8[i]); return btoa(s); }
  function unb64(s) { var b = atob(s), u = new Uint8Array(b.length); for (var i = 0; i < b.length; i++) u[i] = b.charCodeAt(i); return u; }

  function hashOf(cv) {
    var c = NS.Warp.newCanvas(TW, TH), ctx = c.getContext('2d', { willReadFrequently: true });
    ctx.fillStyle = '#fff'; ctx.fillRect(0, 0, TW, TH);
    ctx.imageSmoothingEnabled = true; ctx.imageSmoothingQuality = 'high';
    ctx.drawImage(cv, 0, 0, TW, TH);
    var d = ctx.getImageData(0, 0, TW, TH).data, g = new Uint8Array(TW * TH);
    for (var i = 0, j = 0; i < g.length; i++, j += 4) g[i] = (d[j] * 77 + d[j + 1] * 150 + d[j + 2] * 29) >> 8;
    // 17 x 16 ô (mỗi ô 4 x 6 điểm), so ô kề nhau theo hàng ngang => 16 x 16 = 256 bit
    var cells = new Float32Array(17 * 16);
    for (var cy = 0; cy < 16; cy++) for (var cx = 0; cx < 17; cx++) {
      var acc = 0;
      for (var yy = 0; yy < 6; yy++) for (var xx = 0; xx < 4; xx++) acc += g[(cy * 6 + yy) * TW + cx * 4 + xx];
      cells[cy * 17 + cx] = acc / 24;
    }
    var bits = new Uint8Array(32);
    for (var r = 0; r < 16; r++) for (var q = 0; q < 16; q++) if (cells[r * 17 + q] > cells[r * 17 + q + 1]) { var n = r * 16 + q; bits[n >> 3] |= 1 << (n & 7); }
    return { d: b64(bits), t: b64(g) };
  }

  /** Trả về {sim, bits, mad} hoặc null nếu 2 hình không giống rất cao. */
  function compare(a, b) {
    if (!a || !b) return null;
    var ba = unb64(a.d), bb = unb64(b.d), ham = 0, i;
    for (i = 0; i < ba.length; i++) { var x = ba[i] ^ bb[i]; while (x) { ham += x & 1; x >>= 1; } }
    var ta = unb64(a.t), tb = unb64(b.t), s = 0;
    for (i = 0; i < ta.length; i++) s += Math.abs(ta[i] - tb[i]);
    var mad = s / ta.length, C = NS.CONFIG.dup;
    if (ham > C.bitsMax || mad > C.madMax) return null;
    return { sim: Math.round((1 - ham / 256) * 1000) / 10, bits: ham, mad: mad };
  }
  function findMatch(page, others) {
    var best = null;
    others.forEach(function (o) {
      if (o.id === page.id || o.imageId === page.imageId) return;
      var m = compare(page.hash, o.hash);
      if (m && (!best || m.sim > best.sim)) best = { old: o, sim: m.sim, bits: m.bits, mad: m.mad };
    });
    return best;
  }
  NS.Dup = { hashOf: hashOf, compare: compare, findMatch: findMatch };
})();
