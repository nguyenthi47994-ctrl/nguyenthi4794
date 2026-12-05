/* ===== In / Lưu PDF / Tờ in thử =====
   - Chuẩn bị từng tờ A4 đen trắng (lần lượt, có thanh tiến độ), báo trang có cảnh báo.
   - In: đặt ảnh đúng khổ A4, lề 0, để trình duyệt in 100% (không tự co nhỏ).
   - Lưu PDF: tự ghép file PDF khổ A4 (ảnh xám 300 dpi, nén không mất nét). */
var Printer = (function () {
  'use strict';

  var $ = function (id) { return document.getElementById(id); };
  var A4W = Sheet.A4W, A4H = Sheet.A4H;
  var cache = {};          // key -> kết quả đã chuẩn bị
  var gen = 0;             // số thứ tự lần mở hộp thoại (để bỏ vòng chuẩn bị cũ)
  var cur = null;          // { ctx, results }
  var testState = null;

  function tick() { return new Promise(function (r) { setTimeout(r, 0); }); }
  function newCanvas(w, h) { var c = document.createElement('canvas'); c.width = w; c.height = h; return c; }
  function canvasBlob(c, type) { return new Promise(function (res) { c.toBlob(res, type || 'image/png'); }); }
  function pad2(n) { return (n < 10 ? '0' : '') + n; }

  /* ---------- nén + ghép PDF ---------- */
  var canZip = (typeof CompressionStream !== 'undefined');

  function deflate(u8) {
    var s = new Blob([u8]).stream().pipeThrough(new CompressionStream('deflate'));
    return new Response(s).arrayBuffer().then(function (b) { return new Uint8Array(b); });
  }

  function buildPdf(pages) {
    var enc = new TextEncoder(), parts = [], offs = [], pos = 0, i;
    function push(x) { var u = (typeof x === 'string') ? enc.encode(x) : x; parts.push(u); pos += u.length; }
    function obj(n, body) { offs[n] = pos; push(n + ' 0 obj\n' + body + '\nendobj\n'); }

    push('%PDF-1.4\n'); push(new Uint8Array([0x25, 0xE2, 0xE3, 0xCF, 0xD3, 0x0A]));
    var kids = [];
    for (i = 0; i < pages.length; i++) kids.push((3 + 3 * i) + ' 0 R');
    obj(1, '<< /Type /Catalog /Pages 2 0 R >>');
    obj(2, '<< /Type /Pages /Count ' + pages.length + ' /Kids [' + kids.join(' ') + '] >>');
    var total = 3 + 3 * pages.length;
    for (i = 0; i < pages.length; i++) {
      var pg = 3 + 3 * i, ct = pg + 1, im = pg + 2, p = pages[i];
      obj(pg, '<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595.276 841.89] /Resources << /XObject << /Im0 ' + im + ' 0 R >> >> /Contents ' + ct + ' 0 R >>');
      var cs = 'q 595.276 0 0 841.89 0 0 cm /Im0 Do Q';
      obj(ct, '<< /Length ' + cs.length + ' >>\nstream\n' + cs + '\nendstream');
      offs[im] = pos;
      push(im + ' 0 obj\n<< /Type /XObject /Subtype /Image /Width ' + p.w + ' /Height ' + p.h +
        ' /ColorSpace /DeviceGray /BitsPerComponent 8 /Filter /FlateDecode /Length ' + p.z.length + ' >>\nstream\n');
      push(p.z); push('\nendstream\nendobj\n');
    }
    var xref = pos;
    var x = 'xref\n0 ' + total + '\n0000000000 65535 f \n';
    for (i = 1; i < total; i++) x += ('0000000000' + offs[i]).slice(-10) + ' 00000 n \n';
    push(x + 'trailer\n<< /Size ' + total + ' /Root 1 0 R >>\nstartxref\n' + xref + '\n%%EOF\n');
    return new Blob(parts, { type: 'application/pdf' });
  }

  function download(blob, name) {
    var a = document.createElement('a');
    a.href = URL.createObjectURL(blob);
    a.download = name;
    document.body.appendChild(a);
    a.click();
    setTimeout(function () { URL.revokeObjectURL(a.href); a.remove(); }, 1500);
  }

  function stamp() {
    var d = new Date();
    return d.getFullYear() + '-' + pad2(d.getMonth() + 1) + '-' + pad2(d.getDate()) + '_' + pad2(d.getHours()) + '-' + pad2(d.getMinutes());
  }

  /* ---------- in ra máy in ---------- */
  function fillArea(blobs) {
    var area = $('printArea'), urls = [], imgs = [];
    area.innerHTML = '';
    blobs.forEach(function (b) {
      var s = document.createElement('div'); s.className = 'sheet';
      var im = new Image(); var u = URL.createObjectURL(b); urls.push(u); im.src = u;
      s.appendChild(im); area.appendChild(s); imgs.push(im);
    });
    area._urls = urls;
    return Promise.all(imgs.map(function (im) {
      return im.decode ? im.decode() : new Promise(function (r) { im.onload = r; });
    }));
  }

  function clearArea() {
    var area = $('printArea');
    (area._urls || []).forEach(function (u) { URL.revokeObjectURL(u); });
    area._urls = []; area.innerHTML = '';
    document.body.classList.remove('printing');
  }

  function printBlobs(blobs) {
    return fillArea(blobs).then(function () {
      document.body.classList.add('printing');
      window.addEventListener('afterprint', function h() { window.removeEventListener('afterprint', h); clearArea(); });
      setTimeout(function () { window.print(); }, 60);
    });
  }

  /* ---------- chuẩn bị 1 tờ ---------- */
  function keyOf(item, o, bw) { return item.id + '|' + o.rot + o.deskew + o.margin + o.bind + o.align + '|' + bw.level + bw.thick; }

  function prepareOne(item, o, bw) {
    var key = keyOf(item, o, bw);
    if (cache[key]) return Promise.resolve(cache[key]);
    return Sheet.renderFull(item, o).then(function (r) {
      return tick().then(function () {
        var prep = Bw.prepare(r.out);
        var g = Bw.gray(prep, bw);
        var cv = Bw.toCanvas(g, prep.w, prep.h);
        return Promise.all([canvasBlob(cv, 'image/png'), canZip ? deflate(g) : Promise.resolve(null)]).then(function (a) {
          var res = { key: key, png: a[0], z: a[1], w: prep.w, h: prep.h, info: r.info };
          cache[key] = res;
          return res;
        });
      });
    });
  }

  function warnsOf(info, deskewOn) {
    var w = [];
    if (info.blank) w.push('Trang gần như trắng');
    if (info.strayWarn) w.push('Có nét đậm nằm ngoài vùng cắt (' + info.stray + '), hãy xem Bản gốc');
    if (info.blurWarn) w.push('Ảnh có thể bị mờ (độ nét ' + info.sharp.toFixed(2).replace('.', ',') + '), nên soi kính lúp');
    if (info.faintWarn) w.push('Chữ nhạt (scan nhạt), nên tăng độ đậm hoặc scan lại');
    if (info.bgLow) w.push('Nền giấy tối bất thường');
    if (!deskewOn && Math.abs(info.detected) >= 0.3) w.push('Tờ đang nghiêng ' + Math.abs(info.detected).toFixed(2).replace('.', ',') + '° (đã tắt nắn thẳng)');
    if (Math.abs(info.applied) > 2) w.push('Tờ nghiêng nhiều (' + Math.abs(info.applied).toFixed(2).replace('.', ',') + '°), nên kiểm tra');
    return w;
  }

  /* ---------- hộp thoại In / Lưu PDF ---------- */
  function setBusy(b) {
    $('dpPrint').disabled = b; $('dpPdf').disabled = b || !canZip;
  }

  function open(ctx) {
    // ctx = { pages: [{item, idx}], optsFor(item), bw, onJump(idx) }
    var dlg = $('dlgPrint');
    dlg.hidden = false;
    cur = { ctx: ctx, results: [] };
    var my = ++gen;
    $('dpProgress').hidden = false;
    $('dpSummary').hidden = true;
    $('dpWarn').innerHTML = '';
    $('dpFill').style.width = '0%';
    $('dpProgText').textContent = 'Đang chuẩn bị…';
    setBusy(true);
    if (!canZip) $('dpPdfNote').hidden = false;

    // bỏ bộ nhớ đệm không còn dùng
    var keep = {};
    ctx.pages.forEach(function (pg) { keep[keyOf(pg.item, ctx.optsFor(pg.item), ctx.bw)] = true; });
    Object.keys(cache).forEach(function (k) { if (!keep[k]) delete cache[k]; });

    var n = ctx.pages.length, results = [], i = 0;

    function step() {
      if (my !== gen) return;
      if (i >= n) return done();
      var pg = ctx.pages[i];
      $('dpProgText').textContent = 'Đang chuẩn bị tờ ' + (i + 1) + '/' + n + ' …';
      $('dpFill').style.width = Math.round(i / n * 100) + '%';
      prepareOne(pg.item, ctx.optsFor(pg.item), ctx.bw).then(function (r) {
        results.push({ r: r, pg: pg }); i++; step();
      }).catch(function (err) {
        Log.error('Lỗi chuẩn bị tờ in: ' + (err && err.message ? err.message : err));
        $('dpProgText').textContent = 'Lỗi khi chuẩn bị tờ ' + (i + 1) + '. Bấm "Tải log.txt" rồi gửi Claude.';
      });
    }

    function done() {
      cur.results = results;
      $('dpFill').style.width = '100%';
      $('dpProgress').hidden = true;
      var sum = $('dpSummary');
      sum.hidden = false;
      sum.innerHTML = '';
      var b = document.createElement('b');
      var sheets = results.reduce(function (a, x) { return a + (x.pg.item.copies || 1); }, 0);
      b.textContent = 'Sẽ in ' + sheets + ' tờ A4';
      sum.appendChild(b);
      if (sheets !== n) sum.appendChild(document.createTextNode(' (' + n + ' trang, có nhân bản)'));
      sum.appendChild(document.createTextNode(' · đen trắng · độ đậm ' + ctx.bw.level + ' (' + CONFIG.bw.levels[ctx.bw.level].label + ') · nét ' + CONFIG.bw.thickLabels[ctx.bw.thick].toLowerCase()));
      var ul = $('dpWarn'); ul.innerHTML = '';
      var any = false;
      results.forEach(function (x) {
        warnsOf(x.r.info, ctx.optsFor(x.pg.item).deskew).forEach(function (txt) {
          any = true;
          var li = document.createElement('li');
          li.textContent = 'Phiếu ' + (x.pg.idx + 1) + ' (' + x.pg.item.title + '): ' + txt + ' ';
          var a = document.createElement('button'); a.type = 'button'; a.className = 'linkbtn'; a.textContent = 'Xem trang này';
          a.addEventListener('click', function () { close(); ctx.onJump(x.pg.idx); });
          li.appendChild(a); ul.appendChild(li);
        });
      });
      if (!any) { var ok = document.createElement('li'); ok.className = 'okline'; ok.textContent = '✔ Không có trang nào cần chú ý.'; ul.appendChild(ok); }
      setBusy(false);
    }

    step();
  }

  function close() {
    gen++;
    $('dlgPrint').hidden = true;
    $('dlgTest').hidden = true;
  }

  /* mỗi trang lặp lại đúng số bản đã đặt (các bản của 1 phiếu nằm liền nhau) */
  function expanded() {
    var out = [];
    cur.results.forEach(function (x) { for (var c = 0; c < (x.pg.item.copies || 1); c++) out.push(x); });
    return out;
  }

  function doPrint() {
    if (!cur || !cur.results.length) return;
    var blobs = expanded().map(function (x) { return x.r.png; });
    close();
    printBlobs(blobs);
  }

  function doPdf() {
    if (!cur || !cur.results.length || !canZip) return;
    var pages = expanded().map(function (x) { return { z: x.r.z, w: x.r.w, h: x.r.h }; });
    download(buildPdf(pages), 'Phieu_in_' + stamp() + '.pdf');
    $('dpProgText').textContent = '';
  }

  /* ---------- tờ in thử độ đậm ---------- */
  var COMBOS = [
    { k: 'A', level: 2, thick: 0 }, { k: 'B', level: 3, thick: 0 }, { k: 'C', level: 4, thick: 0 },
    { k: 'D', level: 2, thick: 1 }, { k: 'E', level: 3, thick: 1 }, { k: 'F', level: 4, thick: 1 }
  ];
  function comboLabel(c) { return c.k + ' · Đậm ' + c.level + ' · Nét ' + CONFIG.bw.thickLabels[c.thick].toLowerCase(); }

  /* tìm vùng nhiều chữ nhất (bảng số liệu) để làm mẫu thử */
  function densestWindow(prep, cw, ch) {
    var B = 20, gw = Math.ceil(prep.w / B), gh = Math.ceil(prep.h / B), cnt = new Int32Array(gw * gh), x, y;
    for (y = 0; y < prep.h; y++) for (x = 0; x < prep.w; x++) if (prep.norm[y * prep.w + x] < 160) cnt[((y / B) | 0) * gw + ((x / B) | 0)]++;
    var wb = Math.min(gw, Math.ceil(cw / B)), hb = Math.min(gh, Math.ceil(ch / B));
    var I = new Int32Array((gw + 1) * (gh + 1));
    for (y = 0; y < gh; y++) for (x = 0; x < gw; x++)
      I[(y + 1) * (gw + 1) + x + 1] = cnt[y * gw + x] + I[y * (gw + 1) + x + 1] + I[(y + 1) * (gw + 1) + x] - I[y * (gw + 1) + x];
    var best = -1, bx = 0, by = 0;
    for (y = 0; y + hb <= gh; y++) for (x = 0; x + wb <= gw; x++) {
      var s = I[(y + hb) * (gw + 1) + x + wb] - I[y * (gw + 1) + x + wb] - I[(y + hb) * (gw + 1) + x] + I[y * (gw + 1) + x];
      if (s > best) { best = s; bx = x; by = y; }
    }
    return { x: Math.min(bx * B, prep.w - cw), y: Math.min(by * B, prep.h - ch) };
  }

  function buildTestSheet(color) {
    var prep = Bw.prepare(color);
    var cv = newCanvas(A4W, A4H), g = cv.getContext('2d');
    g.fillStyle = '#fff'; g.fillRect(0, 0, A4W, A4H);
    g.fillStyle = '#000'; g.textBaseline = 'top';
    g.font = 'bold 56px "Segoe UI", Arial, sans-serif';
    g.fillText('TỜ IN THỬ ĐỘ ĐẬM', 118, 90);
    g.font = '40px "Segoe UI", Arial, sans-serif';
    g.fillText('Chọn mẫu rõ nhất (chữ đen, số rõ, nét kẻ không đứt), rồi nhập ký hiệu A–F vào web.', 118, 170);

    var mx = 118, top = 270, bottom = 100;
    var cw = A4W - 2 * mx;                       // mỗi mẫu là 1 dải ngang rộng hết tờ (thấy đủ các cột số liệu)
    var rowH = Math.floor((A4H - top - bottom) / COMBOS.length);
    var labH = 70, ch = rowH - labH - 24;
    var win = densestWindow(prep, Math.min(cw, prep.w), Math.min(ch, prep.h));
    COMBOS.forEach(function (c, i) {
      var x = mx, y = top + i * rowH;
      g.fillStyle = '#000';
      g.font = 'bold 46px "Segoe UI", Arial, sans-serif';
      g.fillText(comboLabel(c), x, y + 8);
      var rg = { x: win.x, y: win.y, w: Math.min(cw, prep.w), h: Math.min(ch, prep.h) };
      var cell = Bw.toCanvas(Bw.gray(prep, { level: c.level, thick: c.thick }, rg), rg.w, rg.h);
      g.drawImage(cell, x, y + labH);
      g.lineWidth = 3; g.strokeStyle = '#000';
      g.strokeRect(x - 1.5, y + labH - 1.5, rg.w + 3, rg.h + 3);
    });
    return cv;
  }

  function openTest(ctx) {
    // ctx = { item, optsFor(item), apply(level, thick) }
    var dlg = $('dlgTest');
    dlg.hidden = false;
    testState = { ctx: ctx, canvas: null };
    $('dtMsg').textContent = 'Đang dựng tờ in thử…';
    $('dtCanvas').hidden = true;
    $('dtPrint').disabled = true; $('dtApply').disabled = true;
    var sel = $('dtPick');
    if (!sel.options.length) {
      COMBOS.forEach(function (c) { var o = document.createElement('option'); o.value = c.k; o.textContent = comboLabel(c); sel.appendChild(o); });
      sel.value = 'B';
    }
    Sheet.renderFull(ctx.item, ctx.optsFor(ctx.item)).then(function (r) {
      return tick().then(function () {
        var cv = buildTestSheet(r.out);
        testState.canvas = cv;
        var pv = $('dtCanvas'), w = 360, h = Math.round(w * A4H / A4W);
        pv.width = w * 2; pv.height = h * 2; pv.style.width = w + 'px'; pv.style.height = h + 'px';
        var p = pv.getContext('2d'); p.imageSmoothingQuality = 'high'; p.drawImage(cv, 0, 0, pv.width, pv.height);
        pv.hidden = false;
        $('dtMsg').textContent = 'Bấm "In tờ in thử", rồi chọn mẫu rõ nhất trên giấy.';
        $('dtPrint').disabled = false; $('dtApply').disabled = false;
      });
    }).catch(function (err) {
      Log.error('Lỗi dựng tờ in thử: ' + (err && err.message ? err.message : err));
      $('dtMsg').textContent = 'Không dựng được tờ in thử. Bấm "Tải log.txt" rồi gửi Claude.';
    });
  }

  function printTest() {
    if (!testState || !testState.canvas) return;
    canvasBlob(testState.canvas, 'image/png').then(function (b) {
      $('dlgTest').hidden = true;
      printBlobs([b]);
    });
  }

  function applyTest() {
    if (!testState) return;
    var k = $('dtPick').value;
    var c = COMBOS.filter(function (x) { return x.k === k; })[0];
    if (c) testState.ctx.apply(c.level, c.thick);
    $('dlgTest').hidden = true;
  }

  /* ---------- nối nút ---------- */
  $('dpClose').addEventListener('click', close);
  $('dpCancel').addEventListener('click', close);
  $('dpPrint').addEventListener('click', doPrint);
  $('dpPdf').addEventListener('click', doPdf);
  $('dtClose').addEventListener('click', function () { $('dlgTest').hidden = true; });
  $('dtClose2').addEventListener('click', function () { $('dlgTest').hidden = true; });
  $('dtPrint').addEventListener('click', printTest);
  $('dtApply').addEventListener('click', applyTest);
  document.addEventListener('keydown', function (e) {
    if (e.key === 'Escape') { if (!$('dlgPrint').hidden || !$('dlgTest').hidden) close(); }
  });

  return { warnsOf: warnsOf, open: open, openTest: openTest, close: close, canZip: canZip, fillArea: fillArea, clearArea: clearArea };
})();
