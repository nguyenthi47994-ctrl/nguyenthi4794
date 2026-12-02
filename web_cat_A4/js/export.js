/* export.js - Chuẩn bị tờ in, in trực tiếp, lưu PDF gộp, lưu bộ hồ sơ ZIP (PDF + ảnh gốc nguyên vẹn + danh sách). */
(function () {
  var NS = window.CatA4 = window.CatA4 || {};
  var State = NS.State, Log = NS.Logger, C = NS.CONFIG;
  var procCache = {};          // pageId -> {sig, blob, w, h, lossless}
  var printRoot = null;

  function tick() { return new Promise(function (r) { setTimeout(r, 0); }); }
  function blobOf(cv, type, q) { return new Promise(function (res) { cv.toBlob(res, type, q); }); }
  function sigOf(p) {
    return [p.imageId, p.quad.map(function (c) { return Math.round(c.x * 10) + ',' + Math.round(c.y * 10); }).join(';'), p.rot || 0, JSON.stringify(NS.Ops.ensure(p))].join('|');
  }
  function pad2(n) { return n < 10 ? '0' + n : '' + n; }
  function stampName() { var d = new Date(); return d.getFullYear() + '-' + pad2(d.getMonth() + 1) + '-' + pad2(d.getDate()); }

  /** Ảnh trang đã chỉnh trắng đen (PNG không mất điểm nào) + chạy KIỂM TRA MẤT NÉT cho trang này. */
  async function prepareProc(page) {
    var sig = sigOf(page), hit = procCache[page.id];
    if (hit && hit.sig === sig) return hit;
    var src = await NS.Loader.getSource(page.imageId);
    var crop = NS.Pipe.crop(src, page, { maxW: 2480 });
    var r = NS.Enhance.run(crop, NS.Ops.ensure(page));
    var blob = await blobOf(r.after, 'image/png');
    var e = { sig: sig, blob: blob, w: r.after.width, h: r.after.height, lossless: page.settings.mode === 'bold' };
    procCache[page.id] = e;
    State.updatePage(page.id, { loss: { smallN: r.loss.smallN, lostN: r.loss.lostN, pct: r.loss.pct, flag: r.loss.flag } });
    return e;
  }

  /** pages = các trang sẽ in (đúng thứ tự). Trả về danh sách tờ đã mã hóa JPEG/PNG. opts.only = chỉ làm trang có id này. */
  async function buildSheets(pages, ps, onProgress, opts) {
    opts = opts || {};
    var out = [], N = pages.length;
    for (var i = 0; i < N; i++) {
      var p = pages[i];
      if (opts.only && p.id !== opts.only) continue;
      var e = await prepareProc(p), bmp = await createImageBitmap(e.blob);
      var cv = NS.Sheet.compose(bmp, { scale: 1, ps: ps, n: i + 1, N: N, low: p.level === 'red', mode: p.settings.mode });
      if (bmp.close) bmp.close();
      var mime = e.lossless ? 'image/png' : 'image/jpeg';
      var blob = await blobOf(cv, mime, C.print.jpegQuality);
      out.push({ blob: blob, mime: mime, lossless: e.lossless, w: cv.width, h: cv.height, pageId: p.id });
      if (onProgress) onProgress(out.length, opts.only ? 1 : N);
      await tick();
    }
    return out;
  }
  async function buildTestSheets(ps) {
    var cv = NS.Sheet.testSheet(ps, 1, false);
    return [{ blob: await blobOf(cv, 'image/jpeg', 0.95), mime: 'image/jpeg', lossless: false, w: cv.width, h: cv.height }];
  }

  /** Tóm tắt trước khi in: số tờ + từng loại vấn đề. */
  function preflight(pages) {
    var r = { n: pages.length, green: 0, yellow: 0, red: 0, cut: 0, review: 0, loss: 0, problems: [] };
    pages.forEach(function (p, i) {
      var why = [];
      if (p.level === 'green') r.green++;
      else if (p.level === 'yellow') { r.yellow++; why.push('Tạm được, chữ nhỏ có thể khó đọc'); }
      else { r.red++; why.push('MỜ - có thể không đọc được số nhỏ'); }
      if (p.cut) { r.cut++; why.push('TRANG CỤT - thiếu một phần'); }
      if (p.status === 'review') { r.review++; why.push('Cần xem lại (tự cắt chưa chắc)'); }
      if (p.loss && p.loss.flag) { r.loss++; why.push('Có thể mất dấu chấm/nét nhỏ (' + p.loss.lostN + '/' + p.loss.smallN + ')'); }
      if (p.flags && p.flags.some(function (f) { return f.code === 'edge'; })) why.push('Chữ sát mép, có thể bị cắt');
      if (why.length) r.problems.push({ page: p, sheet: i + 1, reasons: why });
    });
    return r;
  }
  function pageLabel(p) { var img = State.getImage(p.imageId); return 'Hình ' + (img ? img.ordinal : '?') + (p.count > 1 ? ' trang ' + p.index + '/' + p.count : ''); }

  function download(blob, name) {
    var a = document.createElement('a'); a.href = URL.createObjectURL(blob); a.download = name;
    document.body.appendChild(a); a.click();
    setTimeout(function () { URL.revokeObjectURL(a.href); a.remove(); }, 1500);
  }

  // ---------- In trực tiếp: mỗi tờ = 1 ảnh đúng 210 x 297 mm, @page A4 lề 0 ----------
  function clearPrintRoot() {
    if (printRoot) { Array.prototype.forEach.call(printRoot.querySelectorAll('img'), function (im) { URL.revokeObjectURL(im.src); }); printRoot.remove(); printRoot = null; }
  }
  function buildPrintRoot(sheets) {
    clearPrintRoot();
    printRoot = document.createElement('div'); printRoot.id = 'printRoot';
    sheets.forEach(function (s) {
      var d = document.createElement('div'); d.className = 'print-sheet';
      var im = new Image(); im.src = URL.createObjectURL(s.blob); im.alt = '';
      d.appendChild(im); printRoot.appendChild(d);
    });
    document.body.appendChild(printRoot);
    return printRoot;
  }
  async function print(sheets) {
    var root = buildPrintRoot(sheets);
    await Promise.all(Array.prototype.map.call(root.querySelectorAll('img'), function (im) { return im.decode ? im.decode().catch(function () {}) : Promise.resolve(); }));
    window.addEventListener('afterprint', function () { clearPrintRoot(); }, { once: true });
    window.print();
  }

  async function savePdf(sheets, onProgress) {
    var blob = await NS.Pdf.build(sheets, onProgress);
    download(blob, 'Cat_A4_' + stampName() + '.pdf');
    return blob;
  }

  function safeName(s) { return String(s).replace(/[\\\/:*?"<>|\u0000-\u001f]/g, '_').trim() || 'hinh'; }
  function extOf(img) {
    var m = /\.(jpe?g|png|webp|bmp|gif)$/i.exec(img.name || '');
    if (m) return '';
    var t = (img.file && img.file.type) || '';
    return t === 'image/png' ? '.png' : (t === 'image/webp' ? '.webp' : '.jpg');
  }
  /** Bộ hồ sơ: PDF + anh_goc/ (nguyên byte, thêm số thứ tự 01_ 02_ ở đầu tên) + danh_sach.txt */
  async function saveZip(pages, sheets, onProgress) {
    var pdf = await NS.Pdf.build(sheets);
    var stamp = stampName();
    var entries = [{ name: 'Ho_so_' + stamp + '.pdf', blob: pdf }];
    var byImage = {};
    pages.forEach(function (p, i) { (byImage[p.imageId] = byImage[p.imageId] || []).push(i + 1); });
    var imgs = State.images.filter(function (m) { return byImage[m.id]; }).sort(function (a, b) { return a.ordinal - b.ordinal; });
    var lines = ['DANH SÁCH BỘ HỒ SƠ - ' + stamp, 'Ảnh gốc trong thư mục anh_goc -> số trang trong file PDF', ''];
    imgs.forEach(function (m) {
      var fname = pad2(m.ordinal) + '_' + safeName(m.name) + extOf(m);
      entries.push({ name: 'anh_goc/' + fname, blob: m.file });
      lines.push(fname + '  ->  trang ' + byImage[m.id].join(', ') + ' trong PDF');
    });
    lines.push('', 'Tổng: ' + pages.length + ' trang từ ' + imgs.length + ' hình. Ảnh gốc được chép nguyên vẹn, không nén thêm, không sửa.');
    entries.push({ name: 'danh_sach.txt', blob: new Blob(['﻿' + lines.join('\r\n') + '\r\n'], { type: 'text/plain;charset=utf-8' }) });
    var zip = await NS.Zip.build(entries, onProgress);
    download(zip, 'Bo_ho_so_' + stamp + '.zip');
    return zip;
  }

  NS.Export = {
    prepareProc: prepareProc, buildSheets: buildSheets, buildTestSheets: buildTestSheets, preflight: preflight, pageLabel: pageLabel,
    print: print, buildPrintRoot: buildPrintRoot, clearPrintRoot: clearPrintRoot, savePdf: savePdf, saveZip: saveZip, download: download,
    getProcBlob: function (id) { return procCache[id]; }, dropProc: function (id) { delete procCache[id]; }
  };
})();
