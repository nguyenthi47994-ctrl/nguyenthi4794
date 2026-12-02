/* pdf.js - Viết file PDF tối giản (không cần thư viện): mỗi trang = đúng khổ A4, 1 ảnh phủ kín tờ.
 * Ảnh xám/có nhiều mức xám: JPEG. Ảnh đen trắng thuần ("Chữ đậm"): xám 8 bit nén Flate (không mất điểm nào). */
(function () {
  var NS = window.CatA4 = window.CatA4 || {};
  var PW = 595.2756, PH = 841.8898;
  var enc = new TextEncoder();

  async function deflate(u8) {
    var cs = new CompressionStream('deflate');
    var stream = new Blob([u8]).stream().pipeThrough(cs);
    return new Uint8Array(await new Response(stream).arrayBuffer());
  }

  /** sheets: [{blob, mime, lossless, w, h}] theo đúng thứ tự tờ. Trả về Blob PDF. */
  async function build(sheets, onProgress) {
    var chunks = [], pos = 0, offsets = {};
    function add(b) { chunks.push(b); pos += (b.byteLength !== undefined ? b.byteLength : b.size); }
    function addStr(s) { add(enc.encode(s)); }
    function obj(id) { offsets[id] = pos; addStr(id + ' 0 obj\n'); }
    var n = sheets.length, kids = [];
    for (var i = 0; i < n; i++) kids.push((3 + 3 * i) + ' 0 R');

    add(new Uint8Array([0x25, 0x50, 0x44, 0x46, 0x2D, 0x31, 0x2E, 0x34, 0x0A, 0x25, 0xE2, 0xE3, 0xCF, 0xD3, 0x0A]));
    obj(1); addStr('<< /Type /Catalog /Pages 2 0 R >>\nendobj\n');
    obj(2); addStr('<< /Type /Pages /Count ' + n + ' /Kids [' + kids.join(' ') + '] >>\nendobj\n');

    for (var k = 0; k < n; k++) {
      var sh = sheets[k], pid = 3 + 3 * k, cid = pid + 1, iid = pid + 2;
      var imgBytes, dict;
      if (sh.lossless && typeof CompressionStream !== 'undefined') {
        var bmp = await createImageBitmap(sh.blob);
        var c = NS.Warp.newCanvas(bmp.width, bmp.height), cx = c.getContext('2d', { willReadFrequently: true });
        cx.drawImage(bmp, 0, 0); if (bmp.close) bmp.close();
        var d = cx.getImageData(0, 0, c.width, c.height).data, gray = new Uint8Array(c.width * c.height);
        for (var q = 0, j = 0; q < gray.length; q++, j += 4) gray[q] = d[j];
        imgBytes = await deflate(gray);
        dict = '<< /Type /XObject /Subtype /Image /Width ' + c.width + ' /Height ' + c.height + ' /ColorSpace /DeviceGray /BitsPerComponent 8 /Filter /FlateDecode /Length ' + imgBytes.length + ' >>';
      } else {
        imgBytes = new Uint8Array(await sh.blob.arrayBuffer());
        dict = '<< /Type /XObject /Subtype /Image /Width ' + sh.w + ' /Height ' + sh.h + ' /ColorSpace /DeviceRGB /BitsPerComponent 8 /Filter /DCTDecode /Length ' + imgBytes.length + ' >>';
      }
      obj(pid);
      addStr('<< /Type /Page /Parent 2 0 R /MediaBox [0 0 ' + PW + ' ' + PH + '] /Resources << /XObject << /Im0 ' + iid + ' 0 R >> >> /Contents ' + cid + ' 0 R >>\nendobj\n');
      var content = 'q ' + PW + ' 0 0 ' + PH + ' 0 0 cm /Im0 Do Q';
      obj(cid); addStr('<< /Length ' + content.length + ' >>\nstream\n' + content + '\nendstream\nendobj\n');
      obj(iid); addStr(dict + '\nstream\n'); add(imgBytes); addStr('\nendstream\nendobj\n');
      if (onProgress) onProgress(k + 1, n);
      await new Promise(function (r) { setTimeout(r, 0); });
    }
    var total = 3 + 3 * n, xrefPos = pos, x = 'xref\n0 ' + total + '\n0000000000 65535 f \n';
    for (var id = 1; id < total; id++) x += ('0000000000' + offsets[id]).slice(-10) + ' 00000 n \n';
    addStr(x + 'trailer\n<< /Size ' + total + ' /Root 1 0 R >>\nstartxref\n' + xrefPos + '\n%%EOF\n');
    return new Blob(chunks, { type: 'application/pdf' });
  }
  NS.Pdf = { build: build };
})();
