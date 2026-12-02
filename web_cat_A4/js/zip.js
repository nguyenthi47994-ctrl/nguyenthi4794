/* zip.js - Viết file ZIP "lưu trữ" (KHÔNG nén thêm): ảnh gốc được chép nguyên từng byte. */
(function () {
  var NS = window.CatA4 = window.CatA4 || {};
  var table = null;
  function crcTable() { if (table) return table; table = new Uint32Array(256); for (var n = 0; n < 256; n++) { var c = n; for (var k = 0; k < 8; k++) c = c & 1 ? 0xEDB88320 ^ (c >>> 1) : c >>> 1; table[n] = c >>> 0; } return table; }
  function crc32(u8) { var t = crcTable(), c = 0xFFFFFFFF; for (var i = 0; i < u8.length; i++) c = t[(c ^ u8[i]) & 0xFF] ^ (c >>> 8); return (c ^ 0xFFFFFFFF) >>> 0; }
  function u16(v) { return [v & 255, (v >> 8) & 255]; }
  function u32(v) { return [v & 255, (v >>> 8) & 255, (v >>> 16) & 255, (v >>> 24) & 255]; }
  var enc = new TextEncoder();

  /** entries: [{name, blob}]. Trả về Blob ZIP. */
  async function build(entries, onProgress) {
    var now = new Date();
    var dosTime = (now.getHours() << 11) | (now.getMinutes() << 5) | (now.getSeconds() >> 1);
    var dosDate = ((now.getFullYear() - 1980) << 9) | ((now.getMonth() + 1) << 5) | now.getDate();
    var parts = [], central = [], pos = 0;
    for (var i = 0; i < entries.length; i++) {
      var e = entries[i], data = new Uint8Array(await e.blob.arrayBuffer()), name = enc.encode(e.name), crc = crc32(data);
      var local = new Uint8Array([].concat(u32(0x04034b50), u16(20), u16(0x0800), u16(0), u16(dosTime), u16(dosDate), u32(crc), u32(data.length), u32(data.length), u16(name.length), u16(0)));
      parts.push(local, name, data);
      central.push({ name: name, crc: crc, size: data.length, offset: pos });
      pos += local.length + name.length + data.length;
      if (onProgress) onProgress(i + 1, entries.length);
      await new Promise(function (r) { setTimeout(r, 0); });
    }
    var cdStart = pos, cdSize = 0;
    central.forEach(function (c) {
      var h = new Uint8Array([].concat(u32(0x02014b50), u16(20), u16(20), u16(0x0800), u16(0), u16(dosTime), u16(dosDate), u32(c.crc), u32(c.size), u32(c.size), u16(c.name.length), u16(0), u16(0), u16(0), u16(0), u32(0), u32(c.offset)));
      parts.push(h, c.name); cdSize += h.length + c.name.length;
    });
    parts.push(new Uint8Array([].concat(u32(0x06054b50), u16(0), u16(0), u16(central.length), u16(central.length), u32(cdSize), u32(cdStart), u16(0))));
    return new Blob(parts, { type: 'application/zip' });
  }
  NS.Zip = { build: build };
})();
