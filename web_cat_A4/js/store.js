/* store.js - Lưu lịch sử trong trình duyệt (IndexedDB): ảnh gốc + 4 góc + cài đặt. Tắt web mở lại vẫn còn.
 * Dữ liệu CHỈ nằm trên máy này, trong trình duyệt này. Ảnh gốc chỉ được đọc, không bao giờ bị sửa. */
(function () {
  var NS = window.CatA4 = window.CatA4 || {};
  var DB = null, stored = {}, timer = null, saving = false, again = false;

  function open() {
    return new Promise(function (res) {
      try {
        var rq = indexedDB.open('catA4', 1);
        rq.onupgradeneeded = function () { var d = rq.result; d.createObjectStore('images', { keyPath: 'id' }); d.createObjectStore('pages', { keyPath: 'id' }); d.createObjectStore('meta', { keyPath: 'key' }); };
        rq.onsuccess = function () { DB = rq.result; res(true); };
        rq.onerror = function () { res(false); };
        rq.onblocked = function () { res(false); };
      } catch (e) { res(false); }
    });
  }
  function done(t) { return new Promise(function (res, rej) { t.oncomplete = function () { res(); }; t.onerror = function () { rej(t.error); }; t.onabort = function () { rej(t.error); }; }); }
  function reqP(r) { return new Promise(function (res, rej) { r.onsuccess = function () { res(r.result); }; r.onerror = function () { rej(r.error); }; }); }

  var Store = {
    ok: false, onSaved: null,
    init: async function () { Store.ok = await open(); if (!Store.ok) NS.Logger.warn('Không mở được kho lưu lịch sử (trình duyệt chặn?)'); return Store.ok; },
    saveSoon: function () { if (!Store.ok) return; clearTimeout(timer); timer = setTimeout(Store.save, 800); },
    save: async function () {
      if (!Store.ok) return;
      if (saving) { again = true; return; }
      saving = true;
      try {
        var S = NS.State, imgs = S.images.slice(), pages = S.pages.slice();
        var t = DB.transaction(['images', 'pages', 'meta'], 'readwrite');
        var si = t.objectStore('images'), sp = t.objectStore('pages'), sm = t.objectStore('meta');
        var keep = {}; imgs.forEach(function (m) { keep[m.id] = 1; });
        imgs.forEach(function (m) {
          if (!stored[m.id]) si.put({ id: m.id, ordinal: m.ordinal, name: m.name, width: m.width, height: m.height, type: m.type, bytes: m.bytes, blob: m.file });
        });
        Object.keys(stored).forEach(function (id) { if (!keep[id]) si.delete(+id); });
        sp.clear();
        pages.forEach(function (p, i) { var rec = JSON.parse(JSON.stringify(p)); rec.seq = i; sp.put(rec); });
        sm.put({ key: 'counters', value: S.counters() });
        await done(t);
        stored = {}; imgs.forEach(function (m) { stored[m.id] = 1; });
        if (Store.onSaved) Store.onSaved();
      } catch (e) { NS.Logger.error('Lưu lịch sử bị lỗi', String(e && e.message || e)); }
      saving = false;
      if (again) { again = false; Store.saveSoon(); }
    },
    /** Trả về {images, pages, counters} hoặc null nếu kho trống. */
    load: async function () {
      if (!Store.ok) return null;
      try {
        var t = DB.transaction(['images', 'pages', 'meta'], 'readonly');
        var imgs = await reqP(t.objectStore('images').getAll()), pgs = await reqP(t.objectStore('pages').getAll()), c = await reqP(t.objectStore('meta').get('counters'));
        if (!pgs.length || !c) return null;
        pgs.sort(function (a, b) { return a.seq - b.seq; });
        var images = imgs.map(function (m) { return { id: m.id, ordinal: m.ordinal, name: m.name, width: m.width, height: m.height, type: m.type, bytes: m.bytes, file: m.blob }; });
        images.forEach(function (m) { stored[m.id] = 1; });
        return { images: images, pages: pgs, counters: c.value };
      } catch (e) { NS.Logger.error('Đọc lịch sử bị lỗi', String(e && e.message || e)); return null; }
    },
    clear: async function () {
      if (!Store.ok) return;
      try { var t = DB.transaction(['images', 'pages', 'meta'], 'readwrite'); t.objectStore('images').clear(); t.objectStore('pages').clear(); t.objectStore('meta').clear(); await done(t); stored = {}; }
      catch (e) { NS.Logger.error('Xóa lịch sử bị lỗi', String(e && e.message || e)); }
    },
    usage: async function () {
      try { if (navigator.storage && navigator.storage.estimate) { var e = await navigator.storage.estimate(); return e.usage || 0; } } catch (x) { /* bỏ qua */ }
      return null;
    }
  };
  NS.Store = Store;
})();
