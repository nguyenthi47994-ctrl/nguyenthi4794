/* state.js - Danh sách hình, danh sách trang, trang đang chọn. Cài đặt nhỏ lưu bằng localStorage. */
(function () {
  var NS = window.CatA4 = window.CatA4 || {};

  // ---- Cài đặt nhỏ (luôn bọc try/catch vì có trình duyệt chặn localStorage) ----
  var Settings = {
    get: function (key, def) {
      try { var v = localStorage.getItem('catA4.' + key); return v === null ? def : JSON.parse(v); } catch (e) { return def; }
    },
    set: function (key, val) {
      try { localStorage.setItem('catA4.' + key, JSON.stringify(val)); } catch (e) { /* bỏ qua */ }
    }
  };
  NS.Settings = Settings;

  var images = [];     // {id, ordinal, name, width, height, type}
  var pages = [];      // thứ tự = thứ tự hiển thị / in
  var selectedId = null;
  var listeners = [];
  var nextImageId = 1, nextPageId = 1, nextOrdinal = 1;

  function emit(what) { for (var i = 0; i < listeners.length; i++) { try { listeners[i](what); } catch (e) { NS.Logger.error('Lỗi lắng nghe state', String(e)); } } }

  var State = {
    on: function (fn) { listeners.push(fn); },
    get images() { return images; },
    get pages() { return pages; },
    get selectedId() { return selectedId; },
    newImageId: function () { return nextImageId++; },
    newPageId: function () { return nextPageId++; },
    newOrdinal: function () { return nextOrdinal++; },
    addImage: function (img) { images.push(img); },
    getImage: function (id) { for (var i = 0; i < images.length; i++) if (images[i].id === id) return images[i]; return null; },
    removeImage: function (id) { images = images.filter(function (m) { return m.id !== id; }); },
    getPage: function (id) { for (var i = 0; i < pages.length; i++) if (pages[i].id === id) return pages[i]; return null; },
    pagesOfImage: function (imageId) { return pages.filter(function (p) { return p.imageId === imageId; }); },
    indexOfPage: function (id) { for (var i = 0; i < pages.length; i++) if (pages[i].id === id) return i; return -1; },
    addPages: function (list) {
      for (var i = 0; i < list.length; i++) pages.push(list[i]);
      if (selectedId === null && pages.length) selectedId = pages[0].id;
      emit('pages');
    },
    updatePage: function (id, patch) {
      var p = State.getPage(id); if (!p) return;
      for (var k in patch) if (Object.prototype.hasOwnProperty.call(patch, k)) p[k] = patch[k];
      emit('page:' + id);
    },
    removePage: function (id) {
      var idx = State.indexOfPage(id); if (idx < 0) return null;
      var removed = pages[idx];
      pages.splice(idx, 1);
      if (selectedId === id) selectedId = pages.length ? pages[Math.min(idx, pages.length - 1)].id : null;
      emit('pages');
      return removed;
    },
    select: function (id) {
      if (id === selectedId) return;
      selectedId = id; emit('select');
    },
    selectOffset: function (d) {
      if (!pages.length) return;
      var idx = State.indexOfPage(selectedId); if (idx < 0) idx = 0;
      var n = Math.max(0, Math.min(pages.length - 1, idx + d));
      State.select(pages[n].id);
    },
    insertPage: function (p, idx) { pages.splice(Math.max(0, Math.min(pages.length, idx)), 0, p); selectedId = p.id; emit('pages'); },
    movePage: function (id, newIdx) {
      var i = State.indexOfPage(id); if (i < 0) return;
      newIdx = Math.max(0, Math.min(pages.length - 1, newIdx)); if (newIdx === i) return;
      var p = pages.splice(i, 1)[0]; pages.splice(newIdx, 0, p); emit('pages');
    },
    imageCount: function () { var seen = {}, n = 0; pages.forEach(function (p) { if (!seen[p.imageId]) { seen[p.imageId] = 1; n++; } }); return n; },
    counters: function () { return { nextImageId: nextImageId, nextPageId: nextPageId, nextOrdinal: nextOrdinal }; },
    restore: function (data) {
      images = data.images; pages = data.pages;
      nextImageId = data.counters.nextImageId; nextPageId = data.counters.nextPageId; nextOrdinal = data.counters.nextOrdinal;
      selectedId = pages.length ? pages[0].id : null; emit('pages');
    },
    clearAll: function () { images = []; pages = []; selectedId = null; emit('pages'); },
    notify: function (what) { emit(what || 'pages'); }
  };
  NS.State = State;
})();
