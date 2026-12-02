/* ops.js - Các thao tác trên trang (xoay, xóa, đổi thứ tự, áp dụng cho tất cả...) có ghi vào hoàn tác. */
(function () {
  var NS = window.CatA4 = window.CatA4 || {};
  var State = NS.State, H = NS.History, Log = NS.Logger;
  var REMEMBER = ['mode', 'bold', 'color', 'saver', 'trimEdge'];
  var hooks = { pageChanged: function () {} };
  function clone(o) { return JSON.parse(JSON.stringify(o)); }

  var Ops = {
    hooks: hooks,
    ensure: function (p) { if (!p.settings) p.settings = NS.Enhance.defaults(); return p.settings; },

    /** Cài đặt cho trang mới = cài sẵn theo loại hình + (kiểu/độ đậm/màu/tiết kiệm mực/bỏ viền) của lần chỉnh gần nhất. */
    newSettings: function (type) {
      var base = Object.assign({}, NS.Enhance.defaults(), NS.CONFIG.presets[type] || {});
      var last = NS.Settings.get('last', null);
      if (last) REMEMBER.forEach(function (k) { if (last[k] !== undefined) base[k] = last[k]; });
      return base;
    },
    remember: function (st) { var o = {}; REMEMBER.forEach(function (k) { o[k] = st[k]; }); NS.Settings.set('last', o); },

    snap: function (p) {
      return { quad: clone(p.quad), rot: p.rot || 0, settings: clone(Ops.ensure(p)), manual: !!p.manual, method: p.method, methodInfo: clone(p.methodInfo || {}), settingsManual: !!p.settingsManual, selected: p.selected !== false };
    },
    applySnap: function (p, s) {
      p.quad = clone(s.quad); p.rot = s.rot; p.settings = clone(s.settings); p.manual = s.manual; p.method = s.method; p.methodInfo = clone(s.methodInfo);
      p.settingsManual = s.settingsManual; p.selected = s.selected;
    },
    /** Tính lại số liệu của trang (độ rõ, cờ cảnh báo, ảnh nhỏ...) rồi báo giao diện. */
    refresh: async function (pid) {
      var p = State.getPage(pid); if (!p) return;
      try {
        var src = await NS.Loader.getSource(p.imageId, pid === State.selectedId);
        State.updatePage(pid, NS.Loader.measure(p, src));
      } catch (e) { Log.error('Không tính lại được trang', String(e && e.stack || e)); }
      hooks.pageChanged(pid);
    },
    /** Ghi 1 bước hoàn tác cho thay đổi vừa làm trên trang pid (before = ảnh chụp trước khi sửa). */
    record: function (pid, before, label, key) {
      var p = State.getPage(pid); if (!p) return;
      var op = { label: label, key: key, pid: pid, before: before, after: Ops.snap(p) };
      op.merge = function (o) { op.after = o.after; };
      op.undo = async function () { var q = State.getPage(op.pid); if (!q) return; Ops.applySnap(q, op.before); await Ops.refresh(op.pid); State.notify('page:' + op.pid); };
      op.redo = async function () { var q = State.getPage(op.pid); if (!q) return; Ops.applySnap(q, op.after); await Ops.refresh(op.pid); State.notify('page:' + op.pid); };
      H.push(op);
    },
    rotate: async function (pid, delta) {
      var p = State.getPage(pid); if (!p) return;
      var before = Ops.snap(p);
      p.rot = (((p.rot || 0) + delta) % 360 + 360) % 360;
      Ops.record(pid, before, 'Xoay trang');
      await Ops.refresh(pid);
    },
    removeMany: function (ids, label) {
      var items = [];
      ids.forEach(function (id) { var i = State.indexOfPage(id); if (i >= 0) items.push({ page: State.getPage(id), idx: i }); });
      items.sort(function (a, b) { return a.idx - b.idx; });
      if (!items.length) return;
      for (var k = items.length - 1; k >= 0; k--) State.removePage(items[k].page.id);
      H.push({
        label: label || 'Xóa trang',
        undo: function () { items.forEach(function (it) { State.insertPage(it.page, it.idx); }); },
        redo: function () { items.forEach(function (it) { State.removePage(it.page.id); }); }
      });
    },
    move: function (pid, newIdx) {
      var from = State.indexOfPage(pid); if (from < 0) return;
      newIdx = Math.max(0, Math.min(State.pages.length - 1, newIdx)); if (newIdx === from) return;
      State.movePage(pid, newIdx);
      H.push({ label: 'Đổi thứ tự trang', undo: function () { State.movePage(pid, from); }, redo: function () { State.movePage(pid, newIdx); } });
    },
    /** Áp dụng cài đặt trắng đen cho nhiều trang. KHÔNG đụng 4 góc cắt (và giữ ô "bỏ viền" riêng từng trang). Trả về số trang đã đổi. */
    applySettingsTo: function (srcSettings, targets) {
      var olds = [], news = [];
      targets.forEach(function (p) {
        olds.push({ id: p.id, s: clone(Ops.ensure(p)), m: !!p.settingsManual, loss: p.loss });
        var ns = clone(srcSettings); ns.trimEdge = Ops.ensure(p).trimEdge; news.push({ id: p.id, s: ns });
      });
      function setAll(list, manual) {
        list.forEach(function (o) { var p = State.getPage(o.id); if (p) { p.settings = clone(o.s); p.settingsManual = manual === null ? o.m : manual; p.loss = manual === null ? o.loss : null; } });
        State.notify('pages'); hooks.pageChanged(State.selectedId);
      }
      setAll(news, false);
      H.push({ label: 'Áp dụng cho nhiều trang', undo: function () { setAll(olds, null); }, redo: function () { setAll(news, false); } });
      return targets.length;
    }
  };
  NS.Ops = Ops;
})();
