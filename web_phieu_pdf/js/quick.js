/* ===== Xem nhanh: toàn màn hình, lăn chuột để lướt qua từng phiếu =====
   - Hiện "tờ in" đã cắt trắng thừa, nắn thẳng, đen trắng, phóng lấp đầy màn hình.
   - Xử lý trước các phiếu kế bên để lăn chuột là chuyển ngay.
   - Chỉ xem và tick in / xoay; mọi thay đổi được trả lại danh sách chính. */
var Quick = (function () {
  'use strict';

  var Q = CONFIG.quick;
  var $ = function (id) { return document.getElementById(id); };
  var ctx = null;          // { items(), optsFor(item), setSel(item, v), rotate(item, d), onClose(idx) }
  var idx = 0, isOpen = false, showOrig = false;
  var cache = {};          // id -> { key, canvas, info }
  var failed = {};         // id -> true (đã lỗi, không thử lại liên tục)
  var inflight = null;     // id đang xử lý
  var acc = 0, lock = false, flashTimer = null;

  function items() { return ctx.items(); }
  function curItem() { return items()[idx]; }
  function tick() { return new Promise(function (r) { setTimeout(r, 0); }); }

  function keyOf(item) {
    var o = ctx.optsFor(item);
    return [o.rot, o.deskew ? 1 : 0, o.margin, o.bind ? 1 : 0, o.align, o.bw.level, o.bw.thick].join('|');
  }

  /* dựng 1 phiếu: tờ A4 -> đen trắng -> chỉ lấy vùng nội dung */
  function build(item) {
    var o = ctx.optsFor(item);
    return Sheet.renderFull(item, o).then(function (r) {
      return tick().then(function () {
        var prep = Bw.prepare(r.out), rc = r.info.rect;
        var x = Math.max(0, Math.floor(rc.x)), y = Math.max(0, Math.floor(rc.y));
        var w = Math.min(prep.w - x, Math.ceil(rc.w)), h = Math.min(prep.h - y, Math.ceil(rc.h));
        var g = Bw.gray(prep, o.bw, { x: x, y: y, w: w, h: h });
        return { canvas: Bw.toCanvas(g, w, h), info: r.info };
      });
    });
  }

  /* ---------- vẽ ---------- */
  function room() {
    var st = $('qvStage');
    return { w: Math.max(200, st.clientWidth - 130), h: Math.max(200, st.clientHeight - 24) };
  }

  function paint(entry) {
    var c = $('qvCanvas'), r = room();
    var sc = Math.min(r.w / entry.canvas.width, r.h / entry.canvas.height, Q.maxUpscale);
    var cssW = Math.round(entry.canvas.width * sc), cssH = Math.round(entry.canvas.height * sc);
    var dpr = window.devicePixelRatio || 1;
    c.width = Math.round(cssW * dpr); c.height = Math.round(cssH * dpr);
    c.style.width = cssW + 'px'; c.style.height = cssH + 'px';
    var g = c.getContext('2d');
    g.imageSmoothingEnabled = true; g.imageSmoothingQuality = 'high';
    g.drawImage(entry.canvas, 0, 0, c.width, c.height);
    c.classList.remove('dim');
    $('qvLoad').hidden = true;
  }

  function paintOrig(item) {
    var c = $('qvCanvas'), r = room();
    $('qvLoad').hidden = false;
    Viewer.baseSize(item).then(function (b) {
      if (curItem() !== item || !showOrig) return;
      var w = Math.min(r.w, r.h * b.w / b.h);
      return Viewer.drawMain(item, c, w).then(function (res) {
        if (!res.skipped && curItem() === item && showOrig) { c.classList.remove('dim'); $('qvLoad').hidden = true; }
      });
    }).catch(function (err) { Log.error('Xem nhanh, lỗi vẽ bản gốc: ' + (err && err.message ? err.message : err)); });
  }

  function chip(text, kind) {
    var s = document.createElement('span');
    s.className = 'chip ' + (kind || ''); s.textContent = text;
    $('qvChips').appendChild(s);
  }

  function updateBar() {
    var it = curItem(), n = items().length;
    $('qvTitle').textContent = 'Phiếu ' + (idx + 1) + '/' + n + ' · ' + it.title + (it.pageCount > 1 ? ' · trang ' + it.pageNo + '/' + it.pageCount : '');
    $('qvChips').innerHTML = '';
    if (it.sel) chip('✔ Sẽ in' + ((it.copies || 1) > 1 ? ' × ' + it.copies + ' bản' : ''), 'ok');
    else chip('✖ Không in', 'off');
    if (it.rot) chip('↻ ' + (it.rot * 90) + '°');
    if (showOrig) chip('Đang xem bản gốc (không phải tờ in)', 'warn');
    else {
      var e = cache[it.id];
      if (e && e.key === keyOf(it)) {
        var ws = Printer.warnsOf(e.info, ctx.optsFor(it).deskew);
        ws.forEach(function (w) { chip('⚠ ' + w, 'warn'); });
      }
    }
    $('qvPrev').disabled = idx <= 0;
    $('qvNext').disabled = idx >= n - 1;
  }

  /* ---------- xử lý trước các phiếu kế bên ---------- */
  function pump() {
    if (!isOpen || inflight !== null) return;
    var order = [0, 1, -1, 2, -2], i, j, it, e;
    for (i = 0; i < order.length; i++) {
      if (Math.abs(order[i]) > Q.keep) continue;
      j = idx + order[i]; it = items()[j];
      if (!it || failed[it.id]) continue;
      e = cache[it.id];
      if (e && e.key === keyOf(it)) continue;
      start(it); return;
    }
  }

  function start(item) {
    inflight = item.id;
    var key = keyOf(item);
    build(item).then(function (r) {
      inflight = null;
      if (!isOpen) return;
      cache[item.id] = { key: key, canvas: r.canvas, info: r.info };
      var cur = curItem();
      if (cur && cur.id === item.id) {
        if (!showOrig) paint(cache[item.id]);
        updateBar();
      }
      prune();
      pump();
    }).catch(function (err) {
      inflight = null;
      failed[item.id] = true;
      Log.error('Xem nhanh, lỗi xử lý phiếu: ' + (err && err.message ? err.message : err));
      var cur = curItem();
      if (cur && cur.id === item.id) { $('qvLoad').textContent = 'Không xử lý được phiếu này (xem log.txt)'; }
      pump();
    });
  }

  function prune() {
    var keep = {};
    for (var d = -Q.keep - 1; d <= Q.keep + 1; d++) { var it = items()[idx + d]; if (it) keep[it.id] = true; }
    Object.keys(cache).forEach(function (k) { if (!keep[k]) delete cache[k]; });
  }

  /* ---------- hiển thị phiếu số i ---------- */
  function show(i) {
    var n = items().length;
    if (i < 0 || i >= n) { flash(i < 0 ? 'Đây là phiếu đầu tiên' : 'Đã hết, đây là phiếu cuối cùng'); return; }
    idx = i;
    var it = curItem(), e = cache[it.id];
    updateBar();
    $('qvLoad').textContent = 'Đang xử lý…';
    if (showOrig) { paintOrig(it); pump(); return; }
    if (e && e.key === keyOf(it)) { paint(e); }
    else { $('qvCanvas').classList.add('dim'); $('qvLoad').hidden = false; }
    pump();
  }

  function flash(msg) {
    var f = $('qvFlash');
    f.textContent = msg; f.hidden = false;
    clearTimeout(flashTimer);
    flashTimer = setTimeout(function () { f.hidden = true; }, 1100);
  }

  function step(d) { show(idx + d); }

  /* ---------- mở / đóng ---------- */
  function open(c, start0) {
    ctx = c; isOpen = true; showOrig = false; failed = {}; cache = {}; inflight = null; acc = 0; lock = false;
    $('qv').hidden = false;
    document.body.style.overflow = 'hidden';
    show(Math.max(0, Math.min(items().length - 1, start0 || 0)));
  }

  function close() {
    if (!isOpen) return;
    isOpen = false;
    $('qv').hidden = true;
    document.body.style.overflow = '';
    var i = idx;
    cache = {}; Viewer.cancelMain();
    var c = $('qvCanvas'); c.width = 1; c.height = 1;
    ctx.onClose(i);
  }

  /* ---------- sự kiện ---------- */
  $('qvClose').addEventListener('click', close);
  $('qvPrev').addEventListener('click', function () { step(-1); });
  $('qvNext').addEventListener('click', function () { step(1); });

  $('qv').addEventListener('wheel', function (e) {
    e.preventDefault();
    if (lock) return;
    acc += (e.deltaMode === 1 ? e.deltaY * 33 : e.deltaY);
    if (Math.abs(acc) >= Q.wheelStep) {
      step(acc > 0 ? 1 : -1);
      acc = 0; lock = true;
      setTimeout(function () { lock = false; acc = 0; }, Q.wheelLockMs);
    }
  }, { passive: false });

  window.addEventListener('keydown', function (e) {
    if (!isOpen) return;
    if (e.ctrlKey || e.metaKey || e.altKey) return;
    var k = e.key, it = curItem(), handled = true;
    if (k === 'Escape' || k === 'Enter') close();
    else if (k === 'ArrowLeft' || k === 'ArrowUp' || k === 'PageUp') step(-1);
    else if (k === 'ArrowRight' || k === 'ArrowDown' || k === 'PageDown') step(1);
    else if (k === 'Home') show(0);
    else if (k === 'End') show(items().length - 1);
    else if (k === ' ' || k === 'Spacebar') { ctx.setSel(it, !it.sel); updateBar(); }
    else if (k === 'r') { ctx.rotate(it, 1); show(idx); }
    else if (k === 'R') { ctx.rotate(it, -1); show(idx); }
    else if (k === 'g' || k === 'G') { showOrig = !showOrig; show(idx); }
    else handled = false;
    if (handled) { e.preventDefault(); e.stopImmediatePropagation(); }
  }, true);

  var rsz = null;
  window.addEventListener('resize', function () {
    if (!isOpen) return;
    clearTimeout(rsz);
    rsz = setTimeout(function () { show(idx); }, 150);
  });

  return { open: open, close: close, isOpen: function () { return isOpen; } };
})();
