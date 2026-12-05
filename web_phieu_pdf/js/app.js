/* ===== Điều khiển chính: nạp file, danh sách, chuyển trang, xem tờ in, phóng to/thu nhỏ ===== */
(function () {
  'use strict';

  var $ = function (id) { return document.getElementById(id); };

  var A4PT = { w: 595.276, h: 841.89 };   // khổ A4 tính bằng điểm (pt)

  var items = [];            // danh sách trang
  var cur = -1;              // vị trí trang đang xem
  var zoomMode = 'fit';      // 'fit' | 'fitw' | 'manual'
  var manualWidth = 700;     // bề rộng khi chỉnh tay (px)
  var busy = false;          // đang nạp file
  var redrawSeq = 0;         // chống vẽ chồng

  /* Cài đặt: KHÔNG nhớ giữa các lần mở web, mỗi lần mở là mặc định */
  var settings = {
    view: 'sheet',                         // 'sheet' = tờ in A4, 'orig' = bản gốc
    deskew: true,
    margin: CONFIG.print.defaultMargin,
    align: 'giua',
    bind: false,
    lens: false,
    level: CONFIG.bw.defaultLevel,       // độ đậm 1..5
    thick: CONFIG.bw.defaultThick        // nét chữ 0..2
  };

  var el = {
    btnAdd: $('btnAdd'), btnClear: $('btnClear'), btnLog: $('btnLog'), fileInput: $('fileInput'),
    thumbs: $('thumbs'), countBadge: $('countBadge'),
    btnPrev: $('btnPrev'), btnNext: $('btnNext'), pageInfo: $('pageInfo'), docTitle: $('docTitle'),
    btnZoomIn: $('btnZoomIn'), btnZoomOut: $('btnZoomOut'), btnFit: $('btnFit'), btnFitW: $('btnFitW'),
    zoomLabel: $('zoomLabel'),
    optbar: $('optbar'), viewSheet: $('viewSheet'), viewOrig: $('viewOrig'),
    btnPrint: $('btnPrint'), selAll: $('selAll'), selNone: $('selNone'), selCount: $('selCount'),
    optbar2: $('optbar2'), lvlDown: $('lvlDown'), lvlUp: $('lvlUp'), lvlLabel: $('lvlLabel'),
    optThick: $('optThick'), btnTest: $('btnTest'),
    btnRotL: $('btnRotL'), btnRotR: $('btnRotR'), optDeskew: $('optDeskew'),
    optMargin: $('optMargin'), optAlign: $('optAlign'), optBind: $('optBind'), btnLens: $('btnLens'),
    stage: $('stage'), empty: $('empty'), paperBox: $('paperBox'), mainCanvas: $('mainCanvas'),
    loading: $('loading'), statusText: $('statusText'), chips: $('chips'),
    dropveil: $('dropveil'), verText: $('verText')
  };

  el.verText.textContent = CONFIG.version;
  document.title = 'Phiếu PDF ' + CONFIG.version + ' - Xem nhanh & In A4';

  /* điền ô chọn lề từ cấu hình */
  Object.keys(CONFIG.print.margins).forEach(function (key) {
    var o = document.createElement('option');
    o.value = key; o.textContent = CONFIG.print.margins[key].label;
    if (key === settings.margin) o.selected = true;
    el.optMargin.appendChild(o);
  });
  CONFIG.bw.thickLabels.forEach(function (label, i) {
    var o = document.createElement('option');
    o.value = i; o.textContent = label;
    if (i === settings.thick) o.selected = true;
    el.optThick.appendChild(o);
  });
  el.optBind.parentNode.title = 'Chừa thêm ' + CONFIG.print.bindMm + ' mm lề bên trái để bấm lỗ, đóng tập';

  Lens.init(el.paperBox, el.mainCanvas);

  function fmt(n, d) { return n.toFixed(d).replace('.', ','); }

  /* ---------- thông báo ---------- */
  function status(msg, isError) {
    el.statusText.textContent = msg;
    el.statusText.className = isError ? 'err' : '';
  }

  function toast(msg, isError) {
    var t = document.createElement('div');
    t.className = 'toast' + (isError ? ' toast-err' : '');
    t.textContent = msg;
    document.body.appendChild(t);
    setTimeout(function () { t.classList.add('show'); }, 10);
    setTimeout(function () { t.classList.remove('show'); setTimeout(function () { t.remove(); }, 300); }, isError ? 6000 : 3000);
  }

  /* dải thông tin dưới đáy: kết quả xử lý của trang đang xem */
  function setChips(list) {
    el.chips.innerHTML = '';
    list.forEach(function (c) {
      var s = document.createElement('span');
      s.className = 'chip ' + (c.kind || '');
      s.textContent = c.text;
      if (c.title) s.title = c.title;
      el.chips.appendChild(s);
    });
  }

  function showInfo(info) {
    var chips = [];
    if (info.blank) {
      chips.push({ text: '⚠ Trang gần như trắng', kind: 'warn', title: 'Không thấy chữ hay nét kẻ nào. In cả trang nguyên bản.' });
    }
    if (settings.deskew) {
      if (info.applied === 0) chips.push({ text: 'Không nghiêng', kind: 'ok' });
      else chips.push({ text: 'Đã nắn thẳng ' + fmt(Math.abs(info.applied), 2) + '° (xoay ' + (info.applied > 0 ? 'phải' : 'trái') + ')', kind: 'ok' });
    } else if (Math.abs(info.detected) >= 0.3) {
      chips.push({ text: '⚠ Đang nghiêng ' + fmt(Math.abs(info.detected), 2) + '° (chưa nắn)', kind: 'warn' });
    } else {
      chips.push({ text: 'Nắn thẳng: tắt' });
    }
    chips.push({ text: 'Đen trắng: đậm ' + settings.level + ', nét ' + CONFIG.bw.thickLabels[settings.thick].toLowerCase(), title: 'Đây là hình sẽ in ra' });
    chips.push({ text: 'Phóng ×' + fmt(info.scale, 2), title: 'So với bản scan 300 dpi. Dưới 1 là thu nhỏ nhẹ để có lề.' });
    chips.push({ text: 'Vùng cắt ' + Math.round(info.cropWmm) + '×' + Math.round(info.cropHmm) + ' mm' });
    if (info.edges && info.edges.length) chips.push({ text: 'Bỏ viền đen: ' + info.edges.join(', '), title: 'Viền đen sát mép giấy do máy scan' });
    if (info.strayWarn) chips.push({ text: '⚠ Có nét đậm nằm ngoài vùng cắt (' + info.stray + ') – hãy xem Bản gốc', kind: 'warn' });
    else if (!info.blank) chips.push({ text: '✔ Không mất nét', kind: 'ok', title: 'Không có chữ/nét đậm nào bị cắt bỏ' });
    if (info.bgLow) chips.push({ text: '⚠ Nền tối', kind: 'warn', title: 'Nền giấy tối bất thường, kiểm tra bản gốc' });
    setChips(chips);
  }

  /* ---------- hàng đợi vẽ hình nhỏ (vẽ lần lượt cho mượt) ---------- */
  var thumbQueue = [];
  var thumbRunning = false;

  function pumpThumbs() {
    if (thumbRunning) return;
    var job = thumbQueue.shift();
    if (!job) return;
    thumbRunning = true;
    if (!job.item || items.indexOf(job.item) === -1) { thumbRunning = false; pumpThumbs(); return; }
    Viewer.drawThumb(job.item, job.canvas).then(function () {
      var card = job.canvas.closest('.thumb');
      if (card) card.classList.add('ready');
    }).catch(function (err) {
      Log.error('Lỗi vẽ hình nhỏ: ' + (err && err.message ? err.message : err));
    }).then(function () {
      thumbRunning = false;
      pumpThumbs();
    });
  }

  var io = ('IntersectionObserver' in window) ? new IntersectionObserver(function (entries) {
    entries.forEach(function (en) {
      if (!en.isIntersecting) return;
      var c = en.target;
      io.unobserve(c);
      var item = c._item;
      if (item) { thumbQueue.push({ item: item, canvas: c }); pumpThumbs(); }
    });
  }, { root: el.thumbs, rootMargin: '300px' }) : null;

  /* ---------- danh sách bên trái ---------- */
  function renderList() {
    el.thumbs.innerHTML = '';
    thumbQueue = [];
    items.forEach(function (item, idx) {
      var card = document.createElement('div');
      card.className = 'thumb' + (idx === cur ? ' active' : '');
      card.dataset.idx = idx;

      var num = document.createElement('div');
      num.className = 'thumb-num';
      num.textContent = idx + 1;

      var del = document.createElement('button');
      del.className = 'thumb-del';
      del.type = 'button';
      del.title = 'Bỏ trang này khỏi danh sách (không xóa file gốc)';
      del.textContent = '×';
      del.addEventListener('click', function (e) { e.stopPropagation(); removeAt(items.indexOf(item)); });

      var rot = document.createElement('div');
      rot.className = 'thumb-rot';
      rot.hidden = !item.rot;
      rot.textContent = '↻ ' + ((item.rot || 0) * 90) + '°';
      item._rotEl = rot;

      var chk = document.createElement('input');
      chk.type = 'checkbox';
      chk.className = 'thumb-chk';
      chk.checked = !!item.sel;
      chk.title = 'Tick để in trang này';
      chk.addEventListener('click', function (e) { e.stopPropagation(); });
      chk.addEventListener('change', function () { item.sel = chk.checked; card.classList.toggle('picked', item.sel); updateSel(); });
      card.classList.toggle('picked', !!item.sel);

      var frame = document.createElement('div');
      frame.className = 'thumb-frame';
      var cv = document.createElement('canvas');
      cv._item = item;
      frame.appendChild(cv);

      var cap = document.createElement('div');
      cap.className = 'thumb-cap';
      var t1 = document.createElement('div');
      t1.className = 'cap-title';
      t1.textContent = item.title;
      var t2 = document.createElement('div');
      t2.className = 'cap-sub';
      t2.textContent = item.pageCount > 1 ? ('Trang ' + item.pageNo + '/' + item.pageCount) : '1 trang';
      cap.appendChild(t1); cap.appendChild(t2);

      card.appendChild(num); card.appendChild(chk); card.appendChild(del); card.appendChild(rot); card.appendChild(frame); card.appendChild(cap);
      card.addEventListener('click', function () { select(items.indexOf(item)); });
      el.thumbs.appendChild(card);

      if (io) io.observe(cv);
      else { thumbQueue.push({ item: item, canvas: cv }); }
    });
    if (!io) pumpThumbs();
    el.countBadge.textContent = items.length;
    updateSel();
  }

  function selected() { return items.filter(function (x) { return x.sel; }); }

  function updateSel() {
    var n = selected().length;
    el.selCount.textContent = items.length ? ('In ' + n + '/' + items.length + ' trang') : '–';
    el.btnPrint.disabled = !items.length;
  }

  function markActive() {
    var cards = el.thumbs.children;
    for (var i = 0; i < cards.length; i++) cards[i].classList.toggle('active', i === cur);
    var a = cards[cur];
    if (a && a.scrollIntoView) a.scrollIntoView({ block: 'nearest' });
  }

  /* ---------- khung xem chính ---------- */
  function availSize() {
    var cs = getComputedStyle(el.stage);
    var padX = parseFloat(cs.paddingLeft) + parseFloat(cs.paddingRight);
    var padY = parseFloat(cs.paddingTop) + parseFloat(cs.paddingBottom);
    return { w: Math.max(100, el.stage.clientWidth - padX), h: Math.max(100, el.stage.clientHeight - padY) };
  }

  function currentWidth(base) {
    var av = availSize();
    var w;
    if (zoomMode === 'fit') w = Math.min(av.w, av.h * base.w / base.h);
    else if (zoomMode === 'fitw') w = av.w;
    else w = manualWidth;
    var minW = base.w * (4 / 3) * CONFIG.zoomMin;
    var maxW = base.w * (4 / 3) * CONFIG.zoomMax;
    return Math.max(minW, Math.min(maxW, w));
  }

  function setZoomLabel(base, w) {
    manualWidth = w;                                      // để + và − bắt đầu từ cỡ đang thấy
    el.zoomLabel.textContent = Math.round(w / (base.w * 4 / 3) * 100) + '%';
  }

  function failDraw(err) {
    el.loading.hidden = true;
    Log.error('Lỗi vẽ trang: ' + (err && err.message ? err.message : err));
    status('Không vẽ được trang này. Bấm "Tải log.txt" rồi gửi Claude.', true);
  }

  var redrawTimer = null;

  function redraw() {
    var item = items[cur];
    if (!item) return;
    var seq = ++redrawSeq;
    if (settings.view === 'orig') redrawOrig(item, seq);
    else redrawSheet(item, seq);
  }

  function redrawOrig(item, seq) {
    Lens.setSource(null);
    setChips([{ text: 'Đang xem bản scan gốc (chưa xử lý, không phải tờ sẽ in)' }]);
    Viewer.baseSize(item).then(function (base) {
      if (seq !== redrawSeq) return;
      var w = currentWidth(base);
      setZoomLabel(base, w);
      el.loading.textContent = 'Đang vẽ trang…';
      el.loading.hidden = false;
      return Viewer.drawMain(item, el.mainCanvas, w).then(function (r) {
        if (!r.skipped && seq === redrawSeq) el.loading.hidden = true;
      });
    }).catch(failDraw);
  }

  function optsFor(item) {
    return { rot: item.rot || 0, deskew: settings.deskew, margin: settings.margin, bind: settings.bind, align: settings.align,
             bw: { level: settings.level, thick: settings.thick } };
  }

  function paintSheet(out, w) {
    var dpr = window.devicePixelRatio || 1;
    var cw = Math.min(Math.round(w * dpr), out.width);
    var ch = Math.round(cw * out.height / out.width);
    var c = el.mainCanvas;
    c.width = cw; c.height = ch;
    var ctx = c.getContext('2d');
    ctx.imageSmoothingEnabled = true;
    ctx.imageSmoothingQuality = 'high';
    ctx.fillStyle = '#fff';
    ctx.fillRect(0, 0, cw, ch);
    ctx.drawImage(out, 0, 0, cw, ch);
    c.style.width = Math.round(w) + 'px';
    c.style.height = Math.round(w * out.height / out.width) + 'px';
  }

  function redrawSheet(item, seq) {
    Viewer.cancelMain();
    var w = currentWidth(A4PT);
    setZoomLabel(A4PT, w);
    el.loading.textContent = 'Đang xử lý tờ in…';
    el.loading.hidden = false;
    Sheet.get(item, optsFor(item)).then(function (res) {
      if (res.stale || seq !== redrawSeq || items[cur] !== item) return;
      paintSheet(res.out, w);
      showInfo(res.info);
      Lens.setSource(res.out);
      el.loading.hidden = true;
    }).catch(failDraw);
  }

  function select(idx) {
    if (idx < 0 || idx >= items.length) return;
    cur = idx;
    markActive();
    updateUi();
    el.stage.scrollTop = 0; el.stage.scrollLeft = 0;
    redraw();
  }

  function updateUi() {
    var has = items.length > 0;
    var sheet = settings.view === 'sheet';
    el.empty.hidden = has;
    el.paperBox.hidden = !has;
    if (!has) { el.loading.hidden = true; setChips([]); }
    [el.btnZoomIn, el.btnZoomOut, el.btnFit, el.btnFitW].forEach(function (b) { b.disabled = !has; });
    el.btnPrev.disabled = !has || cur <= 0;
    el.btnNext.disabled = !has || cur >= items.length - 1;
    el.btnClear.disabled = !has;
    el.btnFit.classList.toggle('on', zoomMode === 'fit');
    el.btnFitW.classList.toggle('on', zoomMode === 'fitw');

    el.viewSheet.classList.toggle('on', sheet);
    el.viewOrig.classList.toggle('on', !sheet);
    el.viewSheet.disabled = el.viewOrig.disabled = !has;
    el.optbar.classList.toggle('off', !has || !sheet);
    el.btnLens.classList.toggle('on', settings.lens);
    el.optbar2.classList.toggle('off', !has || !sheet);
    el.lvlLabel.textContent = settings.level + ' · ' + CONFIG.bw.levels[settings.level].label;
    el.lvlDown.disabled = settings.level <= 1;
    el.lvlUp.disabled = settings.level >= 5;

    if (has && items[cur]) {
      el.pageInfo.textContent = 'Phiếu ' + (cur + 1) + ' / ' + items.length;
      var it = items[cur];
      el.docTitle.textContent = it.title + (it.pageCount > 1 ? ' · trang ' + it.pageNo + '/' + it.pageCount : '');
    } else {
      el.pageInfo.textContent = '–';
      el.docTitle.textContent = '';
      el.zoomLabel.textContent = '–';
    }
  }

  function removeAt(idx) {
    if (idx < 0 || idx >= items.length) return;
    var item = items[idx];
    var wasCur = (idx === cur);
    Viewer.forget(item);
    items.splice(idx, 1);
    if (items.length === 0) { cur = -1; Viewer.cancelMain(); Sheet.release(); Lens.setSource(null); }
    else if (idx < cur) cur--;
    else if (idx === cur) cur = Math.min(cur, items.length - 1);
    renderList();
    updateUi();
    if (items.length) { markActive(); updateUi(); if (wasCur) redraw(); }
    status('Đã bỏ 1 trang khỏi danh sách. Còn ' + items.length + ' trang.');
  }

  function clearAll() {
    if (!items.length) return;
    if (!window.confirm('Bỏ hết ' + items.length + ' trang khỏi danh sách?\n(File PDF gốc trên máy không bị xóa.)')) return;
    items.forEach(Viewer.forget);
    items = []; cur = -1;
    Viewer.cancelMain(); Sheet.release(); Lens.setSource(null);
    renderList();
    updateUi();
    status('Đã xóa danh sách. Sẵn sàng nạp file mới.');
  }

  /* ---------- xoay trang ---------- */
  function rotate(d) {
    var it = items[cur];
    if (!it || settings.view !== 'sheet') return;
    it.rot = ((it.rot || 0) + d + 4) % 4;
    if (it._rotEl) {
      it._rotEl.hidden = !it.rot;
      it._rotEl.textContent = '↻ ' + (it.rot * 90) + '°';
    }
    redraw();
  }

  /* ---------- nạp file ---------- */
  function addFiles(fileList) {
    var files = Array.prototype.slice.call(fileList || []);
    if (!files.length) return;
    if (busy) { toast('Đang nạp file, đợi một chút rồi thêm tiếp.', true); return; }
    busy = true;
    el.btnAdd.disabled = true;

    var added = 0, errors = [];
    var i = 0;

    function next() {
      if (i >= files.length) return finish();
      var f = files[i++];
      status('Đang nạp ' + i + '/' + files.length + ': ' + f.name + ' …');
      var keys = items.map(function (x) { return x.fileKey; });
      PdfLoader.loadFile(f, keys, CONFIG.maxPages - items.length).then(function (r) {
        if (r.error) errors.push(r.error);
        if (r.pages.length) {
          r.pages.forEach(function (p) { items.push(p); });
          added += r.pages.length;
        }
        next();
      });
    }

    function finish() {
      busy = false;
      el.btnAdd.disabled = false;
      el.fileInput.value = '';
      renderList();
      if (added > 0 && cur < 0) {
        select(0);                 // đang chưa xem gì: xem trang đầu
      } else {
        updateUi();
        if (items.length) markActive();
      }
      if (errors.length) {
        toast(errors.join('\n'), true);
        Log.error(errors.join(' | '));
      }
      if (added > 0) status('Đã nạp thêm ' + added + ' trang. Tổng cộng ' + items.length + ' trang.');
      else status(errors.length ? 'Không nạp được file nào.' : 'Sẵn sàng.', errors.length > 0);
    }

    next();
  }

  /* ---------- nút bấm ---------- */
  function setView(v) {
    if (settings.view === v) return;
    settings.view = v;
    updateUi();
    redraw();
  }
  function toggleLens() {
    settings.lens = !settings.lens;
    Lens.setEnabled(settings.lens);
    updateUi();
  }

  el.btnAdd.addEventListener('click', function () { el.fileInput.click(); });
  el.fileInput.addEventListener('change', function () { addFiles(el.fileInput.files); });
  el.btnClear.addEventListener('click', clearAll);
  el.btnLog.addEventListener('click', function () { Log.download(); });
  el.btnPrev.addEventListener('click', function () { select(cur - 1); });
  el.btnNext.addEventListener('click', function () { select(cur + 1); });

  el.btnFit.addEventListener('click', function () { zoomMode = 'fit'; updateUi(); redraw(); });
  el.btnFitW.addEventListener('click', function () { zoomMode = 'fitw'; updateUi(); redraw(); });
  el.btnZoomIn.addEventListener('click', function () { zoomMode = 'manual'; manualWidth *= CONFIG.zoomStep; updateUi(); redraw(); });
  el.btnZoomOut.addEventListener('click', function () { zoomMode = 'manual'; manualWidth /= CONFIG.zoomStep; updateUi(); redraw(); });

  el.viewSheet.addEventListener('click', function () { setView('sheet'); });
  el.viewOrig.addEventListener('click', function () { setView('orig'); });
  el.btnRotL.addEventListener('click', function () { rotate(-1); });
  el.btnRotR.addEventListener('click', function () { rotate(1); });
  el.optDeskew.addEventListener('change', function () { settings.deskew = el.optDeskew.checked; redraw(); });
  el.optMargin.addEventListener('change', function () { settings.margin = el.optMargin.value; redraw(); });
  el.optAlign.addEventListener('change', function () { settings.align = el.optAlign.value; redraw(); });
  el.optBind.addEventListener('change', function () { settings.bind = el.optBind.checked; redraw(); });
  el.btnLens.addEventListener('click', toggleLens);

  function setLevel(v) { settings.level = Math.max(1, Math.min(5, v)); updateUi(); redraw(); }
  el.lvlDown.addEventListener('click', function () { setLevel(settings.level - 1); });
  el.lvlUp.addEventListener('click', function () { setLevel(settings.level + 1); });
  el.optThick.addEventListener('change', function () { settings.thick = parseInt(el.optThick.value, 10) || 0; updateUi(); redraw(); });

  el.selAll.addEventListener('click', function () { setAllSel(true); });
  el.selNone.addEventListener('click', function () { setAllSel(false); });
  function setAllSel(v) {
    items.forEach(function (x) { x.sel = v; });
    var boxes = el.thumbs.querySelectorAll('.thumb');
    for (var i = 0; i < boxes.length; i++) {
      boxes[i].classList.toggle('picked', v);
      var c = boxes[i].querySelector('.thumb-chk'); if (c) c.checked = v;
    }
    updateSel();
  }

  function openPrint() {
    var list = [];
    items.forEach(function (it, idx) { if (it.sel) list.push({ item: it, idx: idx }); });
    if (!list.length) { toast('Chưa chọn trang nào để in. Hãy tick ô vuông ở danh sách bên trái.', true); return; }
    Printer.open({
      pages: list, optsFor: optsFor, bw: { level: settings.level, thick: settings.thick },
      onJump: function (idx) { if (settings.view !== 'sheet') { settings.view = 'sheet'; } select(idx); }
    });
  }
  function openTest() {
    var it = items[cur];
    if (!it) return;
    Printer.openTest({
      item: it, optsFor: optsFor,
      apply: function (level, thick) {
        settings.level = level; settings.thick = thick;
        el.optThick.value = thick;
        updateUi(); redraw();
        toast('Đã dùng mẫu: đậm ' + level + ', nét ' + CONFIG.bw.thickLabels[thick].toLowerCase());
      }
    });
  }
  el.btnPrint.addEventListener('click', openPrint);
  el.btnTest.addEventListener('click', openTest);

  document.addEventListener('keydown', function (e) {
    if ((e.ctrlKey || e.metaKey) && (e.key === 'p' || e.key === 'P')) { e.preventDefault(); if (items.length) openPrint(); return; }
    if (e.target && /input|textarea|select/i.test(e.target.tagName)) return;
    if (e.ctrlKey || e.metaKey || e.altKey) return;
    if (!items.length) return;
    var k = e.key;
    if (k === 'ArrowLeft' || k === 'PageUp') { select(cur - 1); e.preventDefault(); }
    else if (k === 'ArrowRight' || k === 'PageDown') { select(cur + 1); e.preventDefault(); }
    else if (k === 'Home') { select(0); e.preventDefault(); }
    else if (k === 'End') { select(items.length - 1); e.preventDefault(); }
    else if (k === 'r') { rotate(1); }
    else if (k === 'R') { rotate(-1); }
    else if (k === 'l' || k === 'L') { toggleLens(); }
    else if (k === 'g' || k === 'G') { setView(settings.view === 'sheet' ? 'orig' : 'sheet'); }
  });

  window.addEventListener('resize', function () {
    clearTimeout(redrawTimer);
    redrawTimer = setTimeout(function () { if (zoomMode !== 'manual') redraw(); }, 200);
  });

  /* ---------- kéo thả file ---------- */
  var dragDepth = 0;
  function hasFiles(e) {
    return e.dataTransfer && Array.prototype.indexOf.call(e.dataTransfer.types || [], 'Files') !== -1;
  }
  window.addEventListener('dragenter', function (e) {
    if (!hasFiles(e)) return;
    e.preventDefault(); dragDepth++; el.dropveil.hidden = false;
  });
  window.addEventListener('dragover', function (e) { if (hasFiles(e)) e.preventDefault(); });
  window.addEventListener('dragleave', function (e) {
    if (!hasFiles(e)) return;
    dragDepth = Math.max(0, dragDepth - 1);
    if (dragDepth === 0) el.dropveil.hidden = true;
  });
  window.addEventListener('drop', function (e) {
    if (!hasFiles(e)) return;
    e.preventDefault(); dragDepth = 0; el.dropveil.hidden = true;
    addFiles(e.dataTransfer.files);
  });

  /* ---------- kiểm tra thư viện ---------- */
  if (typeof pdfjsLib === 'undefined') {
    status('Thiếu thư viện đọc PDF (thư mục lib). Hãy giữ nguyên cả thư mục web, đừng chép riêng index.html.', true);
    el.btnAdd.disabled = true;
  }

  updateUi();
  Log.info('Mở web ' + CONFIG.version);
})();
