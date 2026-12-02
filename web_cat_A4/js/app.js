/* app.js - Nối giao diện với các phần còn lại: nạp hình, danh sách trang, chỉnh góc, thông báo. */
(function () {
  var NS = window.CatA4 = window.CatA4 || {};
  var CFG = NS.CONFIG, State = NS.State, Loader = NS.Loader, Log = NS.Logger, Warp = NS.Warp, Q = NS.Quality;
  function $(id) { return document.getElementById(id); }

  var el = {};
  var editor = null;
  var currentId = null;       // trang đang mở
  var curSrc = null;          // hình gốc của trang đang mở
  var openToken = 0;
  var previewPending = false;
  var tab = 'cut';            // 'cut' = cắt trang, 'bw' = chỉnh trắng đen
  var enhToken = 0, enhTimer = null;
  var enhCache = null;        // {pageId, r} kết quả xử lý của trang đang mở
  var viewMode = 'after';     // 'after' = sau xử lý, 'before' = bản cắt gốc
  var MODE_LABEL = NS.Enhance.MODES;

  var TYPE_LABEL = { screen: 'Chụp màn hình', scan: 'Ảnh quét / camera (cả tờ)', camera: 'Ảnh camera', unknown: 'Chưa rõ' };
  var STATUS_LABEL = { auto: 'Đã tự cắt', review: 'Cần xem lại', manual: 'Đã chỉnh tay' };

  // ------------------------------------------------------------- tiện ích
  function make(tag, cls, text) { var e = document.createElement(tag); if (cls) e.className = cls; if (text !== undefined) e.textContent = text; return e; }

  function toast(msg, kind, withLog) {
    var t = make('div', 'toast ' + (kind || ''));
    t.appendChild(make('div', '', msg));
    if (withLog) {
      var a = make('div', 't-actions'), b = make('button', 'btn', 'Tải log.txt');
      b.onclick = function () { Log.download(); };
      a.appendChild(b); t.appendChild(a);
    }
    el.toasts.appendChild(t);
    setTimeout(function () { if (t.parentNode) t.parentNode.removeChild(t); }, withLog || kind === 'error' ? 14000 : 6500);
  }

  function confirmBox(title, text, okLabel) {
    return new Promise(function (resolve) {
      $('modalTitle').textContent = title; $('modalText').textContent = text; $('modalOk').textContent = okLabel || 'Đồng ý';
      el.modal.hidden = false;
      function done(v) { el.modal.hidden = true; $('modalOk').onclick = null; $('modalCancel').onclick = null; resolve(v); }
      $('modalOk').onclick = function () { done(true); };
      $('modalCancel').onclick = function () { done(false); };
      $('modalCancel').focus();
    });
  }

  function currentPage() { return currentId === null ? null : State.getPage(currentId); }

  // ------------------------------------------------------------- màn hình
  function refreshScreens() {
    var has = State.pages.length > 0 || Loader.isBusy;
    el.screenEmpty.hidden = has; el.screenWork.hidden = !has;
    $('step1').className = 'step' + (has ? ' done' : ' active');
    $('step2').className = 'step' + (has ? ' active' : '');
    if (has && editor) editor.resize();
  }

  // ------------------------------------------------------------- danh sách trang
  function pageTitle(p) {
    var img = State.getImage(p.imageId);
    return 'Hình ' + (img ? img.ordinal : '?') + (p.count > 1 ? ' · Trang ' + p.index + '/' + p.count : '');
  }

  function renderList() {
    var list = el.list, scroll = list.scrollTop;
    list.textContent = '';
    var counts = { green: 0, yellow: 0, red: 0, review: 0, cut: 0, loss: 0 };
    State.pages.forEach(function (p) {
      var img = State.getImage(p.imageId);
      var it = make('div', 'item' + (p.id === State.selectedId ? ' sel' : ''));
      it.setAttribute('data-id', p.id);
      var th = make('div', 'thumb'), im = new Image(); im.src = p.thumb; im.alt = ''; th.appendChild(im);
      var body = make('div', 'item-body');
      body.appendChild(make('div', 'item-title', pageTitle(p)));
      var nm = make('div', 'item-name', img ? img.name : ''); nm.title = img ? img.name : ''; body.appendChild(nm);
      var chips = make('div', 'chips');
      chips.appendChild(make('span', 'chip ' + p.status, STATUS_LABEL[p.status]));
      var qc = make('span', 'chip ' + p.level, Q.LABEL[p.level]); qc.title = Q.LONG[p.level]; chips.appendChild(qc);
      if (p.cut) chips.appendChild(make('span', 'chip alert', 'TRANG CỤT'));
      if (p.flags.some(function (f) { return f.code === 'edge'; })) chips.appendChild(make('span', 'chip review', 'Chữ sát mép'));
      if (p.loss && p.loss.flag) chips.appendChild(make('span', 'chip alert', 'MẤT NÉT?'));
      body.appendChild(chips);
      it.appendChild(th); it.appendChild(body);
      list.appendChild(it);
      counts[p.level]++; if (p.status === 'review') counts.review++; if (p.cut) counts.cut++; if (p.loss && p.loss.flag) counts.loss++;
    });
    list.scrollTop = scroll;
    var n = State.pages.length;
    el.countText.textContent = n + ' trang (từ ' + State.images.length + ' hình)';
    el.summaryText.textContent = n ? (counts.green + ' rõ · ' + counts.yellow + ' tạm · ' + counts.red + ' mờ' +
      (counts.cut ? ' · ' + counts.cut + ' cụt' : '') + (counts.review ? ' · ' + counts.review + ' cần xem lại' : '') + (counts.loss ? ' · ' + counts.loss + ' có thể mất nét' : '')) : '';
    var sel = list.querySelector('.item.sel');
    if (sel && sel.scrollIntoView) { var lr = list.getBoundingClientRect(), sr = sel.getBoundingClientRect(); if (sr.top < lr.top || sr.bottom > lr.bottom) sel.scrollIntoView({ block: 'nearest' }); }
  }

  // ------------------------------------------------------------- thông tin trang đang xem
  function renderInfo(p) {
    var box = el.info; box.textContent = '';
    if (!p) { box.appendChild(make('div', 'placeholder', 'Chọn một trang ở danh sách bên trái để xem.')); return; }
    var img = State.getImage(p.imageId);
    var m = make('div', 'metrics');
    function metric(label, valueNode) { var d = make('div', 'metric'); d.appendChild(make('span', 'm-label', label)); d.appendChild(valueNode); m.appendChild(d); }
    var lv = make('span', 'chip big ' + p.level, Q.LABEL[p.level]); lv.title = Q.LONG[p.level];
    metric('Độ rõ', lv);
    var dpi = make('b', '', Math.round(p.dpi) + ' '); dpi.appendChild(make('small', '', 'dpi'));
    metric('Độ phân giải quy ra A4', dpi);
    metric('Độ nét (vùng có chữ)', make('b', '', String(Math.round(p.sharp))));
    metric('Cỡ trang đã cắt', make('b', '', p.size.w + ' × ' + p.size.h));
    var st = make('span', 'chip big ' + p.status, STATUS_LABEL[p.status]); metric('Trạng thái', st);
    metric('Loại hình (đoán)', make('b', '', TYPE_LABEL[img.type] || ''));
    var lossNode;
    if (!p.loss) lossNode = make('span', 'chip big', 'Đang kiểm tra…');
    else { lossNode = make('span', 'chip big ' + (p.loss.flag ? 'alert' : 'green'), p.loss.flag ? 'CÓ THỂ MẤT NÉT' : 'Đạt'); lossNode.title = p.loss.lostN + ' / ' + p.loss.smallN + ' chấm-nét nhỏ không còn thấy sau khi xử lý'; }
    metric('Kiểm tra mất nét', lossNode);
    if (p.loss) metric('Chấm/nét nhỏ bị mất', (function () { var b = make('b', '', p.loss.lostN + ' / ' + p.loss.smallN + ' '); b.appendChild(make('small', '', '(' + p.loss.pct.toFixed(1) + '%)')); return b; })());
    box.appendChild(m);

    var ul = make('ul', 'warns');
    p.flags.forEach(function (f) {
      var cls = f.level === 'warn' ? (f.code === 'cut' ? 'bad' : 'warn') : 'info';
      ul.appendChild(make('li', cls, (f.level === 'warn' ? '⚠ ' : 'ℹ ') + f.text));
    });
    if (p.loss && p.loss.flag) {
      ul.appendChild(make('li', 'bad', '⚠ Có thể mất dấu chấm, dấu phẩy hoặc nét nhỏ (' + p.loss.lostN + ' / ' + p.loss.smallN + ' = ' + p.loss.pct.toFixed(1) + '%). Hãy bấm SOI KỸ để xem từng chỗ, hoặc chọn kiểu "Cân bằng" và giảm Độ sạch nền.'));
    }
    if (p.level !== 'green') {
      ul.appendChild(make('li', p.level === 'red' ? 'bad' : 'warn', p.level === 'red'
        ? '⚠ MỜ - có thể không đọc được số nhỏ. Hãy đối chiếu với bản gốc.'
        : '⚠ Tạm được, chữ nhỏ có thể khó đọc. Số nhỏ nên đối chiếu với bản gốc.'));
    }
    if (ul.children.length) box.appendChild(ul);
  }

  function renderResult(p, maxLong) {
    var cv = el.resultCanvas;
    if (!curSrc) return;
    var out = Warp.render(curSrc, p.quad, { maxLong: maxLong || CFG.RESULT_MAX_LONG });
    cv.width = out.width; cv.height = out.height;
    cv.getContext('2d').drawImage(out, 0, 0);
    el.cutBadge.hidden = !p.cut;
  }

  function updateToolbar(p) {
    var idx = p ? State.indexOfPage(p.id) : -1;
    el.pageTitle.textContent = p ? (pageTitle(p) + '  (' + (idx + 1) + '/' + State.pages.length + ')') : '—';
    el.btnPrev.disabled = idx <= 0; el.btnNext.disabled = idx < 0 || idx >= State.pages.length - 1;
    ['btnRedetect', 'btnReset', 'btnDelete'].forEach(function (k) { el[k].disabled = !p; });
  }

  // ------------------------------------------------------------- mở 1 trang
  async function openPage(id) {
    var token = ++openToken;
    var p = State.getPage(id);
    currentId = p ? p.id : null;
    updateToolbar(p); renderInfo(p);
    if (!p) { curSrc = null; enhCache = null; editor.clear(); el.resultCanvas.width = 1; el.resultCanvas.height = 1; el.cutBadge.hidden = true; return; }
    el.busy.hidden = false;
    try {
      var src = await Loader.getSource(p.imageId, true);
      if (token !== openToken) return;
      curSrc = src;
      var img = State.getImage(p.imageId);
      editor.setImage(src, img.width, img.height);
      editor.setQuads(State.pagesOfImage(p.imageId).map(function (q) { return { id: q.id, quad: Warp.cloneQuad(q.quad) }; }), p.id);
      renderResult(p);
      syncPanel(p); scheduleEnhance(80);
    } catch (e) {
      Log.error('Không mở được hình', (e && e.message) + (e && e.stack ? ' | ' + e.stack : ''));
      toast('Không mở được hình này. Hãy bấm "Tải log.txt" rồi gửi cho Claude.', 'error', true);
    } finally { if (token === openToken) el.busy.hidden = true; }
  }

  // ------------------------------------------------------------- chỉnh góc
  function onDrag(id, quad) {
    var p = State.getPage(id); if (!p || id !== currentId) return;
    p.quad = quad;
    if (previewPending) return;
    previewPending = true;
    requestAnimationFrame(function () { previewPending = false; var cp = currentPage(); if (cp) renderResult(cp, 800); });
  }

  function recompute(p) {
    var patch = Loader.measure(p, curSrc);
    State.updatePage(p.id, patch);
  }

  function onCommit(id, quad) {
    var p = State.getPage(id); if (!p || !curSrc) return;
    p.quad = quad; p.manual = true;
    recompute(p);
    renderResult(p); renderInfo(p); scheduleEnhance(150);
    editor.updateQuad(id, Warp.cloneQuad(p.quad));
    Log.info('Chỉnh tay 4 góc', { page: id, quad: quad.map(function (q) { return [Math.round(q.x), Math.round(q.y)]; }), dpi: Math.round(p.dpi), level: p.level });
  }

  async function onReset() {
    var p = currentPage(); if (!p || !curSrc) return;
    p.quad = Warp.cloneQuad(p.autoQuad); p.method = p.autoMethod; p.manual = false;
    recompute(p);
    editor.updateQuad(p.id, Warp.cloneQuad(p.quad)); renderResult(p); renderInfo(p); scheduleEnhance(150);
    toast('Đã trả 4 góc về lúc web tự cắt lần đầu.');
  }

  function center(q) { var x = 0, y = 0; q.forEach(function (c) { x += c.x; y += c.y; }); return { x: x / 4, y: y / 4 }; }

  async function onRedetect() {
    var p = currentPage(); if (!p || !curSrc) return;
    var an = Loader.analysisOf(curSrc);
    var alt = p.method === 'rows' ? 'camera' : 'rows';
    var res = NS.Detect.detectPages(an.gray, an.w, an.h, { force: alt });
    if (res.method === 'whole') { toast('Cách tìm khác cũng không thấy tờ giấy. Hãy kéo 4 góc bằng tay.', 'warn'); return; }
    var c0 = center(p.quad), best = null, bd = Infinity;
    res.pages.forEach(function (dp) {
      var q = Loader.scaleQuad(dp.quad, an.sx, an.sy), c = center(q), d = Math.hypot(c.x - c0.x, c.y - c0.y);
      if (d < bd) { bd = d; best = { q: q, dp: dp }; }
    });
    var same = best.q.every(function (pt, i) { return Math.hypot(pt.x - p.quad[i].x, pt.y - p.quad[i].y) < curSrc.width * 0.01; });
    if (same) { toast('Cắt tự động lại cho kết quả giống cũ. Hãy kéo 4 góc bằng tay nếu chưa đúng.'); return; }
    p.quad = best.q; p.method = res.method; p.methodInfo = { fill: best.dp.fill }; p.manual = false;
    recompute(p);
    editor.updateQuad(p.id, Warp.cloneQuad(p.quad)); renderResult(p); renderInfo(p); scheduleEnhance(150);
    toast('Đã cắt lại theo cách khác. Hãy xem kỹ 4 góc.', 'warn');
  }

  async function onDelete() {
    var p = currentPage(); if (!p) return;
    var ok = await confirmBox('Xóa trang này?', pageTitle(p) + ' sẽ bị bỏ khỏi danh sách. Hình gốc vẫn còn nguyên trong thư mục của Thi.', 'Xóa trang');
    if (!ok) return;
    State.removePage(p.id);
    if (!State.pagesOfImage(p.imageId).length) Loader.dropImage(p.imageId);
    Log.info('Xóa trang', pageTitle(p));
    if (!State.pages.length) { currentId = null; curSrc = null; refreshScreens(); }
  }

  // ------------------------------------------------------------- chỉnh trắng đen (v1.1)
  function settingsOf(p) { if (!p.settings) p.settings = NS.Enhance.defaults(); return p.settings; }

  function setTab(t) {
    tab = t; NS.Settings.set('tab', t);
    el.viewCut.hidden = t !== 'cut'; el.viewBw.hidden = t !== 'bw'; el.cutTools.hidden = t !== 'cut';
    el.tabCut.classList.toggle('on', t === 'cut'); el.tabBw.classList.toggle('on', t === 'bw');
    if (t === 'cut') { editor.resize(); } else { drawBw(); }
  }

  function syncPanel(p) {
    var st = settingsOf(p);
    Array.prototype.forEach.call(el.modes.querySelectorAll('.mode'), function (b) { b.classList.toggle('on', b.getAttribute('data-mode') === st.mode); });
    Array.prototype.forEach.call(el.segColor.querySelectorAll('button'), function (b) { b.classList.toggle('on', b.getAttribute('data-c') === st.color); });
    el.rBold.value = st.bold; el.rClean.value = st.clean; el.rSharp.value = st.sharpen;
    el.oBold.textContent = (st.bold > 0 ? '+' : '') + st.bold; el.oClean.textContent = st.clean; el.oSharp.textContent = st.sharpen;
    el.cSaver.checked = !!st.saver; el.cTrim.checked = !!st.trimEdge;
    el.trimHint.textContent = (p.edgeHint ? p.edgeHint : 'Bóng trang của app xem PDF. Chỉ bỏ nét đen dài sát mép.');
  }

  function scheduleEnhance(delay) {
    clearTimeout(enhTimer);
    enhTimer = setTimeout(runEnhance, delay === undefined ? 200 : delay);
    el.enhBusy.hidden = false;
  }

  async function runEnhance() {
    var p = currentPage(); if (!p || !curSrc) { el.enhBusy.hidden = true; return; }
    var token = ++enhToken, pid = p.id, src = curSrc;
    await new Promise(function (r) { setTimeout(r, 20); });
    if (token !== enhToken) return;
    try {
      var crop = Warp.render(src, p.quad, { maxW: 2480 });
      var st = settingsOf(p);
      var r = NS.Enhance.run(crop, st);
      if (token !== enhToken || pid !== currentId) return;
      // gợi ý viền đen sát mép (chỉ khi chưa bật bỏ viền)
      var hint = '';
      if (!st.trimEdge) { var e = NS.Enhance.detectEdgeLines(crop); var n = e.l + e.r + e.t + e.b; if (n > 0) hint = 'Có viền đen sát mép (' + [e.l && 'trái ' + e.l, e.r && 'phải ' + e.r, e.t && 'trên ' + e.t, e.b && 'dưới ' + e.b].filter(Boolean).join(', ') + ' điểm). Bật nếu muốn bỏ.'; }
      else { var t = r.trim; hint = 'Đã bỏ viền: ' + ([t.l && 'trái ' + t.l, t.r && 'phải ' + t.r, t.t && 'trên ' + t.t, t.b && 'dưới ' + t.b].filter(Boolean).join(', ') || 'không thấy viền nào') + '.'; }
      p.edgeHint = hint; el.trimHint.textContent = hint || 'Bóng trang của app xem PDF.';
      enhCache = { pageId: pid, r: r };
      State.updatePage(pid, { loss: { smallN: r.loss.smallN, lostN: r.loss.lostN, pct: r.loss.pct, flag: r.loss.flag } });
      Log.info('Chỉnh trắng đen', { page: pid, mode: st.mode, bold: st.bold, clean: st.clean, sharpen: st.sharpen, color: st.color, saver: st.saver, trim: st.trimEdge, ms: r.ms, nho: r.loss.smallN, mat: r.loss.lostN, pct: +r.loss.pct.toFixed(2) });
      renderInfo(p); drawBw();
    } catch (err) {
      Log.error('Lỗi chỉnh trắng đen', (err && err.message) + (err && err.stack ? ' | ' + err.stack : ''));
      toast('Chỉnh trắng đen bị lỗi. Hãy bấm "Tải log.txt" rồi gửi cho Claude.', 'error', true);
    } finally { if (token === enhToken) el.enhBusy.hidden = true; }
  }

  function drawBw() {
    var cv = el.bwCanvas;
    if (!enhCache || enhCache.pageId !== currentId) { cv.width = 1; cv.height = 1; return; }
    var img = viewMode === 'before' ? enhCache.r.before : enhCache.r.after;
    cv.width = img.width; cv.height = img.height;
    cv.getContext('2d').drawImage(img, 0, 0);
  }

  function changeSetting(patch, delay) {
    var p = currentPage(); if (!p) return;
    var st = settingsOf(p);
    for (var k in patch) if (Object.prototype.hasOwnProperty.call(patch, k)) st[k] = patch[k];
    syncPanel(p); scheduleEnhance(delay);
  }

  function openSoi() {
    var p = currentPage();
    if (!p || !enhCache || enhCache.pageId !== p.id) { toast('Đang xử lý, đợi một chút rồi bấm lại.', 'warn'); return; }
    var r = enhCache.r;
    NS.Soi.open({ before: r.before, after: r.after, scale: r.scale, boxes: r.loss.boxes });
  }

  function bindBw() {
    el.tabCut.onclick = function () { setTab('cut'); };
    el.tabBw.onclick = function () { setTab('bw'); };
    el.modes.addEventListener('click', function (e) {
      var b = e.target.closest ? e.target.closest('.mode') : null; if (!b) return;
      changeSetting({ mode: b.getAttribute('data-mode') }, 50);
    });
    el.segColor.addEventListener('click', function (e) {
      var b = e.target.closest ? e.target.closest('button') : null; if (!b) return;
      changeSetting({ color: b.getAttribute('data-c') }, 50);
    });
    el.segView.addEventListener('click', function (e) {
      var b = e.target.closest ? e.target.closest('button') : null; if (!b) return;
      viewMode = b.getAttribute('data-v');
      Array.prototype.forEach.call(el.segView.querySelectorAll('button'), function (x) { x.classList.toggle('on', x === b); });
      drawBw();
    });
    el.rBold.oninput = function () { changeSetting({ bold: parseInt(this.value, 10) }, 250); };
    el.rClean.oninput = function () { changeSetting({ clean: parseInt(this.value, 10) }, 250); };
    el.rSharp.oninput = function () { changeSetting({ sharpen: parseInt(this.value, 10) }, 250); };
    el.cSaver.onchange = function () { changeSetting({ saver: this.checked }, 50); };
    el.cTrim.onchange = function () { changeSetting({ trimEdge: this.checked }, 50); };
    el.btnDefaults.onclick = function () { var p = currentPage(); if (!p) return; p.settings = NS.Enhance.defaults(); syncPanel(p); scheduleEnhance(50); toast('Đã đặt trang này về kiểu Cân bằng mặc định.'); };
    el.btnSoi.onclick = openSoi;
  }

  // ------------------------------------------------------------- thêm hình
  function addFiles(files, kind) {
    var arr = Array.prototype.slice.call(files || []);
    if (!arr.length) return;
    var pasteN = 0;
    var r = Loader.addFiles(arr, kind === 'paste' ? function () { pasteN++; var d = new Date(); return 'Hình dán ' + String(d.getHours()).padStart(2, '0') + ':' + String(d.getMinutes()).padStart(2, '0') + ':' + String(d.getSeconds()).padStart(2, '0') + (arr.length > 1 ? ' (' + pasteN + ')' : ''); } : null);
    if (r.skipped.length) toast(r.skipped.length + ' tệp không phải hình nên đã bỏ qua: ' + r.skipped.slice(0, 3).join(', ') + (r.skipped.length > 3 ? '…' : ''), 'warn');
    if (r.added) { Log.info('Thêm hình', { so_hinh: r.added, cach: kind || 'chon' }); refreshScreens(); }
  }

  function onProgress(p) {
    if (p.active && p.total > 0) {
      el.progress.hidden = false;
      var cur = Math.min(p.total, p.done + 1);
      el.progressText.textContent = 'Đang xử lý ' + cur + '/' + p.total + ' hình';
      el.progressBar.style.width = Math.round(p.done / p.total * 100) + '%';
    } else {
      el.progress.hidden = true; el.progressBar.style.width = '0%';
    }
    refreshScreens();
  }

  function onFailures(list) {
    toast('Có ' + list.length + ' hình không đọc được: ' + list.slice(0, 3).map(function (f) { return f.name; }).join(', ') +
      '. Nếu là hình HEIC, hãy lưu thành JPG hoặc PNG rồi thêm lại.', 'error', true);
  }

  // ------------------------------------------------------------- khởi động
  function init() {
    ['screenEmpty', 'screenWork', 'list', 'countText', 'summaryText', 'progress', 'progressText', 'progressBar', 'info', 'toasts', 'modal',
      'pageTitle', 'btnPrev', 'btnNext', 'btnRedetect', 'btnReset', 'btnDelete', 'busy', 'cutBadge', 'resultCanvas', 'fileInput', 'dropOverlay',
      'tabCut', 'tabBw', 'cutTools', 'viewCut', 'viewBw', 'bwCanvas', 'segView', 'btnSoi', 'enhBusy', 'modes', 'segColor', 'rBold', 'rClean', 'rSharp',
      'oBold', 'oClean', 'oSharp', 'cSaver', 'cTrim', 'trimHint', 'btnDefaults']
      .forEach(function (k) { el[k] = $(k); });
    $('version').textContent = CFG.VERSION; $('versionFoot').textContent = CFG.VERSION;
    document.title = CFG.APP_NAME + ' ' + CFG.VERSION;

    editor = new NS.CropEditor($('editorCanvas'), { onDrag: onDrag, onCommit: onCommit });

    NS.Soi.init();
    bindBw();
    $('btnLog').onclick = function () { Log.download(); };
    function chooseFiles() { el.fileInput.value = ''; el.fileInput.click(); }
    $('btnChoose').onclick = function (e) { e.stopPropagation(); chooseFiles(); };
    $('btnAdd').onclick = chooseFiles;
    $('dropzone').onclick = chooseFiles;
    $('dropzone').addEventListener('keydown', function (e) { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); chooseFiles(); } });
    el.fileInput.onchange = function () { addFiles(el.fileInput.files, 'chon'); };

    el.list.addEventListener('click', function (e) {
      var it = e.target.closest ? e.target.closest('.item') : null;
      if (it) State.select(parseInt(it.getAttribute('data-id'), 10));
    });
    el.btnPrev.onclick = function () { State.selectOffset(-1); };
    el.btnNext.onclick = function () { State.selectOffset(1); };
    $('btnFit').onclick = function () { editor.fit(); editor.render(); };
    $('btnZoomIn').onclick = function () { editor.zoomBy(1.4); };
    $('btnZoomOut').onclick = function () { editor.zoomBy(1 / 1.4); };
    el.btnDelete.onclick = onDelete;
    el.btnReset.onclick = onReset;
    el.btnRedetect.onclick = onRedetect;

    // kéo thả
    var dragDepth = 0;
    function hasFiles(e) { var t = e.dataTransfer && e.dataTransfer.types; if (!t) return false; for (var i = 0; i < t.length; i++) if (t[i] === 'Files') return true; return false; }
    document.addEventListener('dragenter', function (e) { if (!hasFiles(e)) return; e.preventDefault(); dragDepth++; el.dropOverlay.hidden = false; });
    document.addEventListener('dragover', function (e) { if (!hasFiles(e)) return; e.preventDefault(); e.dataTransfer.dropEffect = 'copy'; });
    document.addEventListener('dragleave', function (e) { if (!hasFiles(e)) return; dragDepth = Math.max(0, dragDepth - 1); if (!dragDepth) el.dropOverlay.hidden = true; });
    document.addEventListener('drop', function (e) {
      if (!hasFiles(e)) return;
      e.preventDefault(); dragDepth = 0; el.dropOverlay.hidden = true;
      addFiles(e.dataTransfer.files, 'keo-tha');
    });

    // dán Ctrl+V
    document.addEventListener('paste', function (e) {
      var files = [], cd = e.clipboardData;
      if (cd && cd.items) for (var i = 0; i < cd.items.length; i++) { var it = cd.items[i]; if (it.kind === 'file' && it.type.indexOf('image/') === 0) { var f = it.getAsFile(); if (f) files.push(f); } }
      if (!files.length && cd && cd.files) files = Array.prototype.slice.call(cd.files);
      if (!files.length) { toast('Không thấy hình trong bộ nhớ dán. Hãy sao chép hình (Copy) rồi dán lại.', 'warn'); return; }
      e.preventDefault(); addFiles(files, 'paste');
    });

    // phím tắt
    document.addEventListener('keydown', function (e) {
      if (NS.Soi.isOpen) return;
      if (!el.modal.hidden) { if (e.key === 'Escape') $('modalCancel').click(); return; }
      var tag = (e.target && e.target.tagName) || '';
      if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return;
      if (e.ctrlKey || e.metaKey || e.altKey) return;
      if (e.key === 'ArrowLeft' || e.key === 'ArrowUp') { e.preventDefault(); State.selectOffset(-1); }
      else if (e.key === 'ArrowRight' || e.key === 'ArrowDown') { e.preventDefault(); State.selectOffset(1); }
      else if (e.key === 'Delete') { e.preventDefault(); onDelete(); }
    });

    Loader.onProgress = onProgress;
    Loader.onFailures = onFailures;
    Log.onEvent(function (level, msg) { if (level === 'LOI' && msg.indexOf('Lỗi chương trình') === 0) toast('Có lỗi bất ngờ. Hãy bấm "Tải log.txt" rồi gửi cho Claude.', 'error', true); });

    State.on(function (what) {
      if (what === 'pages' || what === 'select' || (typeof what === 'string' && what.indexOf('page:') === 0)) renderList();
      if (what === 'pages' || what === 'select') {
        updateToolbar(currentPage());
        if (State.selectedId !== currentId) openPage(State.selectedId);
      }
      refreshScreens();
    });

    renderInfo(null); updateToolbar(null); refreshScreens();
    setTab(NS.Settings.get('tab', 'cut') === 'bw' ? 'bw' : 'cut');
    Log.info('Giao diện sẵn sàng');
  }

  // Dùng cho kiểm tra tự động: lấy trang đã cắt ở cỡ gốc
  NS.App = {
    setTab: setTab, getEnh: function () { return enhCache; }, flushEnhance: function () { clearTimeout(enhTimer); return runEnhance(); },
    exportPageCanvas: async function (pageId, opts) {
      var p = State.getPage(pageId); var src = await Loader.getSource(p.imageId);
      return Warp.render(src, p.quad, opts || {});
    }
  };

  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', init); else init();
})();
