/* app.js - Nối giao diện với các phần còn lại: nạp hình, danh sách trang, chỉnh góc, thông báo. */
(function () {
  var NS = window.CatA4 = window.CatA4 || {};
  var CFG = NS.CONFIG, State = NS.State, Loader = NS.Loader, Log = NS.Logger, Warp = NS.Warp, Q = NS.Quality; var Ops = NS.Ops, Hist = NS.History;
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
  var screenName = 'work';    // 'work' = kiểm tra trang, 'print' = in / lưu PDF
  var dragBefore = null;      // ảnh chụp trang trước khi kéo góc (để hoàn tác)
  var dupBusy = false;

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

  /** content: chữ hoặc phần tử HTML. Trả về true (nút phải), false (nút trái / Esc), 'third' (nút giữa nếu có). */
  function confirmBox(title, content, okLabel, cancelLabel, opts) {
    opts = opts || {};
    return new Promise(function (resolve) {
      $('modalTitle').textContent = title;
      var body = $('modalText'); body.textContent = '';
      if (typeof content === 'string') body.textContent = content; else if (content) body.appendChild(content);
      var ok = $('modalOk'), cancel = $('modalCancel'), third = $('modalThird');
      ok.textContent = okLabel || 'Đồng ý'; ok.className = 'btn ' + (opts.okClass || 'btn-danger');
      cancel.textContent = cancelLabel || 'Quay lại'; cancel.hidden = !!opts.hideCancel;
      third.hidden = !opts.third; if (opts.third) third.textContent = opts.third;
      el.modal.firstElementChild.classList.toggle('wide', !!opts.wide);
      el.modal.hidden = false;
      function done(v) { el.modal.hidden = true; ok.onclick = cancel.onclick = third.onclick = null; resolve(v); }
      ok.onclick = function () { done(true); }; cancel.onclick = function () { done(false); }; third.onclick = function () { done('third'); };
      (opts.hideCancel ? ok : cancel).focus();
    });
  }

  function currentPage() { return currentId === null ? null : State.getPage(currentId); }

  // ------------------------------------------------------------- màn hình
  function refreshScreens() {
    var hasPages = State.pages.length > 0, has = hasPages || Loader.isBusy;
    if (!hasPages && screenName === 'print') screenName = 'work';
    el.screenEmpty.hidden = has; el.screenWork.hidden = !has || screenName === 'print'; el.screenPrint.hidden = !hasPages || screenName !== 'print';
    $('step1').className = 'step' + (has ? ' done' : ' active');
    $('step2').className = 'step' + (has && screenName === 'work' ? ' active' : (screenName === 'print' ? ' done' : ''));
    $('step3').className = 'step' + (screenName === 'print' ? ' active' : '') + (hasPages ? '' : ' disabled');
    if (has && screenName === 'work' && editor) editor.resize();
  }
  function showScreen(name) {
    if (name === 'print' && !State.pages.length) { toast('Chưa có trang nào để in. Hãy thêm hình trước.', 'warn'); return; }
    screenName = name; refreshScreens();
    if (name === 'print') { NS.PrintUI.open(); }
  }
  function goPage(id) { screenName = 'work'; refreshScreens(); State.select(id); }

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
      var it = make('div', 'item' + (p.id === State.selectedId ? ' sel' : '') + (p.selected === false ? ' dim' : ''));
      it.setAttribute('data-id', p.id); it.draggable = true;
      var tk = make('label', 'tick'), tb = document.createElement('input'); tb.type = 'checkbox'; tb.checked = p.selected !== false; tb.title = 'Tick = sẽ in trang này'; tb.setAttribute('data-tick', p.id); tk.appendChild(tb); it.appendChild(tk);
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
    el.countText.textContent = n + ' trang (từ ' + State.imageCount() + ' hình)';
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
    var sel = document.createElement('select'); sel.id = 'selType'; sel.className = 'type-sel';
    [['screen', 'Chụp màn hình'], ['scan', 'Ảnh quét (cả tờ)'], ['camera', 'Ảnh camera'], ['unknown', 'Chưa rõ']].forEach(function (o) {
      var op = document.createElement('option'); op.value = o[0]; op.textContent = o[1]; if (img.type === o[0]) op.selected = true; sel.appendChild(op);
    });
    sel.onchange = function () { onTypeChange(sel.value); };
    metric('Loại hình (web đoán, Thi đổi được)', sel);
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
    var out = NS.Pipe.crop(curSrc, p, { maxLong: maxLong || CFG.RESULT_MAX_LONG });
    cv.width = out.width; cv.height = out.height;
    cv.getContext('2d').drawImage(out, 0, 0);
    el.cutBadge.hidden = !p.cut;
  }

  function updateToolbar(p) {
    var idx = p ? State.indexOfPage(p.id) : -1;
    el.pageTitle.textContent = p ? (pageTitle(p) + '  (' + (idx + 1) + '/' + State.pages.length + ')') : '—';
    el.btnPrev.disabled = idx <= 0; el.btnNext.disabled = idx < 0 || idx >= State.pages.length - 1;
    ['btnRedetect', 'btnReset', 'btnDelete', 'btnRotL', 'btnRotR'].forEach(function (k) { el[k].disabled = !p; });
    el.btnUp.disabled = idx <= 0; el.btnDown.disabled = idx < 0 || idx >= State.pages.length - 1;
    el.btnUndo.disabled = !Hist.canUndo; el.btnRedo.disabled = !Hist.canRedo;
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
    if (!dragBefore) dragBefore = Ops.snap(p);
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
    var before = dragBefore || Ops.snap(p); dragBefore = null;
    p.quad = quad; p.manual = true;
    recompute(p);
    Ops.record(id, before, 'Kéo góc cắt');
    renderResult(p); renderInfo(p); scheduleEnhance(150);
    editor.updateQuad(id, Warp.cloneQuad(p.quad));
    Log.info('Chỉnh tay 4 góc', { page: id, quad: quad.map(function (q) { return [Math.round(q.x), Math.round(q.y)]; }), dpi: Math.round(p.dpi), level: p.level });
  }

  async function onReset() {
    var p = currentPage(); if (!p || !curSrc) return;
    var before = Ops.snap(p);
    p.quad = Warp.cloneQuad(p.autoQuad); p.method = p.autoMethod; p.manual = false;
    recompute(p); Ops.record(p.id, before, 'Về góc ban đầu');
    editor.updateQuad(p.id, Warp.cloneQuad(p.quad)); renderResult(p); renderInfo(p); scheduleEnhance(150);
    toast('Đã trả 4 góc về lúc web tự cắt lần đầu.');
  }

  function center(q) { var x = 0, y = 0; q.forEach(function (c) { x += c.x; y += c.y; }); return { x: x / 4, y: y / 4 }; }

  async function onRedetect(forceMethod) {
    var p = currentPage(); if (!p || !curSrc) return;
    var an = Loader.analysisOf(curSrc);
    var alt = (typeof forceMethod === 'string') ? forceMethod : (p.method === 'rows' ? 'camera' : 'rows');
    var res = NS.Detect.detectPages(an.gray, an.w, an.h, { force: alt });
    if (res.method === 'whole') { toast('Cách tìm khác cũng không thấy tờ giấy. Hãy kéo 4 góc bằng tay.', 'warn'); return; }
    var c0 = center(p.quad), best = null, bd = Infinity;
    res.pages.forEach(function (dp) {
      var q = Loader.scaleQuad(dp.quad, an.sx, an.sy), c = center(q), d = Math.hypot(c.x - c0.x, c.y - c0.y);
      if (d < bd) { bd = d; best = { q: q, dp: dp }; }
    });
    var same = best.q.every(function (pt, i) { return Math.hypot(pt.x - p.quad[i].x, pt.y - p.quad[i].y) < curSrc.width * 0.01; });
    if (same) { toast('Cắt tự động lại cho kết quả giống cũ. Hãy kéo 4 góc bằng tay nếu chưa đúng.'); return; }
    var before = Ops.snap(p);
    p.quad = best.q; p.method = res.method; p.methodInfo = { fill: best.dp.fill, multi: best.dp.multi }; p.manual = false;
    recompute(p); Ops.record(p.id, before, 'Cắt tự động lại');
    editor.updateQuad(p.id, Warp.cloneQuad(p.quad)); renderResult(p); renderInfo(p); scheduleEnhance(150);
    toast('Đã cắt lại theo cách khác. Hãy xem kỹ 4 góc.', 'warn');
  }

  // Đổi loại hình bằng tay: áp cài sẵn của loại đó + tìm trang lại theo cách hợp loại
  async function onTypeChange(newType) {
    var p = currentPage(); if (!p) return;
    var img = State.getImage(p.imageId); if (!img || img.type === newType) return;
    var pre = NS.CONFIG.presets[newType] || {};
    State.pagesOfImage(img.id).forEach(function (q) {
      if (q.settingsManual) return;
      var before = Ops.snap(q); Object.assign(Ops.ensure(q), pre); Ops.record(q.id, before, 'Đổi loại hình', 'type:' + q.id);
    });
    img.type = newType; State.notify('pages');
    var wantCamera = newType === 'camera';
    if (wantCamera !== (p.method === 'camera')) await onRedetect(wantCamera ? 'camera' : 'rows');
    syncPanel(p); scheduleEnhance(80);
    toast('Đã đổi loại hình và dùng cài đặt phù hợp loại này (trang đã chỉnh riêng bằng tay thì giữ nguyên).');
  }

  async function onDelete() {
    var p = currentPage(); if (!p) return;
    var ok = await confirmBox('Xóa trang này?', pageTitle(p) + ' sẽ bị bỏ khỏi danh sách. Hình gốc vẫn còn nguyên trong thư mục của Thi. Bấm Ctrl+Z nếu xóa nhầm.', 'Xóa trang');
    if (!ok) return;
    Log.info('Xóa trang', pageTitle(p));
    Ops.removeMany([p.id], 'Xóa trang');
    if (!State.pages.length) { currentId = null; curSrc = null; refreshScreens(); }
  }

  async function onRotate(delta) { var p = currentPage(); if (p) await Ops.rotate(p.id, delta); }
  function onMove(d) { var p = currentPage(); if (p) Ops.move(p.id, State.indexOfPage(p.id) + d); }
  async function onUndo() { var l = await Hist.undo(); if (l) toast('Đã hoàn tác: ' + l); }
  async function onRedo() { var l = await Hist.redo(); if (l) toast('Đã làm lại: ' + l); }

  // Sau hoàn tác / xoay...: vẽ lại màn hình của trang đang mở
  function refreshCurrentView(pid) {
    var p = currentPage(); if (!p) return;
    if (pid !== undefined && pid !== null && pid !== p.id) return;
    if (curSrc) {
      editor.setQuads(State.pagesOfImage(p.imageId).map(function (q) { return { id: q.id, quad: Warp.cloneQuad(q.quad) }; }), p.id);
      renderResult(p);
    }
    updateToolbar(p); syncPanel(p); renderInfo(p); scheduleEnhance(100);
  }

  // ------------------------------------------------------------- chỉnh trắng đen (v1.1)
  function settingsOf(p) { if (!p.settings) p.settings = NS.Enhance.defaults(); return p.settings; }

  function setTab(t) {
    tab = t; NS.Settings.set('tab', t);
    el.viewCut.hidden = t !== 'cut'; el.viewBw.hidden = t !== 'bw';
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
      var crop = NS.Pipe.crop(src, p, { maxW: 2480 });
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
    var before = Ops.snap(p), st = settingsOf(p);
    for (var k in patch) if (Object.prototype.hasOwnProperty.call(patch, k)) st[k] = patch[k];
    p.settingsManual = true; Ops.remember(st);
    Ops.record(p.id, before, 'Đổi cài đặt trắng đen', 'set:' + p.id + ':' + Object.keys(patch).join(','));
    syncPanel(p); scheduleEnhance(delay); State.notify('page:' + p.id); updateToolbar(p);
  }

  // Áp dụng cài đặt trang đang xem cho nhiều trang (hỏi trước khi ghi đè trang đã chỉnh riêng; không đụng 4 góc)
  async function applyTo(which) {
    var p = currentPage(); if (!p) return;
    var targets = State.pages.filter(function (q) { return q.id !== p.id && (which === 'all' || q.selected !== false); });
    if (!targets.length) { toast('Không có trang nào khác để áp dụng.', 'warn'); return; }
    var manual = targets.filter(function (q) { return q.settingsManual; });
    if (manual.length) {
      var r = await confirmBox('Có ' + manual.length + ' trang đã chỉnh riêng', 'Trong ' + targets.length + ' trang sắp áp dụng, có ' + manual.length + ' trang Thi đã chỉnh trắng đen riêng bằng tay. Ghi đè cả những trang đó?',
        'Ghi đè cả những trang đó', 'Hủy', { okClass: 'btn-danger', third: 'Chỉ trang chưa chỉnh riêng' });
      if (r === false) return;
      if (r === 'third') targets = targets.filter(function (q) { return !q.settingsManual; });
    }
    if (!targets.length) { toast('Không còn trang nào để áp dụng.'); return; }
    var n = Ops.applySettingsTo(settingsOf(p), targets);
    Log.info('Áp dụng cài đặt cho nhiều trang', { so_trang: n, cach: which });
    toast('Đã áp dụng kiểu trắng đen cho ' + n + ' trang. 4 góc cắt không bị đổi. Bấm Ctrl+Z để hoàn tác.');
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
    el.btnDefaults.onclick = function () { var p = currentPage(); if (!p) return; var before = Ops.snap(p); p.settings = NS.Enhance.defaults(); p.settingsManual = false; Ops.remember(p.settings); Ops.record(p.id, before, 'Đặt lại về Cân bằng'); syncPanel(p); scheduleEnhance(50); State.notify('page:' + p.id); toast('Đã đặt trang này về kiểu Cân bằng mặc định.'); };
    el.btnApplyAll.onclick = function () { applyTo('all'); };
    el.btnApplyTicked.onclick = function () { applyTo('ticked'); };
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

  async function resolveDups() {
    if (dupBusy) return; dupBusy = true;
    try {
      var q = Loader.dupQueue.splice(0);
      for (var i = 0; i < q.length; i++) {
        var it = q[i];
        if (!State.getPage(it.page.id) || !State.getPage(it.old.id)) continue;
        var oldImg = State.getImage(it.old.imageId), node = make('div');
        node.appendChild(make('p', '', 'Độ giống: ' + it.sim + '%. Web chỉ so hình dạng ảnh (không đọc chữ). Web KHÔNG tự xóa, Thi quyết định.'));
        var pair = make('div', 'dup-pair');
        [[it.old, 'Hình đã có (' + pageTitle(it.old) + ')'], [it.page, 'Hình mới (' + pageTitle(it.page) + ')']].forEach(function (x) {
          var f = make('figure'), im = new Image(); im.src = x[0].thumb; im.alt = ''; f.appendChild(im); f.appendChild(make('figcaption', '', x[1])); pair.appendChild(f);
        });
        node.appendChild(pair);
        var more = q.length - i - 1;
        var del = await confirmBox('Hình này giống hình số ' + (oldImg ? oldImg.ordinal : '?') + (more ? '  (còn ' + more + ' hình trùng nữa)' : ''), node, 'Xóa hình mới', 'Giữ cả hai', { okClass: 'btn-danger', wide: true, third: more ? 'Giữ cả hai cho tất cả hình còn lại' : null });
        if (del === 'third') break;
        if (del === true) { Ops.removeMany(State.pagesOfImage(it.page.imageId).map(function (p) { return p.id; }), 'Xóa hình trùng'); Log.info('Xóa hình trùng', { sim: it.sim }); }
      }
    } finally { dupBusy = false; }
  }

  function fmtMb(b) { return (b / 1048576 < 10 ? (b / 1048576).toFixed(1) : Math.round(b / 1048576)) + ' MB'; }
  var storeTimer = null;
  function updateStoreInfo() {
    clearTimeout(storeTimer);
    storeTimer = setTimeout(async function () {
      if (!NS.Store.ok) { el.storeInfo.textContent = 'Không lưu được lịch sử (trình duyệt đang chặn).'; return; }
      var u = await NS.Store.usage();
      el.storeInfo.textContent = 'Lịch sử lưu trên máy này' + (u === null ? '' : ': ' + fmtMb(u)) + ' · chỉ có ở trình duyệt này';
    }, 600);
  }
  async function onClearAll() {
    var ok = await confirmBox('Xóa hết?', 'Xóa toàn bộ trang đã làm và lịch sử đã lưu trong trình duyệt. Hình gốc trong thư mục của Thi không bị đụng tới. Việc này không hoàn tác được.', 'Xóa hết');
    if (!ok) return;
    await NS.Store.clear(); State.clearAll(); Hist.clear(); Loader.releaseAll(); currentId = null; curSrc = null; enhCache = null;
    screenName = 'work'; refreshScreens(); updateStoreInfo(); Log.info('Xóa hết lịch sử'); toast('Đã xóa hết.');
  }

  function onFailures(list) {
    toast('Có ' + list.length + ' hình không đọc được: ' + list.slice(0, 3).map(function (f) { return f.name; }).join(', ') +
      '. Nếu là hình HEIC, hãy lưu thành JPG hoặc PNG rồi thêm lại.', 'error', true);
  }

  // ------------------------------------------------------------- khởi động
  function init() {
    ['screenEmpty', 'screenWork', 'list', 'countText', 'summaryText', 'progress', 'progressText', 'progressBar', 'info', 'toasts', 'modal',
      'pageTitle', 'btnPrev', 'btnNext', 'btnRedetect', 'btnReset', 'btnDelete', 'busy', 'cutBadge', 'resultCanvas', 'fileInput', 'dropOverlay',
      'tabCut', 'tabBw', 'viewCut', 'viewBw', 'bwCanvas', 'segView', 'btnSoi', 'enhBusy', 'modes', 'segColor', 'rBold', 'rClean', 'rSharp',
      'oBold', 'oClean', 'oSharp', 'cSaver', 'cTrim', 'trimHint', 'btnDefaults',
      'screenPrint', 'btnUndo', 'btnRedo', 'btnRotL', 'btnRotR', 'btnUp', 'btnDown', 'btnApplyAll', 'btnApplyTicked', 'storeInfo', 'btnClearAll']
      .forEach(function (k) { el[k] = $(k); });
    $('version').textContent = CFG.VERSION; $('versionFoot').textContent = CFG.VERSION;
    document.title = CFG.APP_NAME + ' ' + CFG.VERSION;

    editor = new NS.CropEditor($('editorCanvas'), { onDrag: onDrag, onCommit: onCommit });

    NS.Soi.init();
    bindBw();
    NS.PrintUI.init({ toast: toast, confirmBox: confirmBox, showScreen: showScreen, goPage: goPage });
    Ops.hooks.pageChanged = refreshCurrentView;
    Hist.onChange(function () { updateToolbar(currentPage()); });
    $('btnLog').onclick = function () { Log.download(); };
    function chooseFiles() { el.fileInput.value = ''; el.fileInput.click(); }
    $('btnChoose').onclick = function (e) { e.stopPropagation(); chooseFiles(); };
    $('btnAdd').onclick = chooseFiles;
    $('dropzone').onclick = chooseFiles;
    $('dropzone').addEventListener('keydown', function (e) { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); chooseFiles(); } });
    el.fileInput.onchange = function () { addFiles(el.fileInput.files, 'chon'); };

    el.list.addEventListener('click', function (e) {
      if (e.target.getAttribute && e.target.getAttribute('data-tick')) {
        var tp = State.getPage(parseInt(e.target.getAttribute('data-tick'), 10)); if (tp) { tp.selected = e.target.checked; State.notify('page:' + tp.id); }
        e.stopPropagation(); return;
      }
      var it = e.target.closest ? e.target.closest('.item') : null;
      if (it) State.select(parseInt(it.getAttribute('data-id'), 10));
    });
    var dragId = null;
    el.list.addEventListener('dragstart', function (e) { var it = e.target.closest ? e.target.closest('.item') : null; if (!it) return; dragId = parseInt(it.getAttribute('data-id'), 10); e.dataTransfer.effectAllowed = 'move'; try { e.dataTransfer.setData('text/plain', 'trang'); } catch (x) { /* bỏ qua */ } });
    el.list.addEventListener('dragover', function (e) { if (dragId === null) return; e.preventDefault(); var it = e.target.closest ? e.target.closest('.item') : null; Array.prototype.forEach.call(el.list.querySelectorAll('.dragover'), function (x) { x.classList.remove('dragover'); }); if (it) it.classList.add('dragover'); });
    el.list.addEventListener('drop', function (e) {
      if (dragId === null) return; e.preventDefault(); e.stopPropagation();
      var it = e.target.closest ? e.target.closest('.item') : null, id = dragId; dragId = null;
      if (it) Ops.move(id, State.indexOfPage(parseInt(it.getAttribute('data-id'), 10)));
    });
    el.list.addEventListener('dragend', function () { dragId = null; Array.prototype.forEach.call(el.list.querySelectorAll('.dragover'), function (x) { x.classList.remove('dragover'); }); });
    el.btnPrev.onclick = function () { State.selectOffset(-1); };
    el.btnNext.onclick = function () { State.selectOffset(1); };
    $('btnFit').onclick = function () { editor.fit(); editor.render(); };
    $('btnZoomIn').onclick = function () { editor.zoomBy(1.4); };
    $('btnZoomOut').onclick = function () { editor.zoomBy(1 / 1.4); };
    el.btnDelete.onclick = onDelete;
    el.btnReset.onclick = onReset;
    el.btnRedetect.onclick = function () { onRedetect(); };
    el.btnUndo.onclick = onUndo; el.btnRedo.onclick = onRedo;
    el.btnRotL.onclick = function () { onRotate(-90); }; el.btnRotR.onclick = function () { onRotate(90); };
    el.btnUp.onclick = function () { onMove(-1); }; el.btnDown.onclick = function () { onMove(1); };
    el.btnClearAll.onclick = onClearAll;
    function stepKey(id, fn) { var e = $(id); e.onclick = fn; e.addEventListener('keydown', function (ev) { if (ev.key === 'Enter' || ev.key === ' ') { ev.preventDefault(); fn(); } }); }
    stepKey('step1', chooseFiles); stepKey('step2', function () { if (State.pages.length) showScreen('work'); }); stepKey('step3', function () { showScreen('print'); });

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
      var tag = (e.target && e.target.tagName) || '', typing = (tag === 'INPUT' && e.target.type !== 'range' && e.target.type !== 'checkbox') || tag === 'TEXTAREA';
      if ((e.ctrlKey || e.metaKey) && !e.altKey && !typing && screenName === 'work') {
        var k = e.key.toLowerCase();
        if (k === 'z' && !e.shiftKey) { e.preventDefault(); onUndo(); return; }
        if (k === 'y' || (k === 'z' && e.shiftKey)) { e.preventDefault(); onRedo(); return; }
      }
      if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return;
      if (e.ctrlKey || e.metaKey || e.altKey) return;
      if (screenName !== 'work') return;
      if (e.key === 'ArrowLeft' || e.key === 'ArrowUp') { e.preventDefault(); State.selectOffset(-1); }
      else if (e.key === 'ArrowRight' || e.key === 'ArrowDown') { e.preventDefault(); State.selectOffset(1); }
      else if (e.key === 'Delete') { e.preventDefault(); onDelete(); }
    });

    Loader.onProgress = onProgress;
    Loader.onFailures = onFailures;
    Loader.onBatchDone = function () { resolveDups(); };
    NS.Store.onSaved = updateStoreInfo;
    Log.onEvent(function (level, msg) { if (level === 'LOI' && msg.indexOf('Lỗi chương trình') === 0) toast('Có lỗi bất ngờ. Hãy bấm "Tải log.txt" rồi gửi cho Claude.', 'error', true); });

    State.on(function (what) {
      if (what === 'pages' || what === 'select' || (typeof what === 'string' && what.indexOf('page:') === 0)) renderList();
      if (what === 'pages' || (typeof what === 'string' && what.indexOf('page:') === 0)) NS.Store.saveSoon();
      if (what === 'pages' || what === 'select') {
        updateToolbar(currentPage());
        if (State.selectedId !== currentId) openPage(State.selectedId);
      }
      refreshScreens();
    });

    renderInfo(null); updateToolbar(null); refreshScreens();
    setTab(NS.Settings.get('tab', 'cut') === 'bw' ? 'bw' : 'cut');
    Log.info('Giao diện sẵn sàng');
    (async function () {
      await NS.Store.init();
      var d = await NS.Store.load();
      if (d && !State.pages.length && !Loader.isBusy) { State.restore(d); toast('Đã mở lại ' + d.pages.length + ' trang của lần làm trước. Hình gốc không bị sửa.'); Log.info('Mở lại lịch sử', { so_trang: d.pages.length }); }
      updateStoreInfo();
    })();
  }

  // Dùng cho kiểm tra tự động: lấy trang đã cắt ở cỡ gốc
  NS.App = {
    setTab: setTab, showScreen: showScreen, undo: onUndo, redo: onRedo, rotate: onRotate, move: onMove, applyTo: applyTo, resolveDups: resolveDups, getEnh: function () { return enhCache; }, flushEnhance: function () { clearTimeout(enhTimer); return runEnhance(); },
    exportPageCanvas: async function (pageId, opts) {
      var p = State.getPage(pageId); var src = await Loader.getSource(p.imageId);
      return NS.Pipe.crop(src, p, opts || {});
    }
  };

  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', init); else init();
})();
