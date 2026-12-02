/* print-ui.js - Màn hình "In / Lưu PDF": lưới xem lại tất cả tờ, cài đặt lề/chân tờ, hộp báo trang mờ, in, PDF, ZIP, tờ thử máy in. */
(function () {
  var NS = window.CatA4 = window.CatA4 || {};
  var State = NS.State, Log = NS.Logger, C = NS.CONFIG, Q = NS.Quality;
  var PU = {};
  var api = null, ps = null, token = 0, busy = false, cards = {}, chosenId = null, repaintTimer = null, renderDone = Promise.resolve();
  function $(id) { return document.getElementById(id); }
  function make(tag, cls, text) { var e = document.createElement(tag); if (cls) e.className = cls; if (text !== undefined) e.textContent = text; return e; }

  var FIELDS = [
    ['pClamp', 'clampEdge', 'str'], ['pClampMm', 'clampMm', 'num'], ['pMarginT', 'marginT', 'num'], ['pMarginR', 'marginR', 'num'],
    ['pMarginB', 'marginB', 'num'], ['pMarginL', 'marginL', 'num'], ['pMaxFit', 'maxFit', 'chk'], ['pFill', 'fillNearA4', 'chk'],
    ['pShowName', 'showName', 'chk'], ['pName', 'name', 'str'], ['pShowDate', 'showDate', 'chk'], ['pDate', 'date', 'str'],
    ['pShowNum', 'showNum', 'chk'], ['pInk', 'inkLabel', 'chk']
  ];
  function savePs() { NS.Settings.set('print', ps); }
  function selectedPages() { return State.pages.filter(function (p) { return p.selected !== false; }); }

  function syncFields() {
    FIELDS.forEach(function (f) {
      var e = $(f[0]), v = ps[f[1]];
      if (f[2] === 'chk') e.checked = !!v; else e.value = v;
    });
    $('oClampMm').textContent = ps.clampMm;
    var off = !!ps.maxFit;
    ['pClamp', 'pClampMm', 'pMarginT', 'pMarginR', 'pMarginB', 'pMarginL'].forEach(function (id) { $(id).disabled = off; });
    $('pClampMm').disabled = off || ps.clampEdge === 'none';
  }
  function bindFields() {
    FIELDS.forEach(function (f) {
      var e = $(f[0]);
      var h = function () {
        var v = f[2] === 'chk' ? e.checked : (f[2] === 'num' ? Math.max(+e.min || 0, Math.min(+e.max || 99, parseFloat(e.value) || 0)) : e.value);
        ps[f[1]] = v; savePs(); syncFields(); scheduleRepaint();
      };
      e.addEventListener(f[2] === 'str' && e.tagName === 'INPUT' ? 'input' : 'change', h);
      if (f[2] === 'num' && e.type === 'range') e.addEventListener('input', h);
    });
  }

  // ------------------------------------------------------------ lưới tờ
  function chipsFor(p) {
    var box = make('div', 'chips');
    var lv = make('span', 'chip ' + p.level, Q.LABEL[p.level]); lv.title = Q.LONG[p.level]; box.appendChild(lv);
    if (p.cut) box.appendChild(make('span', 'chip alert', 'TRANG CỤT'));
    if (p.status === 'review') box.appendChild(make('span', 'chip review', 'Cần xem lại'));
    if (p.loss && p.loss.flag) box.appendChild(make('span', 'chip alert', 'MẤT NÉT?'));
    return box;
  }
  function build() {
    var grid = $('prGrid'); grid.textContent = ''; cards = {};
    State.pages.forEach(function (p) {
      var c = make('div', 'card'), head = make('div', 'head'), cb = document.createElement('input');
      cb.type = 'checkbox'; cb.checked = p.selected !== false;
      cb.addEventListener('click', function (e) { e.stopPropagation(); });
      cb.addEventListener('change', function () { p.selected = cb.checked; State.notify('page:' + p.id); render(); });
      var lab = make('span', '', ''); head.appendChild(cb); head.appendChild(lab);
      var im = new Image(); im.src = p.thumb; im.alt = '';
      var cv = document.createElement('canvas'); cv.width = 2; cv.height = 2; cv.hidden = true;
      var info = make('div', 'muted', NS.Export.pageLabel(p));
      c.appendChild(head); c.appendChild(im); c.appendChild(cv); c.appendChild(info); c.appendChild(chipsFor(p));
      c.addEventListener('click', function () { chosenId = p.id; markChosen(); enlarge(p); });
      grid.appendChild(c);
      cards[p.id] = { el: c, cb: cb, lab: lab, img: im, cv: cv, chips: c.lastChild };
    });
    markChosen();
  }
  function markChosen() { Object.keys(cards).forEach(function (id) { cards[id].el.classList.toggle('sel', +id === chosenId); }); }

  async function paintCard(p, n, N) {
    var k = cards[p.id]; if (!k) return;
    k.cb.checked = p.selected !== false; k.el.classList.toggle('off', p.selected === false);
    k.lab.textContent = p.selected === false ? 'Không in' : 'Tờ ' + n + '/' + N;
    var nc = chipsFor(p); k.el.replaceChild(nc, k.chips); k.chips = nc;
    var e = NS.Export.getProcBlob(p.id);
    if (p.selected === false || !e) return;
    var bmp = await createImageBitmap(e.blob);
    var sh = NS.Sheet.compose(bmp, { scale: 0.16, ps: ps, n: n, N: N, low: p.level === 'red', preview: true });
    if (bmp.close) bmp.close();
    k.cv.width = sh.width; k.cv.height = sh.height; k.cv.getContext('2d').drawImage(sh, 0, 0);
    k.cv.hidden = false; k.img.hidden = true;
  }
  async function repaint() {
    var sel = selectedPages(), N = sel.length, i = 0;
    for (var a = 0; a < State.pages.length; a++) {
      var p = State.pages[a], n = p.selected === false ? 0 : ++i;
      await paintCard(p, n, N);
    }
    renderSummary();
  }
  function scheduleRepaint() { clearTimeout(repaintTimer); repaintTimer = setTimeout(function () { repaint(); }, 200); }

  function renderSummary() {
    var sel = selectedPages(), pf = NS.Export.preflight(sel), box = $('prSummary'); box.textContent = '';
    if (!pf.n) { box.textContent = 'Chưa tick trang nào để in.'; $('btnProblems').hidden = true; $('prProblems').hidden = true; return; }
    box.appendChild(document.createTextNode('Sẽ in '));
    box.appendChild(make('b', '', pf.n + ' tờ')); box.appendChild(document.createTextNode(': '));
    function part(txt, cls, last) { box.appendChild(make('span', cls, txt)); if (!last) box.appendChild(document.createTextNode(', ')); }
    part(pf.green + ' rõ', 'ok'); part(pf.yellow + ' tạm', pf.yellow ? 'warn' : ''); part(pf.red + ' mờ', pf.red ? 'bad' : '');
    part(pf.cut + ' trang cụt', pf.cut ? 'bad' : ''); part(pf.review + ' cần xem lại', pf.review ? 'warn' : '', !pf.loss);
    if (pf.loss) part(pf.loss + ' có thể mất nét', 'bad', true);
    var hasProblems = pf.problems.length > 0;
    $('btnProblems').hidden = !hasProblems; $('btnProblems').textContent = 'Xem ' + pf.problems.length + ' trang có vấn đề';
    var list = $('prProblems'); list.textContent = '';
    pf.problems.forEach(function (it) {
      var row = make('div'); row.appendChild(make('b', '', 'Tờ ' + it.sheet + ' · ' + NS.Export.pageLabel(it.page)));
      row.appendChild(make('span', 'why', it.reasons.join(' · ')));
      var b = make('button', 'btn btn-sm', 'Mở trang'); b.onclick = function () { api.goPage(it.page.id); }; row.appendChild(b);
      list.appendChild(row);
    });
    if (!hasProblems) list.hidden = true;
  }

  function setProgress(text, frac) {
    var box = $('prProgress');
    if (text === null) { box.hidden = true; return; }
    box.hidden = false; $('prProgressText').textContent = text; $('prProgressBar').style.width = Math.round(frac * 100) + '%';
  }
  function setBusy(v) { busy = v; ['btnPrBack', 'btnPrTest', 'btnPrOne', 'btnPrZip', 'btnPrPdf', 'btnPrPrint'].forEach(function (id) { $(id).disabled = v; }); }

  // chuẩn bị toàn bộ tờ in: chỉnh trắng đen + KIỂM TRA MẤT NÉT cho MỌI trang đã tick
  async function render() {
    var my = ++token;
    renderDone = (async function () {
      build();
      var sel = selectedPages(), N = sel.length;
      if (!N) { renderSummary(); setProgress(null); return; }
      setBusy(true);
      try {
        for (var i = 0; i < N; i++) {
          if (my !== token) return;
          setProgress('Đang chuẩn bị tờ in ' + (i + 1) + '/' + N + ' (chỉnh trắng đen + kiểm tra mất nét)…', i / N);
          await NS.Export.prepareProc(sel[i]);
          await paintOne(sel, i);
        }
        if (my === token) await repaint();
      } catch (e) {
        Log.error('Chuẩn bị tờ in bị lỗi', String(e && e.stack || e));
        api.toast('Chuẩn bị tờ in bị lỗi. Hãy bấm "Tải log.txt" rồi gửi cho Claude.', 'error', true);
      } finally { if (my === token) { setProgress(null); setBusy(false); } }
    })();
    return renderDone;
  }
  async function paintOne(sel, i) { await paintCard(sel[i], i + 1, sel.length); renderSummary(); }

  async function enlarge(p) {
    if (p.selected === false) { api.toast('Trang này đang không được tick để in.', 'warn'); return; }
    var e = NS.Export.getProcBlob(p.id); if (!e) return;
    var sel = selectedPages(), n = sel.indexOf(p) + 1, bmp = await createImageBitmap(e.blob);
    var sh = NS.Sheet.compose(bmp, { scale: 0.42, ps: ps, n: n, N: sel.length, low: p.level === 'red', preview: true });
    if (bmp.close) bmp.close();
    var box = make('div', 'preview-box'); box.appendChild(sh);
    box.appendChild(make('div', 'muted', 'Đường chấm xanh = lề. Đúng như sẽ in trên tờ A4. ' + NS.Export.pageLabel(p) + ' · ' + Math.round(p.dpi) + ' dpi (' + Q.LABEL[p.level] + ')'));
    await api.confirmBox('Tờ ' + n + '/' + sel.length, box, 'Đóng', null, { wide: true, hideCancel: true, okClass: 'btn-primary' });
  }

  // ------------------------------------------------------------ hộp báo trước khi in / lưu
  async function confirmProblems(pf, okLabel) {
    if (!pf.problems.length) return true;
    var node = make('div');
    var soft = pf.problems.filter(function (it) { return it.page.level !== 'green'; });
    if (soft.length) {
      node.appendChild(make('p', '', 'Có ' + soft.length + ' trang mờ hoặc chữ nhỏ khó đọc: ' + soft.map(function (it) { return 'Tờ ' + it.sheet + ' (' + NS.Export.pageLabel(it.page) + (it.page.level === 'red' ? ', MỜ' : ', tạm') + ')'; }).join('; ') + '. Số nhỏ trên các trang này cần đối chiếu với bản gốc.'));
    }
    var others = pf.problems.filter(function (it) { return it.page.cut || it.page.status === 'review' || (it.page.loss && it.page.loss.flag) || (it.page.flags || []).some(function (f) { return f.code === 'edge'; }); });
    if (others.length) {
      node.appendChild(make('p', '', 'Ngoài ra cần xem kỹ:'));
      var ul = make('ul');
      others.forEach(function (it) {
        var r = it.reasons.filter(function (t) { return t.indexOf('MỜ') !== 0 && t.indexOf('Tạm được') !== 0; });
        if (r.length) ul.appendChild(make('li', '', 'Tờ ' + it.sheet + ' (' + NS.Export.pageLabel(it.page) + '): ' + r.join('; ')));
      });
      node.appendChild(ul);
    }
    return api.confirmBox('Còn ' + pf.problems.length + ' trang cần chú ý', node, okLabel, 'Quay lại', { okClass: 'btn-primary' });
  }
  async function ensureUnderstood() {
    if (ps.understood) return true;
    var node = make('div'), ol = make('ol');
    ['Chọn Tỉ lệ 100% (không chọn "Vừa trang")', 'Lề: Không', 'Tắt "Đầu trang và chân trang"'].forEach(function (t) { ol.appendChild(make('li', '', t)); });
    node.appendChild(make('p', '', 'Khi hộp thoại in của trình duyệt hiện ra, Thi nhớ:')); node.appendChild(ol);
    var lab = make('label', 'check'), cb = document.createElement('input'); cb.type = 'checkbox';
    lab.appendChild(cb); lab.appendChild(make('span', '', 'Đã hiểu, không nhắc lại'));
    node.appendChild(lab);
    var ok = await api.confirmBox('Trước khi in', node, 'Mở hộp thoại in', 'Quay lại', { okClass: 'btn-primary' });
    if (ok && cb.checked) { ps.understood = true; savePs(); }
    return ok;
  }

  // ------------------------------------------------------------ các nút
  async function run(kind) {
    if (busy) return;
    var pages = selectedPages();
    if (kind !== 'test' && !pages.length) { api.toast('Chưa tick trang nào để in.', 'warn'); return; }
    try {
      if (kind !== 'test') { await renderDone; pages = selectedPages(); }
      var pf = NS.Export.preflight(pages);
      if (kind !== 'test') {
        var okLabel = (kind === 'pdf' || kind === 'zip') ? 'Vẫn lưu' : 'Vẫn in';
        if (!(await confirmProblems(pf, okLabel))) return;
      }
      if ((kind === 'print' || kind === 'one' || kind === 'test') && !(await ensureUnderstood())) return;
      setBusy(true);
      var only = null;
      if (kind === 'one') { only = (chosenId && pages.some(function (p) { return p.id === chosenId; })) ? chosenId : pages[0].id; }
      var sheets;
      if (kind === 'test') sheets = await NS.Export.buildTestSheets(ps);
      else sheets = await NS.Export.buildSheets(pages, ps, function (d, t) { setProgress('Đang tạo tờ in ' + d + '/' + t + '…', d / t); }, only ? { only: only } : null);
      setProgress(null);
      if (kind === 'pdf') { setProgress('Đang ghép file PDF…', 0.5); await NS.Export.savePdf(sheets); setProgress(null); api.toast('Đã lưu PDF (' + sheets.length + ' tờ A4). Khi in từ PDF hãy chọn "Kích thước thực", không chọn "Vừa trang".'); }
      else if (kind === 'zip') { setProgress('Đang ghép bộ hồ sơ…', 0.5); await NS.Export.saveZip(pages, sheets); setProgress(null); api.toast('Đã lưu bộ hồ sơ ZIP: PDF + ảnh gốc nguyên vẹn + danh sách.'); }
      else { await NS.Export.print(sheets); }
      Log.info('Xuất', { kind: kind, to: sheets.length });
    } catch (e) {
      Log.error('Lỗi khi in/lưu (' + kind + ')', String(e && e.stack || e));
      api.toast('Bị lỗi khi ' + (kind === 'pdf' || kind === 'zip' ? 'lưu' : 'in') + '. Hãy bấm "Tải log.txt" rồi gửi cho Claude.', 'error', true);
    } finally { setProgress(null); setBusy(false); }
  }

  PU.init = function (a) {
    api = a;
    ps = Object.assign({}, C.print.defaults, NS.Settings.get('print', {}));
    syncFields(); bindFields();
    $('btnPrBack').onclick = function () { api.showScreen('work'); };
    $('btnPrPrint').onclick = function () { run('print'); };
    $('btnPrOne').onclick = function () { run('one'); };
    $('btnPrPdf').onclick = function () { run('pdf'); };
    $('btnPrZip').onclick = function () { run('zip'); };
    $('btnPrTest').onclick = function () { run('test'); };
    $('btnProblems').onclick = function () { var l = $('prProblems'); l.hidden = !l.hidden; };
  };
  PU.open = function () { chosenId = null; syncFields(); return render(); };
  PU.get = function () { return ps; };
  PU.whenReady = function () { return renderDone; };
  NS.PrintUI = PU;
})();
