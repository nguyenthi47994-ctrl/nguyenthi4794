/* ===== Điều khiển chính: nạp file, danh sách, chuyển trang, phóng to/thu nhỏ ===== */
(function () {
  'use strict';

  var $ = function (id) { return document.getElementById(id); };

  var items = [];            // danh sách trang
  var cur = -1;              // vị trí trang đang xem
  var zoomMode = 'fit';      // 'fit' | 'fitw' | 'manual'
  var manualWidth = 700;     // bề rộng khi chỉnh tay (px)
  var busy = false;          // đang nạp file

  var el = {
    btnAdd: $('btnAdd'), btnClear: $('btnClear'), btnLog: $('btnLog'), fileInput: $('fileInput'),
    thumbs: $('thumbs'), countBadge: $('countBadge'),
    btnPrev: $('btnPrev'), btnNext: $('btnNext'), pageInfo: $('pageInfo'), docTitle: $('docTitle'),
    btnZoomIn: $('btnZoomIn'), btnZoomOut: $('btnZoomOut'), btnFit: $('btnFit'), btnFitW: $('btnFitW'),
    zoomLabel: $('zoomLabel'),
    stage: $('stage'), empty: $('empty'), paperBox: $('paperBox'), mainCanvas: $('mainCanvas'),
    loading: $('loading'), statusText: $('statusText'), dropveil: $('dropveil'), verText: $('verText')
  };

  el.verText.textContent = CONFIG.version;
  document.title = 'Phiếu PDF ' + CONFIG.version + ' - Xem nhanh & In A4';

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
      del.addEventListener('click', function (e) { e.stopPropagation(); removeAt(idx); });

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

      card.appendChild(num); card.appendChild(del); card.appendChild(frame); card.appendChild(cap);
      card.addEventListener('click', function () { select(idx); });
      el.thumbs.appendChild(card);

      if (io) io.observe(cv);
      else { thumbQueue.push({ item: item, canvas: cv }); }
    });
    if (!io) pumpThumbs();
    el.countBadge.textContent = items.length;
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

  var redrawTimer = null;
  function redraw() {
    var item = items[cur];
    if (!item) return;
    Viewer.baseSize(item).then(function (base) {
      if (items[cur] !== item) return;
      var w = currentWidth(base);
      manualWidth = w;                                   // để + và − bắt đầu từ cỡ đang thấy
      el.zoomLabel.textContent = Math.round(w / (base.w * 4 / 3) * 100) + '%';
      el.loading.hidden = false;
      return Viewer.drawMain(item, el.mainCanvas, w).then(function (r) {
        if (!r.skipped) el.loading.hidden = true;
      });
    }).catch(function (err) {
      el.loading.hidden = true;
      Log.error('Lỗi vẽ trang: ' + (err && err.message ? err.message : err));
      status('Không vẽ được trang này. Bấm "Tải log.txt" rồi gửi Claude.', true);
    });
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
    el.empty.hidden = has;
    el.paperBox.hidden = !has;
    if (!has) el.loading.hidden = true;
    [el.btnZoomIn, el.btnZoomOut, el.btnFit, el.btnFitW].forEach(function (b) { b.disabled = !has; });
    el.btnPrev.disabled = !has || cur <= 0;
    el.btnNext.disabled = !has || cur >= items.length - 1;
    el.btnClear.disabled = !has;
    el.btnFit.classList.toggle('on', zoomMode === 'fit');
    el.btnFitW.classList.toggle('on', zoomMode === 'fitw');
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
    var item = items[idx];
    Viewer.forget(item);
    items.splice(idx, 1);
    if (items.length === 0) { cur = -1; Viewer.cancelMain(); }
    else if (idx < cur) cur--;
    else if (idx === cur) cur = Math.min(cur, items.length - 1);
    renderList();
    updateUi();
    if (items.length) { markActive(); redraw(); }
    status('Đã bỏ 1 trang khỏi danh sách. Còn ' + items.length + ' trang.');
  }

  function clearAll() {
    if (!items.length) return;
    if (!window.confirm('Bỏ hết ' + items.length + ' trang khỏi danh sách?\n(File PDF gốc trên máy không bị xóa.)')) return;
    items.forEach(Viewer.forget);
    items = []; cur = -1;
    Viewer.cancelMain();
    renderList();
    updateUi();
    status('Đã xóa danh sách. Sẵn sàng nạp file mới.');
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

  document.addEventListener('keydown', function (e) {
    if (e.target && /input|textarea|select/i.test(e.target.tagName)) return;
    if (!items.length) return;
    if (e.key === 'ArrowLeft' || e.key === 'PageUp') { select(cur - 1); e.preventDefault(); }
    else if (e.key === 'ArrowRight' || e.key === 'PageDown') { select(cur + 1); e.preventDefault(); }
    else if (e.key === 'Home') { select(0); e.preventDefault(); }
    else if (e.key === 'End') { select(items.length - 1); e.preventDefault(); }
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
