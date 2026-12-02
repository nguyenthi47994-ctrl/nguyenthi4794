/* loader.js - Nạp nhiều hình, đọc EXIF, dò trang, chấm độ rõ, tạo hình thu nhỏ.
 * Hình gốc KHÔNG BAO GIỜ bị sửa: chỉ đọc. Giữ tối đa vài hình gốc trong bộ nhớ, còn lại đọc lại khi cần. */
(function () {
  var NS = window.CatA4 = window.CatA4 || {};
  var CFG = NS.CONFIG, State = NS.State, Log = NS.Logger;

  var cache = [];                 // [{imageId, src}] mới dùng gần nhất ở cuối
  var pinnedId = null;            // hình đang mở trên màn hình: không bao giờ bị đóng khi dọn bộ nhớ
  var queue = [];
  var running = false;
  var doneCount = 0, totalCount = 0;
  var progressCb = null;
  var idleWaiters = [];
  var results = [];               // kết quả từng hình (để kiểm tra / ghi log)
  var failures = [];

  function tick() { return new Promise(function (r) { setTimeout(r, 0); }); }

  // ---------- Đọc hình (có xoay theo EXIF) ----------
  async function decode(file) {
    try {
      return await createImageBitmap(file, { imageOrientation: 'from-image' });
    } catch (e1) {
      try { return await createImageBitmap(file); } catch (e2) { /* thử cách cuối */ }
    }
    return await new Promise(function (resolve, reject) {
      var url = URL.createObjectURL(file), img = new Image();
      img.onload = function () {
        var c = NS.Warp.newCanvas(img.naturalWidth, img.naturalHeight);
        c.getContext('2d').drawImage(img, 0, 0);
        URL.revokeObjectURL(url); resolve(c);
      };
      img.onerror = function () { URL.revokeObjectURL(url); reject(new Error('Không đọc được hình')); };
      img.src = url;
    });
  }
  function release(src) { try { if (src && src.close) src.close(); } catch (e) { /* bỏ qua */ } }

  function cachePut(imageId, src) {
    cache = cache.filter(function (c) { if (c.imageId === imageId) { if (c.src !== src) release(c.src); return false; } return true; });
    cache.push({ imageId: imageId, src: src });
    while (cache.length > CFG.CACHE_SOURCES) {
      var victim = -1;
      for (var i = 0; i < cache.length; i++) { if (cache[i].imageId !== pinnedId && cache[i].imageId !== imageId) { victim = i; break; } }
      if (victim < 0) break;
      release(cache.splice(victim, 1)[0].src);
    }
  }
  async function getSource(imageId, pin) {
    if (pin) pinnedId = imageId;
    for (var i = 0; i < cache.length; i++) {
      if (cache[i].imageId === imageId) { var hit = cache.splice(i, 1)[0]; cache.push(hit); return hit.src; }
    }
    var img = State.getImage(imageId);
    if (!img) throw new Error('Không tìm thấy hình');
    var src = await decode(img.file);
    cachePut(imageId, src);
    return src;
  }
  function dropImage(imageId) {
    if (pinnedId === imageId) pinnedId = null;
    cache = cache.filter(function (c) { if (c.imageId === imageId) { release(c.src); return false; } return true; });
    State.removeImage(imageId);
  }

  // ---------- Bản thu nhỏ để dò trang ----------
  function analysisOf(src) {
    var W = Math.min(CFG.ANALYSIS_WIDTH, src.width);
    var H = Math.max(1, Math.round(src.height * W / src.width));
    var c = NS.Warp.newCanvas(W, H), ctx = c.getContext('2d', { willReadFrequently: true });
    ctx.imageSmoothingEnabled = true; ctx.imageSmoothingQuality = 'high';
    ctx.drawImage(src, 0, 0, W, H);
    var d = ctx.getImageData(0, 0, W, H).data, g = new Uint8Array(W * H);
    for (var i = 0, j = 0; i < g.length; i++, j += 4) g[i] = (d[j] * 77 + d[j + 1] * 150 + d[j + 2] * 29) >> 8;
    return { gray: g, w: W, h: H, sx: src.width / W, sy: src.height / H };
  }
  function scaleQuad(q, sx, sy) { return q.map(function (p) { return { x: p.x * sx, y: p.y * sy }; }); }

  function makeThumb(cv) {
    var w = CFG.THUMB_WIDTH, h = Math.max(1, Math.round(cv.height * w / cv.width));
    var t = NS.Warp.newCanvas(w, h), ctx = t.getContext('2d');
    ctx.fillStyle = '#fff'; ctx.fillRect(0, 0, w, h);
    ctx.imageSmoothingEnabled = true; ctx.imageSmoothingQuality = 'high';
    ctx.drawImage(cv, 0, 0, w, h);
    return t.toDataURL('image/jpeg', 0.82);
  }

  /** Tính lại mọi số liệu của 1 trang theo 4 góc hiện tại. Trả về "patch" để cập nhật. */
  function measure(page, src) {
    var img = State.getImage(page.imageId);
    var size = NS.Pipe.outSize(page);
    var dpi = size.w / CFG.A4_WIDTH_INCH;
    var cap = NS.Pipe.crop(src, page, { maxW: CFG.quality.evalWidth });
    var qa = NS.Quality.analyze(cap);
    var geo = NS.Detect.judge(page.quad, img.width, img.height, page.method, Object.assign({}, page.methodInfo, { manual: !!page.manual }));
    var flags = geo.flags.slice();
    if (qa.edges.length) {
      flags.push({ code: 'edge', level: 'warn', text: 'Chữ sát mép (' + qa.edges.join(', ') + '), có thể bị cắt. Nếu còn chỗ, hãy kéo góc ra xa hơn.' });
    }
    var orient = NS.Orient.analyze(cap), rotateWarn = false;
    if (orient.dir === 'vertical') {
      rotateWarn = true;
      flags.push({ code: 'rotate', level: 'warn', text: 'Chữ có vẻ đang nằm dọc. Hãy bấm Xoay ⟳ hoặc ⟲ cho thẳng. (Web chỉ đoán được ngang/dọc, không đoán được chữ lộn ngược.)' });
    }
    var level = NS.Quality.level(dpi, qa.sharp);
    return {
      hash: NS.Dup.hashOf(cap), orient: orient.dir,
      size: { w: Math.round(size.w), h: Math.round(size.h) },
      dpi: dpi, sharp: qa.sharp, textBlocks: qa.textBlocks, level: level,
      flags: flags,
      status: page.manual ? 'manual' : ((geo.status === 'review' || rotateWarn) ? 'review' : 'auto'),
      cut: flags.some(function (f) { return f.code === 'cut'; }),
      thumb: makeThumb(cap)
    };
  }

  // ---------- Xử lý 1 hình ----------
  async function processOne(job) {
    var t0 = performance.now();
    var file = job.file;
    var src = await decode(file);
    var an = analysisOf(src);
    var res = NS.Detect.detectPages(an.gray, an.w, an.h);

    var imgRec = { id: State.newImageId(), ordinal: State.newOrdinal(), name: job.name, width: src.width, height: src.height, file: file, bytes: file.size || 0 };
    State.addImage(imgRec);
    cachePut(imgRec.id, src);

    var paperArea = 0;
    res.pages.forEach(function (dp) { var bb = NS.Warp.bounds(dp.quad); paperArea += (bb.x1 - bb.x0) * (bb.y1 - bb.y0); });
    var coverage = paperArea / (an.w * an.h);
    imgRec.type = res.method === 'whole' ? 'unknown' : (res.method === 'camera' ? 'camera' : (coverage >= 0.9 ? 'scan' : 'screen'));

    var list = [];
    for (var i = 0; i < res.pages.length; i++) {
      var dp = res.pages[i];
      var quad = scaleQuad(dp.quad, an.sx, an.sy), refined = null;
      if (dp.method === 'rows') { var rf = NS.Refine.edges(src, quad); quad = rf.quad; refined = rf.delta; }
      var page = {
        id: State.newPageId(), imageId: imgRec.id, index: i + 1, count: res.pages.length,
        quad: quad, autoQuad: NS.Warp.cloneQuad(quad),
        method: dp.method, autoMethod: dp.method,
        methodInfo: { fill: dp.fill, multi: dp.multi }, manual: false,
        rot: 0, selected: true, settings: NS.Ops.newSettings(imgRec.type), settingsManual: false
      };
      var m = measure(page, src);
      for (var k in m) if (Object.prototype.hasOwnProperty.call(m, k)) page[k] = m[k];
      page.autoStatus = page.status; page.autoFlags = page.flags; page.refined = refined;
      var dupe = NS.Dup.findMatch(page, State.pages.concat(list));
      if (dupe) Loader.dupQueue.push({ page: page, old: dupe.old, sim: dupe.sim });
      list.push(page);
    }
    State.addPages(list);

    var ms = Math.round(performance.now() - t0);
    var summary = {
      name: job.name, size: src.width + 'x' + src.height, method: res.method, type: imgRec.type, pages: list.map(function (p) {
        return { n: p.index, refined: p.refined, quad: p.quad.map(function (q) { return [Math.round(q.x), Math.round(q.y)]; }), w: p.size.w, h: p.size.h, dpi: Math.round(p.dpi), sharp: Math.round(p.sharp), level: p.level, status: p.status, flags: p.flags.map(function (f) { return f.code; }) };
      }), ms: ms
    };
    results.push(summary);
    Log.info('Xử lý hình xong', summary);
  }

  function notify(active, name) {
    if (progressCb) { try { progressCb({ done: doneCount, total: totalCount, name: name || '', active: active }); } catch (e) { /* bỏ qua */ } }
  }

  async function runQueue() {
    if (running) return;
    running = true;
    try {
      while (queue.length) {
        var job = queue.shift();
        notify(true, job.name);
        await tick();
        try { await processOne(job); }
        catch (e) {
          Log.error('Không xử lý được hình "' + job.name + '"', (e && e.message) + (e && e.stack ? ' | ' + e.stack : ''));
          failures.push({ name: job.name, message: e && e.message ? e.message : String(e) });
          results.push({ name: job.name, error: String(e && e.message ? e.message : e) });
        }
        doneCount++;
        notify(true, job.name);
        await tick();
      }
    } finally {
      running = false;
      var f = failures.slice(); failures = [];
      notify(false, '');
      doneCount = 0; totalCount = 0;
      if (f.length && Loader.onFailures) Loader.onFailures(f);
      if (Loader.onBatchDone) { try { Loader.onBatchDone(); } catch (e) { Log.error('Lỗi sau khi nạp xong', String(e)); } }
      var w = idleWaiters; idleWaiters = [];
      for (var i = 0; i < w.length; i++) w[i]();
    }
  }

  var IMG_EXT = /\.(jpe?g|png|webp|bmp|gif)$/i;
  function isImageFile(f) { return (f.type && f.type.indexOf('image/') === 0) || IMG_EXT.test(f.name || ''); }

  var Loader = {
    onFailures: null,
    onBatchDone: null,
    dupQueue: [],
    set onProgress(fn) { progressCb = fn; },
    /** files: danh sách File theo đúng thứ tự người dùng đưa vào. Trả về số hình hợp lệ & số hình bị bỏ qua. */
    addFiles: function (files, namer) {
      var ok = 0, skipped = [];
      for (var i = 0; i < files.length; i++) {
        var f = files[i];
        if (!isImageFile(f)) { skipped.push(f.name || '(không tên)'); continue; }
        queue.push({ file: f, name: namer ? namer(f, i) : (f.name || ('Hình ' + (i + 1))) });
        ok++;
      }
      totalCount += ok;
      if (ok) { notify(true, ''); runQueue(); }
      return { added: ok, skipped: skipped };
    },
    whenIdle: function () { return new Promise(function (r) { if (!running && !queue.length) r(); else idleWaiters.push(r); }); },
    getSource: getSource,
    dropImage: dropImage,
    releaseAll: function () { cache.forEach(function (c) { release(c.src); }); cache = []; pinnedId = null; results.length = 0; Loader.dupQueue.length = 0; },
    analysisOf: analysisOf,
    scaleQuad: scaleQuad,
    measure: measure,
    get results() { return results; },
    get isBusy() { return running || queue.length > 0; }
  };
  NS.Loader = Loader;
})();
