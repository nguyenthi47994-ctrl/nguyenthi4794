/* ===== Vẽ trang lên màn hình: hình nhỏ + khung xem chính ===== */
var Viewer = (function () {

  var pageCache = {};          // id -> Promise<page>
  var mainTask = null;         // lệnh vẽ đang chạy của khung chính
  var mainToken = 0;           // chống vẽ chồng khi bấm nhanh

  function getPage(item) {
    if (!pageCache[item.id]) pageCache[item.id] = item.pdf.getPage(item.pageNo);
    return pageCache[item.id];
  }

  function forget(item) { delete pageCache[item.id]; }

  /* Kích thước gốc của trang (đơn vị pdf, scale = 1) */
  function baseSize(item) {
    return getPage(item).then(function (page) {
      var vp = page.getViewport({ scale: 1 });
      return { w: vp.width, h: vp.height };
    });
  }

  /* Vẽ hình nhỏ: canvas rộng CONFIG.thumbWidth */
  function drawThumb(item, canvas) {
    return getPage(item).then(function (page) {
      var base = page.getViewport({ scale: 1 });
      var dpr = Math.min(window.devicePixelRatio || 1, 2);
      var scale = (CONFIG.thumbWidth * dpr) / base.width;
      var vp = page.getViewport({ scale: scale });
      canvas.width = Math.round(vp.width);
      canvas.height = Math.round(vp.height);
      canvas.style.width = CONFIG.thumbWidth + 'px';
      canvas.style.height = Math.round(vp.height / dpr) + 'px';
      var ctx = canvas.getContext('2d');
      ctx.fillStyle = '#fff';
      ctx.fillRect(0, 0, canvas.width, canvas.height);
      return page.render({ canvasContext: ctx, viewport: vp }).promise;
    });
  }

  /*
   * Vẽ khung chính. cssWidth = bề rộng hiển thị mong muốn (px màn hình).
   * Trả về Promise; nếu bị vẽ đè bởi lần mới hơn thì trả về { skipped: true }.
   */
  function drawMain(item, canvas, cssWidth) {
    var token = ++mainToken;
    if (mainTask) { try { mainTask.cancel(); } catch (e) {} mainTask = null; }

    return getPage(item).then(function (page) {
      if (token !== mainToken) return { skipped: true };
      var base = page.getViewport({ scale: 1 });
      var dpr = window.devicePixelRatio || 1;
      var scale = (cssWidth * dpr) / base.width;
      // giới hạn độ lớn canvas để không tràn bộ nhớ
      var maxSide = 7000;
      var vp = page.getViewport({ scale: scale });
      if (vp.width > maxSide || vp.height > maxSide) {
        scale = scale * Math.min(maxSide / vp.width, maxSide / vp.height);
        vp = page.getViewport({ scale: scale });
      }
      // vẽ vào canvas tạm rồi chép sang, để màn hình không bị nháy trắng
      var tmp = document.createElement('canvas');
      tmp.width = Math.round(vp.width);
      tmp.height = Math.round(vp.height);
      var ctx = tmp.getContext('2d');
      ctx.fillStyle = '#fff';
      ctx.fillRect(0, 0, tmp.width, tmp.height);
      mainTask = page.render({ canvasContext: ctx, viewport: vp });
      return mainTask.promise.then(function () {
        if (token !== mainToken) return { skipped: true };
        canvas.width = tmp.width;
        canvas.height = tmp.height;
        canvas.getContext('2d').drawImage(tmp, 0, 0);
        canvas.style.width = Math.round(cssWidth) + 'px';
        canvas.style.height = Math.round(cssWidth * base.height / base.width) + 'px';
        mainTask = null;
        return { skipped: false };
      });
    }).catch(function (err) {
      if (err && err.name === 'RenderingCancelledException') return { skipped: true };
      throw err;
    });
  }

  function cancelMain() {
    mainToken++;
    if (mainTask) { try { mainTask.cancel(); } catch (e) {} mainTask = null; }
  }

  return { getPage: getPage, baseSize: baseSize, drawThumb: drawThumb, drawMain: drawMain, cancelMain: cancelMain, forget: forget };
})();
