/* soi.js - SOI KỸ: ảnh gốc và ảnh sau xử lý đặt cạnh nhau, cùng 1 vị trí, phóng to để Thi tự so từng số. */
(function () {
  var NS = window.CatA4 = window.CatA4 || {};
  var S = { isOpen: false };
  var A, B, O, root, data = null, cx = 0, cy = 0, z = 4, drag = null, hoverPos = null, marks = true;
  var el = {};

  function $(id) { return document.getElementById(id); }
  function sizeCanvas(cv) {
    var par = cv.parentNode, r = par.getBoundingClientRect(), dpr = window.devicePixelRatio || 1;
    var w = Math.max(50, Math.floor(r.width)), h = Math.max(50, Math.floor(r.height));
    cv.style.width = w + 'px'; cv.style.height = h + 'px';
    if (cv.width !== Math.round(w * dpr) || cv.height !== Math.round(h * dpr)) { cv.width = Math.round(w * dpr); cv.height = Math.round(h * dpr); }
    return { w: w, h: h, dpr: dpr };
  }
  function clampCenter() {
    var bw = data.before.width, bh = data.before.height;
    cx = Math.max(0, Math.min(bw, cx)); cy = Math.max(0, Math.min(bh, cy));
  }

  // vẽ 1 khung: img = canvas nguồn, k = số điểm ảnh của img trên 1 điểm ảnh của "ảnh gốc đã cắt"
  function drawPane(cv, img, k) {
    var s = sizeCanvas(cv), ctx = cv.getContext('2d');
    ctx.setTransform(s.dpr, 0, 0, s.dpr, 0, 0);
    ctx.fillStyle = '#fff'; ctx.fillRect(0, 0, s.w, s.h);
    ctx.imageSmoothingEnabled = z < 3; ctx.imageSmoothingQuality = 'high';
    var zz = z / k;                                  // điểm màn hình trên 1 điểm ảnh của img
    var sx = cx * k - s.w / (2 * zz), sy = cy * k - s.h / (2 * zz);
    var sw = s.w / zz, sh = s.h / zz;
    // phần nằm trong ảnh
    var ix0 = Math.max(0, sx), iy0 = Math.max(0, sy), ix1 = Math.min(img.width, sx + sw), iy1 = Math.min(img.height, sy + sh);
    if (ix1 > ix0 && iy1 > iy0) ctx.drawImage(img, ix0, iy0, ix1 - ix0, iy1 - iy0, (ix0 - sx) * zz, (iy0 - sy) * zz, (ix1 - ix0) * zz, (iy1 - iy0) * zz);
    // đánh dấu chỗ có thể mất nét (vòng đỏ)
    if (marks && data.boxes) {
      ctx.lineWidth = 2; ctx.strokeStyle = '#e11d48';
      for (var i = 0; i < data.boxes.length; i++) {
        var b = data.boxes[i], bx = (b.x * k - sx) * zz, by = (b.y * k - sy) * zz, bw = b.w * k * zz, bh = b.h * k * zz;
        if (bx + bw < -20 || by + bh < -20 || bx > s.w + 20 || by > s.h + 20) continue;
        ctx.beginPath(); ctx.arc(bx + bw / 2, by + bh / 2, Math.max(9, Math.max(bw, bh) / 2 + 6), 0, Math.PI * 2); ctx.stroke();
      }
    }
    // tâm + vị trí chuột (cùng vị trí ở cả 2 khung)
    if (hoverPos) {
      ctx.strokeStyle = 'rgba(11,107,203,0.85)'; ctx.lineWidth = 1;
      var hx = (hoverPos.x * k - sx) * zz, hy = (hoverPos.y * k - sy) * zz;
      ctx.beginPath(); ctx.moveTo(hx - 14, hy); ctx.lineTo(hx + 14, hy); ctx.moveTo(hx, hy - 14); ctx.lineTo(hx, hy + 14); ctx.stroke();
    }
    return { zz: zz, sx: sx, sy: sy, k: k, w: s.w, h: s.h };
  }
  function drawOver() {
    var bw = data.before.width, bh = data.before.height;
    var par = O.parentNode, maxW = 150, maxH = Math.max(120, par.getBoundingClientRect().height - 40);
    var sc = Math.min(maxW / bw, maxH / bh), dpr = window.devicePixelRatio || 1;
    var w = Math.max(10, Math.round(bw * sc)), h = Math.max(10, Math.round(bh * sc));
    O.style.width = w + 'px'; O.style.height = h + 'px'; O.width = Math.round(w * dpr); O.height = Math.round(h * dpr);
    var ctx = O.getContext('2d'); ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.imageSmoothingQuality = 'high'; ctx.drawImage(data.before, 0, 0, w, h);
    if (marks && data.boxes) { ctx.fillStyle = '#e11d48'; data.boxes.forEach(function (b) { ctx.fillRect(b.x * sc - 1, b.y * sc - 1, Math.max(3, b.w * sc + 2), Math.max(3, b.h * sc + 2)); }); }
    var vw = (A.width / (window.devicePixelRatio || 1)) / z * sc, vh = (A.height / (window.devicePixelRatio || 1)) / z * sc;
    ctx.strokeStyle = '#0b6bcb'; ctx.lineWidth = 2; ctx.strokeRect(cx * sc - vw / 2, cy * sc - vh / 2, vw, vh);
    O._sc = sc;
  }
  function render() {
    if (!S.isOpen || !data) return;
    clampCenter();
    drawPane(A, data.before, 1);
    drawPane(B, data.after, data.scale);
    drawOver();
  }
  function paneToPage(cv, e) {
    var r = cv.getBoundingClientRect(), x = e.clientX - r.left, y = e.clientY - r.top;
    return { x: cx + (x - r.width / 2) / z, y: cy + (y - r.height / 2) / z };
  }
  function bindPane(cv) {
    cv.addEventListener('pointerdown', function (e) { cv.setPointerCapture(e.pointerId); drag = { x: e.clientX, y: e.clientY, cx: cx, cy: cy }; cv.style.cursor = 'grabbing'; });
    cv.addEventListener('pointermove', function (e) {
      if (drag) { cx = drag.cx - (e.clientX - drag.x) / z; cy = drag.cy - (e.clientY - drag.y) / z; }
      hoverPos = paneToPage(cv, e); render();
    });
    function up(e) { if (drag) { drag = null; cv.style.cursor = 'grab'; try { cv.releasePointerCapture(e.pointerId); } catch (x) { /* bỏ qua */ } } }
    cv.addEventListener('pointerup', up); cv.addEventListener('pointercancel', up);
    cv.addEventListener('pointerleave', function () { hoverPos = null; render(); });
    cv.addEventListener('wheel', function (e) { e.preventDefault(); setZoom(e.deltaY < 0 ? z * 1.25 : z / 1.25); }, { passive: false });
  }
  function setZoom(v) {
    z = Math.max(1, Math.min(16, v));
    var btns = el.zoom.querySelectorAll('button');
    for (var i = 0; i < btns.length; i++) btns[i].classList.toggle('on', parseFloat(btns[i].getAttribute('data-z')) === z);
    render();
  }

  S.init = function () {
    root = $('soi'); A = $('soiA'); B = $('soiB'); O = $('soiOver'); el.zoom = $('soiZoom');
    bindPane(A); bindPane(B);
    $('soiClose').onclick = S.close;
    $('soiMarks').onchange = function () { marks = this.checked; render(); };
    el.zoom.addEventListener('click', function (e) { var b = e.target.closest ? e.target.closest('button') : null; if (b) setZoom(parseFloat(b.getAttribute('data-z'))); });
    function jump(e) { var r = O.getBoundingClientRect(); cx = (e.clientX - r.left) / O._sc; cy = (e.clientY - r.top) / O._sc; render(); }
    var odrag = false;
    O.addEventListener('pointerdown', function (e) { odrag = true; O.setPointerCapture(e.pointerId); jump(e); });
    O.addEventListener('pointermove', function (e) { if (odrag) jump(e); });
    O.addEventListener('pointerup', function () { odrag = false; });
    window.addEventListener('resize', render);
    document.addEventListener('keydown', function (e) {
      if (!S.isOpen) return;
      var step = 120 / z;
      if (e.key === 'Escape') { S.close(); e.stopPropagation(); }
      else if (e.key === 'ArrowLeft') { cx -= step; render(); e.preventDefault(); e.stopPropagation(); }
      else if (e.key === 'ArrowRight') { cx += step; render(); e.preventDefault(); e.stopPropagation(); }
      else if (e.key === 'ArrowUp') { cy -= step; render(); e.preventDefault(); e.stopPropagation(); }
      else if (e.key === 'ArrowDown') { cy += step; render(); e.preventDefault(); e.stopPropagation(); }
      else if (e.key === '+' || e.key === '=') { setZoom(z * 1.25); }
      else if (e.key === '-') { setZoom(z / 1.25); }
    }, true);
  };
  /** d = {before, after, scale, boxes}. Mở ở chỗ có "mất nét" đầu tiên (nếu có), không thì giữa trang. */
  S.open = function (d, startAt) {
    data = d;
    if (startAt) { cx = startAt.x; cy = startAt.y; }
    else if (d.boxes && d.boxes.length) { cx = d.boxes[0].x + d.boxes[0].w / 2; cy = d.boxes[0].y + d.boxes[0].h / 2; }
    else { cx = d.before.width / 2; cy = d.before.height / 3; }
    root.hidden = false; S.isOpen = true;
    requestAnimationFrame(render);
  };
  S.close = function () { root.hidden = true; S.isOpen = false; };
  NS.Soi = S;
})();
