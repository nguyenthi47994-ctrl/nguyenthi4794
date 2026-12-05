/* ===== Kính lúp: rê chuột lên tờ in để soi chi tiết (xem số lượng, mã) ===== */
var Lens = (function () {
  'use strict';

  var W = 280, H = 210;     // cỡ kính (px màn hình)
  var Z = 0.9;              // 1 điểm ảnh tờ in = 0,9 điểm trên kính (khoảng 30 mm bề ngang)
  var box = null, target = null, lens = null, lc = null, src = null, on = false;

  function init(boxEl, canvasEl) {
    box = boxEl; target = canvasEl;
    lens = document.createElement('div');
    lens.className = 'lens';
    lens.hidden = true;
    lc = document.createElement('canvas');
    lens.appendChild(lc);
    document.body.appendChild(lens);
    box.addEventListener('mousemove', move);
    box.addEventListener('mouseleave', hide);
  }

  function hide() { if (lens) lens.hidden = true; }

  function move(e) {
    if (!on || !src) { hide(); return; }
    var r = target.getBoundingClientRect();
    var x = e.clientX - r.left, y = e.clientY - r.top;
    if (x < 0 || y < 0 || x > r.width || y > r.height) { hide(); return; }

    var dpr = window.devicePixelRatio || 1;
    var cw = Math.round(W * dpr), ch = Math.round(H * dpr);
    if (lc.width !== cw || lc.height !== ch) {
      lc.width = cw; lc.height = ch;
      lc.style.width = W + 'px'; lc.style.height = H + 'px';
    }
    var ox = x / r.width * src.width, oy = y / r.height * src.height;
    var sw = W / Z, sh = H / Z;
    var ctx = lc.getContext('2d');
    ctx.fillStyle = '#fff';
    ctx.fillRect(0, 0, cw, ch);
    ctx.imageSmoothingEnabled = true;
    ctx.imageSmoothingQuality = 'high';
    var sx = ox - sw / 2, sy = oy - sh / 2;
    // chỉ vẽ phần nằm trong ảnh, giữ đúng tỉ lệ
    var cx0 = Math.max(0, sx), cy0 = Math.max(0, sy);
    var cx1 = Math.min(src.width, sx + sw), cy1 = Math.min(src.height, sy + sh);
    if (cx1 > cx0 && cy1 > cy0) {
      ctx.drawImage(src, cx0, cy0, cx1 - cx0, cy1 - cy0,
        (cx0 - sx) / sw * cw, (cy0 - sy) / sh * ch, (cx1 - cx0) / sw * cw, (cy1 - cy0) / sh * ch);
    }

    var lx = e.clientX + 26, ly = e.clientY + 26;
    if (lx + W + 10 > window.innerWidth) lx = e.clientX - W - 26;
    if (ly + H + 10 > window.innerHeight) ly = e.clientY - H - 26;
    lens.style.left = Math.max(4, lx) + 'px';
    lens.style.top = Math.max(4, ly) + 'px';
    lens.hidden = false;
  }

  function setSource(c) { src = c; if (!c) hide(); }
  function setEnabled(v) {
    on = !!v;
    if (box) box.classList.toggle('lens-on', on);
    if (!on) hide();
  }

  return { init: init, setSource: setSource, setEnabled: setEnabled };
})();
