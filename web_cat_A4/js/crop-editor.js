/* crop-editor.js - Màn hình chỉnh góc: ảnh gốc + 4 chấm kéo được + kính lúp ở góc đang kéo.
 * Lăn chuột = phóng to/thu nhỏ, kéo nền = dịch hình, bấm đúp = vừa khung. */
(function () {
  var NS = window.CatA4 = window.CatA4 || {};

  function CropEditor(canvas, opts) {
    this.cv = canvas; this.ctx = canvas.getContext('2d');
    this.opts = opts || {};
    this.src = null; this.iw = 0; this.ih = 0;
    this.quads = []; this.activeId = null;
    this.view = { s: 1, ox: 0, oy: 0 }; this.fitted = true;
    this.cssW = 0; this.cssH = 0; this.dpr = 1;
    this.drag = null; this.hover = -1;
    this.HANDLE_HIT = 18;
    var self = this;
    canvas.addEventListener('pointerdown', function (e) { self.onDown(e); });
    canvas.addEventListener('pointermove', function (e) { self.onMove(e); });
    canvas.addEventListener('pointerup', function (e) { self.onUp(e); });
    canvas.addEventListener('pointercancel', function (e) { self.onUp(e); });
    canvas.addEventListener('wheel', function (e) { self.onWheel(e); }, { passive: false });
    canvas.addEventListener('dblclick', function () { self.fit(); self.render(); });
    if (window.ResizeObserver) { new ResizeObserver(function () { self.resize(); }).observe(canvas.parentNode); }
    window.addEventListener('resize', function () { self.resize(); });
    this.resize();
  }
  var P = CropEditor.prototype;

  P.resize = function () {
    var par = this.cv.parentNode, r = par.getBoundingClientRect();
    var w = Math.max(50, Math.floor(r.width)), h = Math.max(50, Math.floor(r.height));
    this.dpr = window.devicePixelRatio || 1;
    this.cssW = w; this.cssH = h;
    this.cv.style.width = w + 'px'; this.cv.style.height = h + 'px';
    this.cv.width = Math.round(w * this.dpr); this.cv.height = Math.round(h * this.dpr);
    if (this.fitted) this.fit();
    this.render();
  };
  P.setImage = function (src, w, h) {
    this.src = src; this.iw = w; this.ih = h; this.fit(); this.render();
  };
  P.clear = function () { this.src = null; this.quads = []; this.activeId = null; this.render(); };
  P.setQuads = function (list, activeId) { this.quads = list; this.activeId = activeId; this.render(); };
  P.setActive = function (id) { this.activeId = id; this.render(); };
  P.updateQuad = function (id, quad) {
    for (var i = 0; i < this.quads.length; i++) if (this.quads[i].id === id) this.quads[i].quad = quad;
    this.render();
  };
  P.fit = function () {
    if (!this.iw) return;
    var s = Math.min(this.cssW / this.iw, this.cssH / this.ih) * 0.97;
    this.view.s = s; this.view.ox = (this.cssW - this.iw * s) / 2; this.view.oy = (this.cssH - this.ih * s) / 2;
    this.fitted = true;
  };
  P.fitScale = function () { return Math.min(this.cssW / this.iw, this.cssH / this.ih) * 0.97; };
  P.toScreen = function (p) { return { x: p.x * this.view.s + this.view.ox, y: p.y * this.view.s + this.view.oy }; };
  P.toImage = function (p) { return { x: (p.x - this.view.ox) / this.view.s, y: (p.y - this.view.oy) / this.view.s }; };
  P.active = function () { for (var i = 0; i < this.quads.length; i++) if (this.quads[i].id === this.activeId) return this.quads[i]; return null; };
  P.evPos = function (e) { var r = this.cv.getBoundingClientRect(); return { x: e.clientX - r.left, y: e.clientY - r.top }; };

  P.hitHandle = function (pos) {
    var a = this.active(); if (!a) return -1;
    var best = -1, bd = this.HANDLE_HIT;
    for (var i = 0; i < 4; i++) {
      var s = this.toScreen(a.quad[i]), d = Math.hypot(s.x - pos.x, s.y - pos.y);
      if (d <= bd) { bd = d; best = i; }
    }
    return best;
  };

  P.onDown = function (e) {
    if (!this.src) return;
    var pos = this.evPos(e);
    var h = this.hitHandle(pos);
    this.cv.setPointerCapture(e.pointerId);
    if (h >= 0) { this.drag = { type: 'corner', idx: h }; this.cv.style.cursor = 'grabbing'; }
    else { this.drag = { type: 'pan', sx: pos.x, sy: pos.y, ox: this.view.ox, oy: this.view.oy }; this.cv.style.cursor = 'move'; }
    this.render();
  };
  P.onMove = function (e) {
    var pos = this.evPos(e);
    if (!this.drag) {
      var h = this.hitHandle(pos);
      if (h !== this.hover) { this.hover = h; this.render(); }
      this.cv.style.cursor = h >= 0 ? 'grab' : 'default';
      return;
    }
    if (this.drag.type === 'corner') {
      var a = this.active(); if (!a) return;
      var ip = this.toImage(pos);
      ip.x = Math.max(0, Math.min(this.iw, ip.x)); ip.y = Math.max(0, Math.min(this.ih, ip.y));
      a.quad[this.drag.idx] = ip;
      this.drag.moved = true;
      this.drag.pos = pos;
      this.render();
      if (this.opts.onDrag) this.opts.onDrag(a.id, a.quad.map(function (p) { return { x: p.x, y: p.y }; }));
    } else {
      this.view.ox = this.drag.ox + (pos.x - this.drag.sx); this.view.oy = this.drag.oy + (pos.y - this.drag.sy);
      this.fitted = false; this.render();
    }
  };
  P.onUp = function (e) {
    if (!this.drag) return;
    var d = this.drag; this.drag = null;
    try { this.cv.releasePointerCapture(e.pointerId); } catch (x) { /* bỏ qua */ }
    this.cv.style.cursor = 'default';
    if (d.type === 'corner' && d.moved) {
      var a = this.active();
      if (a && this.opts.onCommit) this.opts.onCommit(a.id, a.quad.map(function (p) { return { x: p.x, y: p.y }; }));
    }
    this.render();
  };
  P.onWheel = function (e) {
    if (!this.src) return;
    e.preventDefault();
    var pos = this.evPos(e), f = e.deltaY < 0 ? 1.18 : 1 / 1.18;
    var minS = this.fitScale() * 0.5, maxS = 12;
    var ns = Math.max(minS, Math.min(maxS, this.view.s * f));
    var ip = this.toImage(pos);
    this.view.s = ns; this.view.ox = pos.x - ip.x * ns; this.view.oy = pos.y - ip.y * ns;
    this.fitted = false; this.render();
  };
  P.zoomBy = function (f) {
    var c = { x: this.cssW / 2, y: this.cssH / 2 }, ip = this.toImage(c);
    var ns = Math.max(this.fitScale() * 0.5, Math.min(12, this.view.s * f));
    this.view.s = ns; this.view.ox = c.x - ip.x * ns; this.view.oy = c.y - ip.y * ns;
    this.fitted = false; this.render();
  };

  P.render = function () {
    var ctx = this.ctx, dpr = this.dpr, v = this.view;
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.fillStyle = '#dfe4ea'; ctx.fillRect(0, 0, this.cssW, this.cssH);
    if (!this.src) {
      ctx.fillStyle = '#6b7785'; ctx.font = '16px "Segoe UI", Arial, sans-serif'; ctx.textAlign = 'center';
      ctx.fillText('Chưa có hình', this.cssW / 2, this.cssH / 2); return;
    }
    ctx.imageSmoothingEnabled = true; ctx.imageSmoothingQuality = 'high';
    ctx.drawImage(this.src, v.ox, v.oy, this.iw * v.s, this.ih * v.s);

    var a = this.active(), self = this;
    // làm tối phần ngoài trang đang chọn
    if (a) {
      ctx.save();
      ctx.beginPath(); ctx.rect(v.ox, v.oy, this.iw * v.s, this.ih * v.s);
      var s0 = this.toScreen(a.quad[0]); ctx.moveTo(s0.x, s0.y);
      for (var i = 1; i < 4; i++) { var s = this.toScreen(a.quad[i]); ctx.lineTo(s.x, s.y); }
      ctx.closePath();
      ctx.fillStyle = 'rgba(15,23,42,0.38)'; ctx.fill('evenodd');
      ctx.restore();
    }
    // các trang khác của cùng hình (nét đứt)
    for (var q = 0; q < this.quads.length; q++) {
      var it = this.quads[q]; if (a && it === a) continue;
      ctx.save(); ctx.setLineDash([6, 5]); ctx.lineWidth = 2; ctx.strokeStyle = 'rgba(11,107,203,0.9)';
      this.path(it.quad); ctx.stroke(); ctx.restore();
    }
    if (a) {
      ctx.save(); ctx.lineWidth = 2.5; ctx.strokeStyle = '#0b6bcb'; this.path(a.quad); ctx.stroke(); ctx.restore();
      for (var h = 0; h < 4; h++) {
        var sp = this.toScreen(a.quad[h]);
        var big = (this.drag && this.drag.type === 'corner' && this.drag.idx === h) || this.hover === h;
        ctx.beginPath(); ctx.arc(sp.x, sp.y, big ? 11 : 9, 0, Math.PI * 2);
        ctx.fillStyle = big ? '#ffd54a' : '#ffffff'; ctx.fill();
        ctx.lineWidth = 3; ctx.strokeStyle = '#0b6bcb'; ctx.stroke();
      }
      if (this.drag && this.drag.type === 'corner' && this.drag.pos) this.magnifier(a.quad[this.drag.idx], this.drag.pos);
    }
  };
  P.path = function (q) {
    var ctx = this.ctx, s0 = this.toScreen(q[0]);
    ctx.beginPath(); ctx.moveTo(s0.x, s0.y);
    for (var i = 1; i < 4; i++) { var s = this.toScreen(q[i]); ctx.lineTo(s.x, s.y); }
    ctx.closePath();
  };
  // Kính lúp: phóng 4 lần quanh góc đang kéo, đặt lệch ra khỏi ngón/chuột
  P.magnifier = function (corner, pos) {
    var ctx = this.ctx, R = 70, Z = 4;
    var cx = pos.x + 95, cy = pos.y - 95;
    if (cx + R > this.cssW) cx = pos.x - 95;
    if (cy - R < 0) cy = pos.y + 95;
    if (cx - R < 0) cx = R + 4;
    if (cy + R > this.cssH) cy = this.cssH - R - 4;
    var srcR = R / (Z * Math.max(this.view.s, 0.05));
    ctx.save();
    ctx.beginPath(); ctx.arc(cx, cy, R, 0, Math.PI * 2); ctx.closePath(); ctx.clip();
    ctx.fillStyle = '#fff'; ctx.fillRect(cx - R, cy - R, R * 2, R * 2);
    ctx.imageSmoothingEnabled = false;
    ctx.drawImage(this.src, corner.x - srcR, corner.y - srcR, srcR * 2, srcR * 2, cx - R, cy - R, R * 2, R * 2);
    ctx.restore();
    ctx.beginPath(); ctx.arc(cx, cy, R, 0, Math.PI * 2); ctx.lineWidth = 4; ctx.strokeStyle = '#0b6bcb'; ctx.stroke();
    ctx.beginPath(); ctx.moveTo(cx - 12, cy); ctx.lineTo(cx + 12, cy); ctx.moveTo(cx, cy - 12); ctx.lineTo(cx, cy + 12);
    ctx.lineWidth = 1.5; ctx.strokeStyle = '#e11d48'; ctx.stroke();
  };

  NS.CropEditor = CropEditor;
})();
