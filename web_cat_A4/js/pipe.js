/* pipe.js - Cắt trang + xoay theo cài đặt của trang. Mọi nơi cần "hình trang đã cắt" đều gọi hàm này. */
(function () {
  var NS = window.CatA4 = window.CatA4 || {};
  var Pipe = {
    /** Cỡ trang sau khi xoay (điểm ảnh ở ảnh gốc). */
    outSize: function (page) {
      var s = NS.Warp.quadSize(page.quad), r = (page.rot || 0) % 180;
      if (NS.Warp.isAxisAligned(page.quad)) { var b = NS.Warp.bounds(page.quad); s = { w: Math.max(1, Math.round(b.x1) - Math.round(b.x0)), h: Math.max(1, Math.round(b.y1) - Math.round(b.y0)) }; }
      return r ? { w: s.h, h: s.w } : { w: s.w, h: s.h };
    },
    /** opts.maxW / opts.maxLong giới hạn cỡ SAU khi xoay. Không bao giờ phóng to. */
    crop: function (src, page, opts) {
      opts = opts || {};
      var size = Pipe.outSize(page), scale = 1;
      if (opts.maxW && size.w > opts.maxW) scale = Math.min(scale, opts.maxW / size.w);
      if (opts.maxLong && Math.max(size.w, size.h) > opts.maxLong) scale = Math.min(scale, opts.maxLong / Math.max(size.w, size.h));
      var c = NS.Warp.render(src, page.quad, { scale: scale });
      return page.rot ? NS.Warp.rotate(c, page.rot) : c;
    }
  };
  NS.Pipe = Pipe;
})();
