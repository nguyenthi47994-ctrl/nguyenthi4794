/* orient.js - Đoán chữ đang nằm ngang hay nằm dọc (KHÔNG đọc chữ, chỉ nhìn dải mực theo dòng/cột).
 * Chỉ phân biệt được ngang/dọc. Không đoán được chữ lộn ngược (0 độ hay 180 độ): việc đó để Thi bấm xoay tay. */
(function () {
  var NS = window.CatA4 = window.CatA4 || {};
  function analyze(cv) {
    var W = Math.min(500, cv.width), H = Math.max(10, Math.round(cv.height * W / cv.width));
    var c = NS.Warp.newCanvas(W, H), ctx = c.getContext('2d', { willReadFrequently: true });
    ctx.imageSmoothingEnabled = true; ctx.imageSmoothingQuality = 'high';
    ctx.drawImage(cv, 0, 0, W, H);
    var d = ctx.getImageData(0, 0, W, H).data, g = new Uint8Array(W * H), sum = 0, i, j;
    for (i = 0, j = 0; i < g.length; i++, j += 4) { g[i] = (d[j] * 77 + d[j + 1] * 150 + d[j + 2] * 29) >> 8; sum += g[i]; }
    var T = (sum / g.length) * 0.78, R = new Float32Array(H), C = new Float32Array(W);
    for (var y = 0; y < H; y++) for (var x = 0; x < W; x++) if (g[y * W + x] < T) { R[y]++; C[x]++; }
    function tv(a) { var s = 0, t = 0; for (var k = 0; k < a.length; k++) { t += a[k]; if (k) s += Math.abs(a[k] - a[k - 1]); } return t > 0 ? s / t : 0; }
    var tr = tv(R), tc = tv(C), ratio = tc > 0 ? tr / tc : 1;
    return { dir: ratio >= 1.0 ? 'horizontal' : (ratio <= 0.7 ? 'vertical' : 'unsure'), ratio: ratio };
  }
  NS.Orient = { analyze: analyze };
})();
