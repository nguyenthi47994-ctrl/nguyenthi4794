/* ===== Ghi lỗi: giữ trong bộ nhớ, bấm "Tải log.txt" để lưu ra file ===== */
var Log = (function () {
  var lines = [];

  function stamp() {
    var d = new Date();
    function p(n) { return (n < 10 ? '0' : '') + n; }
    return d.getFullYear() + '-' + p(d.getMonth() + 1) + '-' + p(d.getDate()) + ' ' +
           p(d.getHours()) + ':' + p(d.getMinutes()) + ':' + p(d.getSeconds());
  }

  function add(level, msg) {
    lines.push('[' + stamp() + '] [' + level + '] ' + msg);
    if (lines.length > 2000) lines.shift();
  }

  function download() {
    var head = 'Phiếu PDF ' + CONFIG.version + '\r\n' + navigator.userAgent + '\r\n\r\n';
    var text = head + (lines.length ? lines.join('\r\n') : '(chưa có lỗi nào)');
    var blob = new Blob(['﻿' + text], { type: 'text/plain;charset=utf-8' });
    var a = document.createElement('a');
    a.href = URL.createObjectURL(blob);
    a.download = 'log.txt';
    document.body.appendChild(a);
    a.click();
    setTimeout(function () { URL.revokeObjectURL(a.href); a.remove(); }, 500);
  }

  window.addEventListener('error', function (e) {
    add('LOI', (e.message || 'lỗi') + ' @ ' + (e.filename || '') + ':' + (e.lineno || ''));
  });
  window.addEventListener('unhandledrejection', function (e) {
    var r = e.reason;
    add('LOI', 'Promise: ' + (r && r.message ? r.message : String(r)));
  });

  return { info: function (m) { add('INFO', m); }, error: function (m) { add('LOI', m); }, download: download };
})();
