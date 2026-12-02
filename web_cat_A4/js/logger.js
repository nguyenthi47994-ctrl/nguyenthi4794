/* logger.js - Ghi lỗi và thông tin ra log.txt (nút tải log trên màn hình). */
(function () {
  var NS = window.CatA4 = window.CatA4 || {};
  var lines = [];
  var listeners = [];
  var MAX_LINES = 3000;

  function pad(n) { return n < 10 ? '0' + n : '' + n; }
  function stamp() {
    var d = new Date();
    return d.getFullYear() + '-' + pad(d.getMonth() + 1) + '-' + pad(d.getDate()) + ' ' +
      pad(d.getHours()) + ':' + pad(d.getMinutes()) + ':' + pad(d.getSeconds());
  }
  function fmt(data) {
    if (data === undefined) return '';
    try { return ' ' + (typeof data === 'string' ? data : JSON.stringify(data)); } catch (e) { return ' ' + String(data); }
  }
  function add(level, msg, data) {
    var line = stamp() + ' [' + level + '] ' + msg + fmt(data);
    lines.push(line);
    if (lines.length > MAX_LINES) lines.splice(0, lines.length - MAX_LINES);
    if (window.console) { (level === 'LOI' ? console.error : console.log)(line); }
    for (var i = 0; i < listeners.length; i++) { try { listeners[i](level, msg, data); } catch (e) {} }
  }

  var Logger = {
    info: function (m, d) { add('INFO', m, d); },
    warn: function (m, d) { add('CANH BAO', m, d); },
    error: function (m, d) { add('LOI', m, d); },
    onEvent: function (fn) { listeners.push(fn); },
    getText: function () {
      var head = 'LOG - ' + NS.CONFIG.APP_NAME + ' ' + NS.CONFIG.VERSION + '\r\n' +
        'Trình duyệt: ' + navigator.userAgent + '\r\n' +
        'Màn hình: ' + window.innerWidth + 'x' + window.innerHeight + '\r\n' +
        '----------------------------------------\r\n';
      return head + lines.join('\r\n') + '\r\n';
    },
    download: function () {
      try {
        var blob = new Blob([Logger.getText()], { type: 'text/plain;charset=utf-8' });
        var a = document.createElement('a');
        a.href = URL.createObjectURL(blob);
        a.download = 'log.txt';
        document.body.appendChild(a);
        a.click();
        setTimeout(function () { URL.revokeObjectURL(a.href); a.remove(); }, 500);
      } catch (e) { alert('Không tải được log.txt: ' + e); }
    }
  };
  NS.Logger = Logger;

  window.addEventListener('error', function (ev) {
    add('LOI', 'Lỗi chương trình: ' + ev.message, (ev.filename || '') + ':' + (ev.lineno || '') + ':' + (ev.colno || ''));
  });
  window.addEventListener('unhandledrejection', function (ev) {
    var r = ev.reason;
    add('LOI', 'Lỗi chưa xử lý: ' + (r && r.message ? r.message : String(r)), r && r.stack ? r.stack : undefined);
  });
  add('INFO', 'Mở web ' + NS.CONFIG.APP_NAME + ' ' + NS.CONFIG.VERSION);
})();
