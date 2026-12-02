/* history.js - Hoàn tác / làm lại (Ctrl+Z / Ctrl+Y). Giữ tối đa 100 bước gần nhất (>= 30 bước mỗi trang). */
(function () {
  var NS = window.CatA4 = window.CatA4 || {};
  var stack = [], idx = 0, MAX = 100, busy = Promise.resolve(), listeners = [];
  function emit() { listeners.forEach(function (f) { try { f(); } catch (e) { NS.Logger.error('Lỗi hoàn tác', String(e)); } }); }
  var H = {
    onChange: function (f) { listeners.push(f); },
    get canUndo() { return idx > 0; },
    get canRedo() { return idx < stack.length; },
    /** op = {label, undo(), redo(), key?}. Nếu cùng key và cách nhau < 800ms thì gộp (kéo thanh trượt liên tục = 1 bước). */
    push: function (op) {
      var last = stack[idx - 1];
      if (op.key && last && last.key === op.key && idx === stack.length && Date.now() - last.t < 800 && last.merge) { last.merge(op); last.t = Date.now(); emit(); return; }
      stack.length = idx; op.t = Date.now(); stack.push(op); idx = stack.length;
      if (stack.length > MAX) { stack.shift(); idx = stack.length; }
      emit();
    },
    undo: function () { return busy = busy.then(async function () { if (idx <= 0) return null; var op = stack[--idx]; try { await op.undo(); } catch (e) { NS.Logger.error('Hoàn tác lỗi', String(e && e.stack || e)); } emit(); return op.label; }); },
    redo: function () { return busy = busy.then(async function () { if (idx >= stack.length) return null; var op = stack[idx++]; try { await op.redo(); } catch (e) { NS.Logger.error('Làm lại lỗi', String(e && e.stack || e)); } emit(); return op.label; }); },
    clear: function () { stack = []; idx = 0; emit(); }
  };
  NS.History = H;
})();
