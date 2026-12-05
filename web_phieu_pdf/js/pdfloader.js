/* ===== Đọc file PDF -> danh sách trang ===== */
var PdfLoader = (function () {

  if (typeof pdfjsLib === 'undefined') {
    Log.error('Không nạp được thư viện lib/pdf.min.js');
  } else {
    pdfjsLib.GlobalWorkerOptions.workerSrc = 'lib/pdf.worker.min.js';
  }

  var seq = 0;

  /* Tên hiển thị: bỏ .pdf, bỏ đuôi _0001 do máy scan thêm, đổi _ thành khoảng trắng */
  function niceName(fileName) {
    var n = fileName.replace(/\.pdf$/i, '');
    n = n.replace(/_\d{4}$/, '');
    n = n.replace(/_+/g, ' ').trim();
    return n || fileName;
  }

  function isPdf(file) {
    return /\.pdf$/i.test(file.name) || file.type === 'application/pdf';
  }

  function readBuffer(file) {
    return new Promise(function (resolve, reject) {
      var fr = new FileReader();
      fr.onload = function () { resolve(fr.result); };
      fr.onerror = function () { reject(fr.error || new Error('Không đọc được file')); };
      fr.readAsArrayBuffer(file);
    });
  }

  /*
   * Nạp 1 file. Trả về { pages: [...], error: null } hoặc { pages: [], error: 'lý do' }
   * Mỗi trang: { id, fileKey, fileName, title, pageNo, pageCount, pdf }
   */
  function loadFile(file, existingKeys, room) {
    var fileKey = file.name + '|' + file.size + '|' + file.lastModified;

    if (!isPdf(file)) return Promise.resolve({ pages: [], error: 'Không phải file PDF: ' + file.name });
    if (file.size > CONFIG.maxFileMB * 1024 * 1024) {
      return Promise.resolve({ pages: [], error: 'File quá lớn (hơn ' + CONFIG.maxFileMB + ' MB): ' + file.name });
    }
    if (existingKeys.indexOf(fileKey) !== -1) {
      return Promise.resolve({ pages: [], error: 'File đã có trong danh sách (bỏ qua): ' + file.name, duplicate: true });
    }

    return readBuffer(file).then(function (buf) {
      return pdfjsLib.getDocument({ data: new Uint8Array(buf) }).promise;
    }).then(function (pdf) {
      var count = pdf.numPages;
      if (count > room) {
        return { pages: [], error: 'Quá nhiều trang (tối đa ' + CONFIG.maxPages + '): ' + file.name };
      }
      var pages = [];
      for (var i = 1; i <= count; i++) {
        pages.push({
          id: ++seq,
          fileKey: fileKey,
          fileName: file.name,
          title: niceName(file.name),
          pageNo: i,
          pageCount: count,
          rot: 0,
          sel: true,
          copies: 1,
          pdf: pdf
        });
      }
      Log.info('Nạp ' + file.name + ' (' + count + ' trang, ' + Math.round(file.size / 1024) + ' KB)');
      return { pages: pages, error: null };
    }).catch(function (err) {
      var msg = err && err.message ? err.message : String(err);
      Log.error('Lỗi đọc ' + file.name + ': ' + msg);
      if (err && err.name === 'PasswordException') {
        return { pages: [], error: 'File có mật khẩu, không mở được: ' + file.name };
      }
      return { pages: [], error: 'File PDF hỏng hoặc không đọc được: ' + file.name };
    });
  }

  return { loadFile: loadFile };
})();
