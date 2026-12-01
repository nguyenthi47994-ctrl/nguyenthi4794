# -*- coding: utf-8 -*-
"""Dựng bản cuối: build vba bin -> build xlsm -> gán macro cho nút (khối màu) -> ghi ra thư mục đích."""
import sys, os, zipfile, re, json, subprocess
here = os.path.dirname(os.path.abspath(__file__))
out_xlsm = sys.argv[1]
tmp = os.path.join(here, '_tmp_build.xlsm')
binp = os.path.join(here, 'vbaProject.bin')
subprocess.check_call([sys.executable, '-I', os.path.join(here, 'build_vba_bin.py'), binp, os.path.join(here, 'out_bas')])
subprocess.check_call([sys.executable, '-I', os.path.join(here, 'build_xlsm.py'), tmp, binp])
btn = json.load(open(os.path.join(here, 'buttons.json'), encoding='utf8'))
zin = zipfile.ZipFile(tmp)
zout = zipfile.ZipFile(out_xlsm, 'w', zipfile.ZIP_DEFLATED)
n = 0
def patch_sp(m):
    global n
    block = m.group(0)
    t = re.search(r'<a:t>(.*?)</a:t>', block)
    text = t.group(1) if t else ''
    macro = btn.get(text)
    assert macro, ('khong tim thay macro cho nut', text)
    n += 1
    block = block.replace('<xdr:sp macro="" textlink="">', '<xdr:sp macro="[0]!%s" textlink="">' % macro, 1)
    block = block.replace('prst="rect"', 'prst="roundRect"', 1)
    block = block.replace('<a:p><a:r>', '<a:p><a:pPr algn="ctr"/><a:r>', 1)
    return block
for item in zin.infolist():
    data = zin.read(item.filename)
    if re.match(r'xl/drawings/drawing\d+\.xml$', item.filename):
        t = data.decode('utf-8')
        t = re.sub(r'<xdr:sp macro="" textlink="">.*?</xdr:sp>', patch_sp, t, flags=re.S)
        t = t.replace('<xdr:clientData/>', '<xdr:clientData fPrintsWithSheet="0"/>')
        data = t.encode('utf-8')
    zout.writestr(item, data)
zout.close(); zin.close()
os.remove(tmp)
print('buttons patched:', n)
