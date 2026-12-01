# -*- coding: utf-8 -*-
"""Dựng bản cuối: build vba bin -> build xlsm -> vá chữ nút bấm -> ghi ra thư mục đích."""
import sys, os, zipfile, shutil, subprocess
here = os.path.dirname(os.path.abspath(__file__))
out_xlsm = sys.argv[1]
tmp = os.path.join(here, '_tmp_build.xlsm')
binp = os.path.join(here, 'vbaProject.bin')
subprocess.check_call([sys.executable, '-I', os.path.join(here, 'build_vba_bin.py'), binp, os.path.join(here, 'out_bas')])
subprocess.check_call([sys.executable, '-I', os.path.join(here, 'build_xlsm.py'), tmp, binp])
zin = zipfile.ZipFile(tmp)
zout = zipfile.ZipFile(out_xlsm, 'w', zipfile.ZIP_DEFLATED)
n = 0
for item in zin.infolist():
    data = zin.read(item.filename)
    if item.filename.endswith('.vml'):
        t = data.decode('utf-8')
        n += t.count('size="220" color="#000000"')
        t = t.replace('size="220" color="#000000"', 'size="230" color="#1F3864"')
        data = t.encode('utf-8')
    zout.writestr(item, data)
zout.close(); zin.close()
os.remove(tmp)
print('patched button fonts:', n)
