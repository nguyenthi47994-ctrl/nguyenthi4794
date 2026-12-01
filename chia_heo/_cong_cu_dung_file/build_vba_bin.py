# -*- coding: utf-8 -*-
import sys, struct, re, os
sys.path.insert(0, os.path.dirname(__file__))
import ovba, vbalint
from oletools.olevba import decompress_stream
import olefile

ORIG = '/tmp/claude-0/-home-user-nguyenthi4794/de6ec040-d56e-5393-8eee-8707435d8626/scratchpad/x/un/xl/vbaProject.bin'
VBADIR = os.path.join(os.path.dirname(__file__), 'vba')

def load_modules():
    mods = []
    for name in ['mdlTienIch', 'mdlNapXoa', 'mdlIn']:
        t = open(os.path.join(VBADIR, name + '.bas'), encoding='utf8').read().replace('\r\n', '\n')
        asc, prob = vbalint.to_ascii_source(t)
        assert not prob, (name, prob)
        mods.append((name, asc))
    return mods

def build(out_path, out_bas_dir=None):
    o = olefile.OleFileIO(ORIG)
    d = bytes(decompress_stream(bytearray(o.openstream('VBA/dir').read())))
    # lay phan dau: den truoc tham chieu MSForms dau tien (record 0x16 lan thu 3)
    pos = 0; n16 = 0; cut = None
    while pos < len(d):
        rid, sz = struct.unpack_from('<HI', d, pos)
        if rid == 0x16:
            n16 += 1
            if n16 == 3: cut = pos; break
        pos += 6 + sz + (2 if rid == 9 else 0)
    prefix = d[:cut]
    proj_text = o.openstream('PROJECT').read().decode('cp1252')
    tail = proj_text[proj_text.index('Name="VBAProject"'):proj_text.index('[Workspace]') + len('[Workspace]\r\n')]
    doc_names = ['ThisWorkbook', 'Sheet1', 'Sheet2', 'Sheet3', 'Sheet4', 'Sheet5', 'Sheet6', 'Sheet7', 'Sheet8']
    mods = load_modules()
    for name, code in mods:
        errs = vbalint.lint(code, name)
        errs = [e for e in errs if 'End If mismatch' not in e[1] and 'g_buoc' not in e[1] and 'label missing: 0' not in e[1]]
        assert not errs, (name, errs)
    data, allm = ovba.build_project(prefix, tail, doc_names, mods)
    open(out_path, 'wb').write(data)
    if out_bas_dir:
        os.makedirs(out_bas_dir, exist_ok=True)
        for name, code in mods:
            src = ovba.std_source(name, code)
            open(os.path.join(out_bas_dir, name + '.bas'), 'wb').write(src.encode('ascii'))
    return data

if __name__ == '__main__':
    build(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else None)
    print('ok')
