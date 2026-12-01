# -*- coding: utf-8 -*-
"""Ghi file vbaProject.bin (chuan MS-OVBA / MS-CFB) tu ma nguon VBA. Khong co p-code => Excel tu bien dich lai."""
import struct, math

# ---------------- Nen / giai nen MS-OVBA ----------------
def decompress(buf):
    buf = bytes(buf)
    assert buf[0] == 1
    pos = 1; out = bytearray()
    while pos < len(buf):
        hdr = struct.unpack_from('<H', buf, pos)[0]
        size = (hdr & 0x0FFF) + 3
        flag = (hdr >> 15) & 1
        end = min(pos + size, len(buf))
        pos += 2
        if not flag:
            out += buf[pos:pos + 4096]; pos = end; continue
        cstart = len(out)
        while pos < end:
            fb = buf[pos]; pos += 1
            for bit in range(8):
                if pos >= end: break
                if not (fb >> bit) & 1:
                    out.append(buf[pos]); pos += 1
                else:
                    tok = struct.unpack_from('<H', buf, pos)[0]; pos += 2
                    diff = len(out) - cstart
                    bc = max(math.ceil(math.log2(diff)) if diff > 1 else 0, 4)
                    lmask = 0xFFFF >> bc
                    length = (tok & lmask) + 3
                    off = (tok >> (16 - bc)) + 1
                    for _ in range(length): out.append(out[-off])
        pos = end
    return bytes(out)

def _compress_chunk(chunk):
    n = len(chunk)
    out = bytearray(); i = 0
    table = {}
    while i < n:
        fpos = len(out); out.append(0); flag = 0
        for bit in range(8):
            if i >= n: break
            best_len = 0; best_off = 0
            if i >= 1:
                diff = i
                bc = max(math.ceil(math.log2(diff)) if diff > 1 else 0, 4)
                maxlen = (0xFFFF >> bc) + 3
                maxoff = 1 << bc
                key = chunk[i:i + 3]
                if len(key) == 3 and key in table:
                    for j in reversed(table[key]):
                        off = i - j
                        if off > maxoff: break
                        l = 0
                        while l < maxlen and i + l < n and chunk[j + l] == chunk[i + l]:
                            l += 1
                        if l > best_len:
                            best_len, best_off = l, off
                            if l >= maxlen: break
            if best_len >= 3:
                flag |= 1 << bit
                tok = ((best_off - 1) << (16 - bc)) | (best_len - 3)
                out += struct.pack('<H', tok)
                for k in range(best_len):
                    if i + k + 3 <= n: table.setdefault(chunk[i + k:i + k + 3], []).append(i + k)
                i += best_len
            else:
                out.append(chunk[i])
                if i + 3 <= n: table.setdefault(chunk[i:i + 3], []).append(i)
                i += 1
        out[fpos] = flag
    return out

def compress(data):
    data = bytes(data)
    out = bytearray([1])
    for p in range(0, max(len(data), 1), 4096):
        chunk = data[p:p + 4096]
        comp = _compress_chunk(chunk)
        if len(comp) + 2 > 4098 or len(comp) >= 4096:
            raw = chunk + b'\x00' * (4096 - len(chunk))
            out += struct.pack('<H', 0x3FFF) + raw
        else:
            out += struct.pack('<H', ((len(comp) + 2 - 3) & 0x0FFF) | 0x3000 | 0x8000) + comp
    return bytes(out)

# ---------------- Ghi CFB (compound file) v3 ----------------
ENDOFCHAIN = 0xFFFFFFFE; FREESECT = 0xFFFFFFFF; FATSECT = 0xFFFFFFFD; NOSTREAM = 0xFFFFFFFF

class Node:
    def __init__(self, name, stream=None, clsid=b'\x00' * 16):
        self.name = name; self.data = stream; self.children = []; self.clsid = clsid
        self.is_storage = stream is None
    def add(self, node): self.children.append(node); return node

def write_cfb(root):
    # danh sach muc theo thu tu duyet
    entries = []
    def walk(n):
        entries.append(n)
        for c in n.children: walk(c)
    walk(root)
    for i, e in enumerate(entries): e.idx = i
    # cay so sanh cho moi storage
    def cmpkey(n): return (len(n.name), n.name.upper())
    def build_tree(nodes):
        if not nodes: return None, {}
        nodes = sorted(nodes, key=cmpkey)
        links = {}
        def rec(lo, hi, depth):
            if lo > hi: return None
            mid = (lo + hi + 1) // 2
            nd = nodes[mid]
            l = rec(lo, mid - 1, depth + 1); r = rec(mid + 1, hi, depth + 1)
            links[nd.idx] = (l, r, depth)
            return nd
        top = rec(0, len(nodes) - 1, 0)
        maxd = max(v[2] for v in links.values())
        full = int(math.floor(math.log2(len(nodes) + 1)))  # so tang day du
        for k, (l, r, d) in list(links.items()):
            color = 0 if (d >= full and len(nodes) + 1 != 2 ** full) else 1  # 0 red, 1 black
            links[k] = (l.idx if l else NOSTREAM, r.idx if r else NOSTREAM, color)
        return top, links
    left = {}; right = {}; child = {}; color = {}
    root_color = 1
    for e in entries:
        if e.is_storage and e.children:
            top, links = build_tree(e.children)
            child[e.idx] = top.idx
            for k, (l, r, c) in links.items(): left[k] = l; right[k] = r; color[k] = c
    # phan bo luong
    SS = 512; MS = 64; CUT = 4096
    mini = bytearray(); minifat = []
    big_streams = []
    for e in entries:
        if not e.is_storage:
            if len(e.data) < CUT:
                e.mini_start = len(mini) // MS if len(e.data) else ENDOFCHAIN
                nsec = (len(e.data) + MS - 1) // MS
                for k in range(nsec):
                    minifat.append(e.mini_start + k + 1 if k < nsec - 1 else ENDOFCHAIN)
                mini += e.data + b'\x00' * (nsec * MS - len(e.data))
            else:
                big_streams.append(e)
    n_mini_sectors = (len(mini) + SS - 1) // SS
    n_minifat_sectors = (len(minifat) * 4 + SS - 1) // SS
    n_dir_sectors = (len(entries) * 128 + SS - 1) // SS
    n_big = sum((len(e.data) + SS - 1) // SS for e in big_streams)
    n_fat = 1
    while True:
        total = n_big + n_mini_sectors + n_minifat_sectors + n_dir_sectors + n_fat
        need = (total + 127) // 128
        if need <= n_fat: break
        n_fat = need
    assert n_fat <= 109
    # bo tri: FAT | dir | minifat | ministream | big streams
    cur = 0
    fat_sectors = list(range(cur, cur + n_fat)); cur += n_fat
    dir_start = cur; cur += n_dir_sectors
    minifat_start = cur if n_minifat_sectors else ENDOFCHAIN; cur += n_minifat_sectors
    ministream_start = cur if n_mini_sectors else ENDOFCHAIN; cur += n_mini_sectors
    FAT = [FREESECT] * (n_fat * 128)
    for s in fat_sectors: FAT[s] = FATSECT
    def chain(start, n):
        for k in range(n): FAT[start + k] = start + k + 1 if k < n - 1 else ENDOFCHAIN
    chain(dir_start, n_dir_sectors)
    if n_minifat_sectors: chain(minifat_start, n_minifat_sectors)
    if n_mini_sectors: chain(ministream_start, n_mini_sectors)
    big_layout = []
    for e in big_streams:
        n = (len(e.data) + SS - 1) // SS
        e.start = cur; chain(cur, n); big_layout.append((e, cur, n)); cur += n
    total_sectors = cur
    # thu muc
    def dirent(e):
        name = e.name.encode('utf-16-le') + b'\x00\x00'
        b = bytearray(128)
        b[0:len(name)] = name
        struct.pack_into('<H', b, 64, len(name))
        typ = 5 if e is root else (1 if e.is_storage else 2)
        b[66] = typ
        b[67] = root_color if e is root else color.get(e.idx, 1)
        struct.pack_into('<III', b, 68, left.get(e.idx, NOSTREAM), right.get(e.idx, NOSTREAM), child.get(e.idx, NOSTREAM))
        b[80:96] = e.clsid
        if e is root:
            start = ministream_start; size = len(mini)
        elif e.is_storage:
            start = 0; size = 0
        elif len(e.data) < CUT:
            start = e.mini_start if len(e.data) else ENDOFCHAIN; size = len(e.data)
            if not len(e.data): start = ENDOFCHAIN
        else:
            start = e.start; size = len(e.data)
        if e.is_storage and e is not root: start = 0
        struct.pack_into('<I', b, 116, start & 0xFFFFFFFF)
        struct.pack_into('<II', b, 120, size, 0)
        return bytes(b)
    dirbytes = b''.join(dirent(e) for e in entries)
    empty = bytearray(128); struct.pack_into('<III', empty, 68, NOSTREAM, NOSTREAM, NOSTREAM)
    dirbytes += bytes(empty) * (n_dir_sectors * 4 - len(entries))
    # header
    hdr = bytearray(512)
    hdr[0:8] = bytes.fromhex('D0CF11E0A1B11AE1')
    struct.pack_into('<HHHHH', hdr, 24, 0x003E, 3, 0xFFFE, 9, 6)
    struct.pack_into('<I', hdr, 40, 0)
    struct.pack_into('<I', hdr, 44, n_fat)
    struct.pack_into('<I', hdr, 48, dir_start)
    struct.pack_into('<I', hdr, 52, 0)
    struct.pack_into('<I', hdr, 56, CUT)
    struct.pack_into('<I', hdr, 60, minifat_start if n_minifat_sectors else ENDOFCHAIN)
    struct.pack_into('<I', hdr, 64, n_minifat_sectors)
    struct.pack_into('<I', hdr, 68, ENDOFCHAIN)
    struct.pack_into('<I', hdr, 72, 0)
    for i in range(109):
        struct.pack_into('<I', hdr, 76 + 4 * i, fat_sectors[i] if i < n_fat else FREESECT)
    out = bytearray(hdr)
    out += struct.pack('<%dI' % len(FAT), *FAT)
    out += dirbytes
    mf = struct.pack('<%dI' % len(minifat), *minifat) if minifat else b''
    out += mf + b'\xff' * (n_minifat_sectors * SS - len(mf))
    out += bytes(mini) + b'\x00' * (n_mini_sectors * SS - len(mini))
    for e, st, n in big_layout:
        out += e.data + b'\x00' * (n * SS - len(e.data))
    assert len(out) == 512 + total_sectors * SS, (len(out), total_sectors)
    return bytes(out)

# ---------------- Dung project VBA ----------------
DOC_BASE = {
    'ThisWorkbook': '0{00020819-0000-0000-C000-000000000046}',
    'Sheet': '0{00020820-0000-0000-C000-000000000046}',
}
def doc_source(name):
    base = DOC_BASE['ThisWorkbook' if name == 'ThisWorkbook' else 'Sheet']
    return ('Attribute VB_Name = "%s"\r\nAttribute VB_Base = "%s"\r\nAttribute VB_GlobalNameSpace = False\r\n'
            'Attribute VB_Creatable = False\r\nAttribute VB_PredeclaredId = True\r\nAttribute VB_Exposed = True\r\n'
            'Attribute VB_TemplateDerived = False\r\nAttribute VB_Customizable = True\r\n') % (name, base)

def std_source(name, code):
    code = code.replace('\r\n', '\n').replace('\n', '\r\n')
    return 'Attribute VB_Name = "%s"\r\n%s' % (name, code)

def _rec(rid, body): return struct.pack('<HI', rid, len(body)) + body

def build_project(orig_dir_prefix, project_id_text_tail, doc_names, std_modules, cp=1252):
    """orig_dir_prefix: bytes (da giai nen) phan dau cua stream dir (thong tin du an + tham chieu).
       doc_names: list ten module tai lieu (ThisWorkbook, Sheet..). std_modules: list (name, code)."""
    mods = [(n, 'doc', doc_source(n)) for n in doc_names] + [(n, 'std', std_source(n, c)) for n, c in std_modules]
    d = bytearray(orig_dir_prefix)
    d += _rec(0x000F, struct.pack('<H', len(mods)))
    d += _rec(0x0013, struct.pack('<H', 0xFFFF))
    for name, kind, src in mods:
        nm = name.encode('ascii'); nu = name.encode('utf-16-le')
        d += _rec(0x0019, nm) + _rec(0x0047, nu)
        d += _rec(0x001A, nm) + _rec(0x0032, nu)
        d += _rec(0x001C, b'') + _rec(0x0048, b'')
        d += _rec(0x0031, struct.pack('<I', 0))
        d += _rec(0x001E, struct.pack('<I', 0))
        d += _rec(0x002C, struct.pack('<H', 0xFFFF))
        d += _rec(0x0022 if kind == 'doc' else 0x0021, b'')
        d += _rec(0x002B, b'')
    d += _rec(0x0010, b'')
    # PROJECT text
    lines = ['ID="{7BBD45E8-7C87-4486-842A-08C764BA2F83}"']
    for name, kind, _ in mods:
        lines.append('Document=%s/&H00000000' % name if kind == 'doc' else 'Module=%s' % name)
    proj = '\r\n'.join(lines) + '\r\n' + project_id_text_tail.replace('\r\n', '\n').replace('\n', '\r\n')
    ws = ['', '[Workspace]'] if False else []
    wsl = ''.join('%s=0, 0, 0, 0, C\r\n' % n for n, _, _ in mods)
    proj = proj + wsl
    projwm = b''.join(n.encode('ascii') + b'\x00' + n.encode('utf-16-le') + b'\x00\x00' for n, _, _ in mods) + b'\x00\x00'
    root = Node('Root Entry')
    root.add(Node('PROJECT', proj.encode('cp1252')))
    root.add(Node('PROJECTwm', projwm))
    vba = root.add(Node('VBA'))
    vba.add(Node('_VBA_PROJECT', bytes.fromhex('cc61ffff000000')))
    vba.add(Node('dir', compress(bytes(d))))
    for name, kind, src in mods:
        vba.add(Node(name, compress(src.encode('cp1252'))))
    return write_cfb(root), mods
