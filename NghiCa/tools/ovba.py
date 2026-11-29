# -*- coding: utf-8 -*-
"""Dựng lại vbaProject.bin: nén MS-OVBA, ghi file OLE (CFB v3), sửa/thêm module.
Chỉ ghi mã nguồn (không p-code); _VBA_PROJECT tối giản để Excel tự biên dịch lại."""
import struct, olefile, re
from oletools.olevba import decompress_stream

# ---------------- Nén MS-OVBA (2.4.1) ----------------
def _compress_chunk(data, start, end):
    out = bytearray()
    pos = start
    while pos < end:
        flag_pos = len(out); out.append(0); flags = 0
        for bit in range(8):
            if pos >= end: break
            diff = pos - start
            bitcount = max((diff - 1).bit_length(), 4) if diff > 0 else 4
            lmask = 0xFFFF >> bitcount
            maxlen = lmask + 3
            best_len, best_off = 0, 0
            if diff > 0:
                lo = max(start, pos - (1 << bitcount))
                lim = min(maxlen, end - pos)
                i = pos - 1
                while i >= lo:
                    l = 0
                    while l < lim and data[i + l] == data[pos + l]:
                        l += 1
                    if l > best_len:
                        best_len, best_off = l, pos - i
                        if l == lim: break
                    i -= 1
            if best_len >= 3:
                token = ((best_off - 1) << (16 - bitcount)) | (best_len - 3)
                out += struct.pack("<H", token)
                flags |= 1 << bit
                pos += best_len
            else:
                out.append(data[pos]); pos += 1
        out[flag_pos] = flags
    return bytes(out)

def compress(data: bytes) -> bytes:
    out = bytearray(b"\x01")
    for start in range(0, len(data), 4096):
        end = min(start + 4096, len(data))
        body = _compress_chunk(data, start, end)
        if len(body) > 4096 and end - start == 4096:
            out += struct.pack("<H", 0x3000 | 0x0FFF) + data[start:end]
        else:
            out += struct.pack("<H", 0x8000 | 0x3000 | (len(body) + 2 - 3)) + body
    return bytes(out)

# ---------------- Ghi file OLE (CFB v3, sector 512) ----------------
ENDC, FREE, FATSECT, NOSTREAM = 0xFFFFFFFE, 0xFFFFFFFF, 0xFFFFFFFD, 0xFFFFFFFF

class Node:
    def __init__(self, name, data=None, children=None):
        self.name, self.data, self.children = name, data, children  # storage: children list
        self.sid = None

def _key(n): return (len(n.name), n.name.upper())

def write_cfb(root_children):
    root = Node("Root Entry", children=root_children)
    nodes = []
    def walk(n):
        n.sid = len(nodes); nodes.append(n)
        if n.children:
            for c in n.children: walk(c)
    walk(root)
    # luồng nhỏ (<4096) vào ministream
    mini = bytearray(); minifat = []; big = []
    for n in nodes:
        if n.children is None:
            if len(n.data) < 4096:
                n.start = len(mini) // 64 if n.data else ENDC
                cnt = (len(n.data) + 63) // 64
                for i in range(cnt):
                    minifat.append(n.start + i + 1 if i < cnt - 1 else ENDC)
                mini += n.data + b"\x00" * (cnt * 64 - len(n.data))
            else:
                big.append(n)
    def nsec(sz): return (sz + 511) // 512
    dir_bytes = len(nodes) * 128
    n_dir = nsec(dir_bytes); n_mfat = nsec(len(minifat) * 4); n_mini = nsec(len(mini))
    n_big = sum(nsec(len(n.data)) for n in big)
    n_fat = 1
    while True:
        total = n_fat + n_dir + n_mfat + n_mini + n_big
        if (total + 127) // 128 <= n_fat: break
        n_fat += 1
    assert n_fat <= 109
    fat = [FREE] * (n_fat * 128)
    cur = 0
    for i in range(n_fat): fat[cur] = FATSECT; cur += 1
    def chain(count):
        nonlocal cur
        if count == 0: return ENDC
        s = cur
        for i in range(count):
            fat[cur] = cur + 1 if i < count - 1 else ENDC; cur += 1
        return s
    dir_start = chain(n_dir); mfat_start = chain(n_mfat); mini_start = chain(n_mini)
    for n in big: n.start = chain(nsec(len(n.data)))
    # cây thư mục (cây cân bằng, màu đen)
    for n in nodes: n.left = n.right = n.child = NOSTREAM
    def build(lst):
        if not lst: return NOSTREAM
        lst = sorted(lst, key=_key); m = len(lst) // 2
        lst[m].left = build(lst[:m]); lst[m].right = build(lst[m + 1:])
        return lst[m].sid
    for n in nodes:
        if n.children: n.child = build(n.children)
    def entry(n):
        name = n.name.encode("utf-16-le") + b"\x00\x00"
        typ = 5 if n is root else (1 if n.children is not None else 2)
        if n is root: start, size = (mini_start if mini else ENDC), len(mini)
        elif typ == 1: start, size = 0, 0
        else: start, size = n.start, len(n.data)
        return (name.ljust(64, b"\x00") + struct.pack("<HBB", len(name), typ, 1) +
                struct.pack("<III", n.left, n.right, n.child) + b"\x00" * 16 + b"\x00" * 4 +
                b"\x00" * 16 + struct.pack("<II", start, size) + b"\x00" * 4)
    dirdata = b"".join(entry(n) for n in nodes)
    dirdata += (b"\x00" * 64 + struct.pack("<HBB", 0, 0, 0) + struct.pack("<III", NOSTREAM, NOSTREAM, NOSTREAM)
                + b"\x00" * 48) * ((n_dir * 512 - len(dirdata)) // 128)
    assert len(dirdata) == n_dir * 512
    hdr = bytearray(b"\xD0\xCF\x11\xE0\xA1\xB1\x1A\xE1" + b"\x00" * 16)
    hdr += struct.pack("<HHHHH", 0x3E, 3, 0xFFFE, 9, 6) + b"\x00" * 6
    hdr += struct.pack("<IIIIIIIII", 0, n_fat, dir_start, 0, 4096,
                       mfat_start if n_mfat else ENDC, n_mfat, ENDC, 0)
    difat = list(range(n_fat)) + [FREE] * (109 - n_fat)
    hdr += struct.pack("<109I", *difat)
    assert len(hdr) == 512
    body = bytearray(struct.pack(f"<{len(fat)}I", *fat))
    body += dirdata
    mf = struct.pack(f"<{len(minifat)}I", *minifat) if minifat else b""
    body += mf + struct.pack("<I", FREE) * ((n_mfat * 512 - len(mf)) // 4)
    body += mini + b"\x00" * (n_mini * 512 - len(mini))
    for n in big: body += n.data + b"\x00" * (nsec(len(n.data)) * 512 - len(n.data))
    return bytes(hdr + body)

# ---------------- Đọc dự án cũ ----------------
def read_project(path):
    o = olefile.OleFileIO(path)
    dirb = bytes(decompress_stream(bytearray(o.openstream("VBA/dir").read())))
    i = dirb.find(b"\x0f\x00\x02\x00\x00\x00")
    assert i > 0 and dirb[i + 8:i + 14] == b"\x13\x00\x02\x00\x00\x00"
    prefix = dirb[:i]
    cp = struct.unpack("<H", dirb[dirb.find(b"\x03\x00\x02\x00\x00\x00") + 6:][:2])[0]
    p = i + 16
    mods = []
    while dirb[p:p + 2] == b"\x19\x00":
        m = {}
        while True:
            rid, sz = struct.unpack("<HI", dirb[p:p + 6])
            val = dirb[p + 6:p + 6 + sz]
            if rid == 0x2B:
                p += 6 + sz; break
            if rid == 0x19: m["name"] = val.decode("latin1")
            elif rid == 0x1A:
                m["stream"] = val.decode("latin1"); p += 6 + sz
                rid2, sz2 = struct.unpack("<HI", dirb[p:p + 6]); p += 6 + sz2; continue
            elif rid == 0x1C:
                p += 6 + sz
                rid2, sz2 = struct.unpack("<HI", dirb[p:p + 6]); p += 6 + sz2; continue
            elif rid == 0x31: m["offset"] = struct.unpack("<I", val)[0]
            elif rid == 0x21: m["type"] = "std"
            elif rid == 0x22: m["type"] = "doc"
            p += 6 + sz
        raw = o.openstream("VBA/" + m["stream"]).read()
        m["source"] = bytes(decompress_stream(bytearray(raw[m["offset"]:])))
        mods.append(m)
    project = o.openstream("PROJECT").read().decode("latin1")
    return dict(prefix=prefix, codepage=cp, modules=mods, project=project)

# ---------------- Ghi dự án mới ----------------
def _rec(rid, data): return struct.pack("<HI", rid, len(data)) + data

def build_project(info, modules):
    """modules: list of dict(name, type 'std'|'doc', source bytes)"""
    d = bytearray(info["prefix"])
    d += _rec(0x0F, struct.pack("<H", len(modules))) + _rec(0x13, struct.pack("<H", 0xFFFF))
    for m in modules:
        nm = m["name"].encode("latin1"); nu = m["name"].encode("utf-16-le")
        d += _rec(0x19, nm) + _rec(0x47, nu) + _rec(0x1A, nm) + _rec(0x32, nu)
        d += _rec(0x1C, b"") + _rec(0x48, b"")
        d += _rec(0x31, struct.pack("<I", 0)) + _rec(0x1E, struct.pack("<I", 0))
        d += _rec(0x2C, struct.pack("<H", 0xFFFF))
        d += struct.pack("<HI", 0x21 if m["type"] == "std" else 0x22, 0)
        d += struct.pack("<HI", 0x2B, 0)
    d += struct.pack("<HI", 0x10, 0)
    # PROJECT stream
    lines = info["project"].split("\r\n")
    head = [l for l in lines if l.startswith("ID=")]
    rest = []
    skip = False
    for l in lines:
        if l.startswith(("ID=", "Document=", "Module=", "Package=", "Class=", "BaseClass=")): continue
        if l == "[Workspace]": skip = True
        if skip: continue
        rest.append(l)
    body = head + [f"Document={m['name']}/&H00000000" if m["type"] == "doc" else f"Module={m['name']}" for m in modules]
    proj = "\r\n".join(body + rest).rstrip("\r\n") + "\r\n\r\n"
    wm = b"".join(m["name"].encode("latin1") + b"\x00" + m["name"].encode("utf-16-le") + b"\x00\x00" for m in modules) + b"\x00\x00"
    vba = [Node("_VBA_PROJECT", b"\xCC\x61\xFF\xFF\x00\x00\x00"), Node("dir", compress(bytes(d)))]
    for m in modules: vba.append(Node(m["name"], compress(m["source"])))
    return write_cfb([Node("PROJECT", proj.encode("latin1")), Node("PROJECTwm", wm), Node("VBA", children=vba)])

# ---------------- Chuyển chữ Việt trong mã VBA sang ChrW ----------------
def vba_str(text):
    parts, buf = [], ""
    for ch in text:
        if 32 <= ord(ch) < 127:
            buf += '""' if ch == '"' else ch
        else:
            if buf: parts.append(f'"{buf}"'); buf = ""
            parts.append(f"ChrW({ord(ch)})")
    if buf: parts.append(f'"{buf}"')
    return " & ".join(parts) if parts else '""'

def expand(src):
    out = re.sub("«(.*?)»", lambda m: vba_str(m.group(1)), src)
    assert all(ord(c) < 128 for c in out), [c for c in out if ord(c) >= 128][:5]
    for ln in out.split("\n"):
        assert len(ln) < 1000, ln[:80]
    return out.replace("\r\n", "\n").replace("\n", "\r\n").encode("ascii")
