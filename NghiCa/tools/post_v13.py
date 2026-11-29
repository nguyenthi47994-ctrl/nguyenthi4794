# -*- coding: utf-8 -*-
"""Xử lý sau khi openpyxl lưu file v1.3:
1. Gắn lại ảnh chụp sống của 2 sheet cũ.  2. Thêm nút bấm (hình có gán macro).
3. Thay vbaProject.bin bằng bản có macro mới."""
import sys, json, zipfile, shutil, re, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ovba

SRC, DST, BAS = sys.argv[1], sys.argv[2], sys.argv[3]
lay = json.load(open(DST + ".layout.json"))
src = zipfile.ZipFile(SRC)
zin = zipfile.ZipFile(DST)

# ---------- tìm file xml của từng sheet ----------
wbx = zin.read("xl/workbook.xml").decode("utf8")
rels = zin.read("xl/_rels/workbook.xml.rels").decode("utf8")
rid2t = dict((m.group(2), m.group(1)) for m in re.finditer(r'<Relationship[^>]*Target="([^"]+)"[^>]*Id="([^"]+)"', rels))
rid2t.update((m.group(1), m.group(2)) for m in re.finditer(r'<Relationship[^>]*Id="([^"]+)"[^>]*Target="([^"]+)"', rels))
sheet_file = {}
for m in re.finditer(r'<sheet [^>]*name="([^"]+)"[^>]*r:id="([^"]+)"', wbx):
    t = rid2t[m.group(2)]
    t = t.lstrip("/")
    if not t.startswith("xl/"): t = "xl/" + t
    sheet_file[m.group(1)] = t
print(sheet_file)

# ---------- nút bấm ----------
def btn(sid, name, macro, text, c1, co1, r1, ro1, c2, co2, r2, ro2, color):
    return f'''<xdr:twoCellAnchor editAs="absolute"><xdr:from><xdr:col>{c1}</xdr:col><xdr:colOff>{co1}</xdr:colOff><xdr:row>{r1}</xdr:row><xdr:rowOff>{ro1}</xdr:rowOff></xdr:from><xdr:to><xdr:col>{c2}</xdr:col><xdr:colOff>{co2}</xdr:colOff><xdr:row>{r2}</xdr:row><xdr:rowOff>{ro2}</xdr:rowOff></xdr:to><xdr:sp macro="[0]!{macro}" textlink=""><xdr:nvSpPr><xdr:cNvPr id="{sid}" name="{name}"/><xdr:cNvSpPr/></xdr:nvSpPr><xdr:spPr><a:xfrm><a:off x="0" y="0"/><a:ext cx="0" cy="0"/></a:xfrm><a:prstGeom prst="roundRect"><a:avLst/></a:prstGeom><a:solidFill><a:srgbClr val="{color}"/></a:solidFill><a:ln w="9525"><a:solidFill><a:srgbClr val="404040"/></a:solidFill></a:ln></xdr:spPr><xdr:txBody><a:bodyPr vertOverflow="clip" horzOverflow="clip" wrap="square" lIns="36000" tIns="0" rIns="36000" bIns="0" rtlCol="0" anchor="ctr"/><a:lstStyle/><a:p><a:pPr algn="ctr"/><a:r><a:rPr lang="vi-VN" sz="1200" b="1"><a:solidFill><a:srgbClr val="FFFFFF"/></a:solidFill><a:latin typeface="Arial"/><a:cs typeface="Arial"/></a:rPr><a:t>{text}</a:t></a:r></a:p></xdr:txBody></xdr:sp><xdr:clientData fPrintsWithSheet="0"/></xdr:twoCellAnchor>'''

WSDR = ('<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n<xdr:wsDr xmlns:xdr="http://schemas.openxmlformats.org/drawingml/2006/spreadsheetDrawing" '
        'xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main">{}</xdr:wsDr>')
NEW_DR = {
    "drawing3": (sheet_file["Phân công tuần"], WSDR.format(
        btn(2, "NutTaoThangMoi", "TaoThangMoi", "TẠO THÁNG MỚI", 6, 38100, 2, 38100, 8, 960000, 2, 342900, "C55A11") +
        btn(3, "NutDenTuanKe", "DenTuanKe", "ĐẾN TUẦN KẾ", 2, 38100, 2, 38100, 4, 960000, 2, 342900, "2E75B6"))),
    "drawing4": (sheet_file["Danh sách"], WSDR.format(
        btn(2, "NutThemNhanSu", "ThemNhanSu", "+  THÊM NHÂN SỰ", 1, 57150, 2, 38100, 1, 1990000, 2, 393700, "548235") +
        btn(3, "NutXoaNhanSu", "XoaNhanSu", "–  XÓA NHÂN SỰ", 2, 57150, 2, 38100, 4, 657000, 2, 393700, "C00000"))),
}

# ---------- ảnh chụp sống ----------
VML2DR = {"vmlDrawing1.vml": "drawing1", "vmlDrawing2.vml": "drawing2"}
add_drawing = {}                     # sheet xml -> drawing name
for n in zin.namelist():
    if n.startswith("xl/worksheets/_rels/") and n.endswith(".rels"):
        s = zin.read(n).decode("utf8")
        for vml, dr in VML2DR.items():
            if vml in s: add_drawing[n.replace("_rels/", "")[:-5]] = dr
assert len(add_drawing) == 2, add_drawing
for dr, (sh, _) in NEW_DR.items():
    assert sh not in add_drawing
    add_drawing[sh] = dr

# ---------- macro ----------
info = ovba.read_project(os.path.join(os.path.dirname(DST), "_vba_src.bin"))
mods = {m["name"]: m for m in info["modules"]}
def fix_m3(b):
    b2 = b.replace(b'KetQua.Cells(i).Value = "" Or KetQua.Cells(i).Value = 0',
                   b'Trim(CStr(KetQua.Cells(i).Value)) = "" Or CStr(KetQua.Cells(i).Value) = "0"')
    b2 = b2.replace(b'TuanSau.Cells(i).Value = "" Or TuanSau.Cells(i).Value = 0',
                    b'Trim(CStr(TuanSau.Cells(i).Value)) = "" Or CStr(TuanSau.Cells(i).Value) = "0"')
    b2 = b2.replace(b'TuanNay.Cells(i).Value = "" Or TuanNay.Cells(i).Value = 0',
                    b'Trim(CStr(TuanNay.Cells(i).Value)) = "" Or CStr(TuanNay.Cells(i).Value) = "0"')
    b2 = b2.replace(b'" Nguoi)"', b'" ng" & ChrW(432) & ChrW(7901) & "i)"')
    assert b2.count(b"CStr(") == 6 and b2.count(b"ChrW(432)") == 2, "Module3 khong sua duoc"
    return b2
def doc_mod(name):
    return mods["Sheet2"]["source"].replace(b'"Sheet2"', f'"{name}"'.encode())
bas = open(BAS, encoding="utf8").read()
for k, v in lay.items(): bas = bas.replace("{" + k + "}", str(v))
assert "{" not in bas.split("Option Explicit")[1].split("Private Function")[0]
if len(sys.argv) > 4:   # máy thử không có user32: thay bằng hàm giả
    bas = re.sub(r"Private Declare PtrSafe Function MessageBoxW[^\n]*\n",
                 "Private Function MessageBoxW(ByVal h As Long, ByVal t As Long, ByVal c As Long, ByVal u As Long) As Long\n    MessageBoxW = 1\nEnd Function\n", bas)
new_mod = ovba.expand(bas)
this_src = mods["ThisWorkbook"]["source"].rstrip(b"\r\n") + b"\r\nPrivate Sub Workbook_Open()\r\n    DenTuanKe\r\nEnd Sub\r\n"
modules = [dict(name="ThisWorkbook", type="doc", source=this_src),
           dict(name="Sheet4", type="doc", source=mods["Sheet4"]["source"]),
           dict(name="Sheet2", type="doc", source=mods["Sheet2"]["source"]),
           dict(name="shPhanCong", type="doc", source=doc_mod("shPhanCong").rstrip(b"\r\n") +
                b"\r\nPrivate Sub Worksheet_SelectionChange(ByVal Target As Range)\r\n    On Error Resume Next\r\n    DoiAnhTheoDong Target.Row\r\nEnd Sub\r\n"),
           dict(name="shLich", type="doc", source=doc_mod("shLich")),
           dict(name="shDanhSach", type="doc", source=doc_mod("shDanhSach"))]
for m in info["modules"]:
    if m["type"] == "std":
        modules.append(dict(name=m["name"], type="std", source=fix_m3(m["source"]) if m["name"] == "Module3" else m["source"]))
modules.append(dict(name="mdTienIch", type="std", source=new_mod))
if len(sys.argv) > 4:                                   # chỉ dùng khi chạy thử
    t = open(sys.argv[4], encoding="utf8").read()
    for k, v in lay.items(): t = t.replace("{" + k + "}", str(v))
    modules.append(dict(name="mdTest", type="std", source=ovba.expand(t)))
vba_bin = ovba.build_project(info, modules)
open(DST + ".vba.bin", "wb").write(vba_bin)
open(DST + ".mdTienIch.txt", "wb").write(new_mod)

# ---------- ghi lại file ----------
CT = '<Override PartName="/xl/drawings/{0}.xml" ContentType="application/vnd.openxmlformats-officedocument.drawing+xml"/>'
tmp = DST + ".tmp"
zout = zipfile.ZipFile(tmp, "w", zipfile.ZIP_DEFLATED)
DRAW_TAG = '<drawing xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships" r:id="rIdDr"/>'
written_rels = set()
for item in zin.infolist():
    fn = item.filename; data = zin.read(fn)
    if fn == "xl/vbaProject.bin":
        data = vba_bin
    elif fn in add_drawing:
        s = data.decode("utf8")
        assert "<drawing " not in s
        if "<legacyDrawing " in s:
            s = s.replace("<legacyDrawing ", DRAW_TAG + "<legacyDrawing ", 1)
        else:
            assert "<tableParts" not in s and "<extLst" not in s and "<picture" not in s and "<oleObjects" not in s
            s = s.replace("</worksheet>", DRAW_TAG + "</worksheet>")
        data = s.encode("utf8")
    elif fn.startswith("xl/worksheets/_rels/") and fn.replace("_rels/", "")[:-5] in add_drawing:
        sh = fn.replace("_rels/", "")[:-5]
        rel = f'<Relationship Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/drawing" Target="/xl/drawings/{add_drawing[sh]}.xml" Id="rIdDr"/>'
        data = data.decode("utf8").replace("</Relationships>", rel + "</Relationships>").encode("utf8")
        written_rels.add(sh)
    elif fn == "[Content_Types].xml":
        s = data.decode("utf8")
        data = s.replace("</Types>", "".join(CT.format(d) for d in ("drawing1", "drawing2", "drawing3", "drawing4")) + "</Types>").encode("utf8")
    zout.writestr(item, data)
for sh, dr in add_drawing.items():
    if sh not in written_rels:
        relf = sh.replace("worksheets/", "worksheets/_rels/") + ".rels"
        zout.writestr(relf, '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
                      f'<Relationship Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/drawing" Target="/xl/drawings/{dr}.xml" Id="rIdDr"/></Relationships>')
for d in ("drawing1", "drawing2"):
    for part in (f"xl/drawings/{d}.xml", f"xl/drawings/_rels/{d}.xml.rels"):
        zout.writestr(part, src.read(part))
for d, (_, xml) in NEW_DR.items():
    zout.writestr(f"xl/drawings/{d}.xml", xml.encode("utf8"))
zout.close(); zin.close()
shutil.move(tmp, DST)
print("Xong: anh chup song + nut bam + macro moi.", add_drawing)
