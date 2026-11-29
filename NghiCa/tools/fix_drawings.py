# -*- coding: utf-8 -*-
"""Gắn lại ảnh chụp sống (camera) của sheet Kho / Bốc Xếp mà openpyxl làm rơi.
Tự tìm sheet theo vmlDrawing1 (Kho) / vmlDrawing2 (Bốc Xếp)."""
import sys, zipfile, shutil

SRC, DST = sys.argv[1], sys.argv[2]
src = zipfile.ZipFile(SRC)
zin = zipfile.ZipFile(DST)
VML2DR = {"vmlDrawing1.vml": "drawing1", "vmlDrawing2.vml": "drawing2"}
MAP = {}                                   # sheet xml -> drawing
for n in zin.namelist():
    if n.startswith("xl/worksheets/_rels/") and n.endswith(".rels"):
        s = zin.read(n).decode("utf8")
        for vml, dr in VML2DR.items():
            if vml in s:
                MAP[n.replace("_rels/", "")[:-5]] = dr
assert len(MAP) == 2, MAP
DR_CT = '<Override PartName="/xl/drawings/{0}.xml" ContentType="application/vnd.openxmlformats-officedocument.drawing+xml"/>'
tmp = DST + ".tmp"
zout = zipfile.ZipFile(tmp, "w", zipfile.ZIP_DEFLATED)
for item in zin.infolist():
    data = zin.read(item.filename)
    fn = item.filename
    if fn in MAP:
        s = data.decode("utf8")
        assert "<legacyDrawing" in s and "<drawing " not in s, fn
        s = s.replace("<legacyDrawing ", '<drawing xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships" r:id="rIdCam"/><legacyDrawing ', 1)
        data = s.encode("utf8")
    elif fn.startswith("xl/worksheets/_rels/") and fn.replace("_rels/", "")[:-5] in MAP:
        s = data.decode("utf8")
        rel = f'<Relationship Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/drawing" Target="/xl/drawings/{MAP[fn.replace("_rels/", "")[:-5]]}.xml" Id="rIdCam"/>'
        data = s.replace("</Relationships>", rel + "</Relationships>").encode("utf8")
    elif fn == "[Content_Types].xml":
        s = data.decode("utf8")
        data = s.replace("</Types>", "".join(DR_CT.format(d) for d in VML2DR.values()) + "</Types>").encode("utf8")
    zout.writestr(item, data)
for d in VML2DR.values():
    for part in (f"xl/drawings/{d}.xml", f"xl/drawings/_rels/{d}.xml.rels"):
        zout.writestr(part, src.read(part))
zout.close(); zin.close()
shutil.move(tmp, DST)
print("Da gan lai anh chup song:", MAP)
