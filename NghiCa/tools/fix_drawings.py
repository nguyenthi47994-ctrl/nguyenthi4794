# -*- coding: utf-8 -*-
"""Gắn lại ảnh chụp sống (camera) của sheet Kho / Bốc Xếp mà openpyxl làm rơi."""
import sys, zipfile, shutil, os

SRC, DST = sys.argv[1], sys.argv[2]
src = zipfile.ZipFile(SRC)
tmp = DST + ".tmp"
zin = zipfile.ZipFile(DST)
zout = zipfile.ZipFile(tmp, "w", zipfile.ZIP_DEFLATED)

# sheet mới -> drawing gốc (theo thứ tự vmlDrawing openpyxl giữ lại)
MAP = {"xl/worksheets/sheet2.xml": "drawing1", "xl/worksheets/sheet3.xml": "drawing2"}
DR_CT = '<Override PartName="/xl/drawings/{0}.xml" ContentType="application/vnd.openxmlformats-officedocument.drawing+xml"/>'

for item in zin.infolist():
    data = zin.read(item.filename)
    if item.filename in MAP:
        s = data.decode("utf8")
        assert "<legacyDrawing" in s and "<drawing " not in s, item.filename
        s = s.replace("<legacyDrawing ", '<drawing xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships" r:id="rIdCam"/><legacyDrawing ', 1)
        data = s.encode("utf8")
    elif item.filename.startswith("xl/worksheets/_rels/") and item.filename.replace("_rels/", "").replace(".rels", "") in MAP:
        sheet = item.filename.replace("_rels/", "").replace(".rels", "")
        s = data.decode("utf8")
        rel = f'<Relationship Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/drawing" Target="/xl/drawings/{MAP[sheet]}.xml" Id="rIdCam"/>'
        s = s.replace("</Relationships>", rel + "</Relationships>")
        data = s.encode("utf8")
    elif item.filename == "[Content_Types].xml":
        s = data.decode("utf8")
        add = "".join(DR_CT.format(d) for d in MAP.values())
        s = s.replace("</Types>", add + "</Types>")
        data = s.encode("utf8")
    zout.writestr(item, data)

for d in MAP.values():
    for part in (f"xl/drawings/{d}.xml", f"xl/drawings/_rels/{d}.xml.rels"):
        zout.writestr(part, src.read(part))
zout.close(); zin.close()
shutil.move(tmp, DST)
print("Da gan lai anh chup song cho 2 sheet cu")
