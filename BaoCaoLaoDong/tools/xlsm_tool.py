# -*- coding: utf-8 -*-
"""Bien file .xlsx (openpyxl) thanh .xlsm: gan vbaProject.bin + nut bam (hinh co gan macro, khong in)."""
import re, zipfile
from xml.sax.saxutils import escape

NS_R = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
EMU = 9525  # 1 px


def col_px(width):
    if width is None:
        width = 8.43
    return int(width * 7 + 5)


def anchor_from_xy(ws, x, y):
    """Doi toa do px -> (cot, lech px, dong, lech px), cot/dong tinh tu 0."""
    from openpyxl.utils import get_column_letter as CL
    c = 1
    while True:
        cd = ws.column_dimensions.get(CL(c))
        w = 0 if (cd is not None and cd.hidden) else col_px(cd.width if cd is not None and cd.width else None)
        if x < w or c > 200:
            break
        x -= w; c += 1
    r = 1
    while True:
        rd = ws.row_dimensions.get(r)
        h = int(round(((rd.height if rd is not None and rd.height else 15)) * 96 / 72))
        if y < h or r > 2000:
            break
        y -= h; r += 1
    return c - 1, x, r - 1, y


def cell_xy(ws, col_letter, row):
    """Toa do px goc tren-trai cua o."""
    from openpyxl.utils import column_index_from_string as CI, get_column_letter as CL
    x = 0
    for c in range(1, CI(col_letter)):
        cd = ws.column_dimensions.get(CL(c))
        x += 0 if (cd is not None and cd.hidden) else col_px(cd.width if cd is not None and cd.width else None)
    y = 0
    for r in range(1, row):
        rd = ws.row_dimensions.get(r)
        y += int(round(((rd.height if rd is not None and rd.height else 15)) * 96 / 72))
    return x, y


def drawing_xml(ws, buttons):
    parts = []
    for i, b in enumerate(buttons):
        x, y, w, h = b["x"], b["y"], b["w"], b["h"]
        c1, ox1, r1, oy1 = anchor_from_xy(ws, x, y)
        c2, ox2, r2, oy2 = anchor_from_xy(ws, x + w, y + h)
        sz = int(b.get("size", 12) * 100)
        parts.append(f'''<xdr:twoCellAnchor editAs="absolute"><xdr:from><xdr:col>{c1}</xdr:col><xdr:colOff>{ox1 * EMU}</xdr:colOff><xdr:row>{r1}</xdr:row><xdr:rowOff>{oy1 * EMU}</xdr:rowOff></xdr:from><xdr:to><xdr:col>{c2}</xdr:col><xdr:colOff>{ox2 * EMU}</xdr:colOff><xdr:row>{r2}</xdr:row><xdr:rowOff>{oy2 * EMU}</xdr:rowOff></xdr:to><xdr:sp macro="[0]!{b["macro"]}" textlink=""><xdr:nvSpPr><xdr:cNvPr id="{i + 2}" name="Nut {i + 1}"/><xdr:cNvSpPr/></xdr:nvSpPr><xdr:spPr><a:xfrm><a:off x="{x * EMU}" y="{y * EMU}"/><a:ext cx="{w * EMU}" cy="{h * EMU}"/></a:xfrm><a:prstGeom prst="roundRect"><a:avLst/></a:prstGeom><a:solidFill><a:srgbClr val="{b.get("color", "1F4E78")}"/></a:solidFill><a:ln w="12700"><a:solidFill><a:srgbClr val="404040"/></a:solidFill></a:ln></xdr:spPr><xdr:txBody><a:bodyPr vertOverflow="clip" horzOverflow="clip" wrap="square" lIns="36000" tIns="0" rIns="36000" bIns="0" rtlCol="0" anchor="ctr"/><a:lstStyle/><a:p><a:pPr algn="ctr"/><a:r><a:rPr lang="vi-VN" sz="{sz}" b="1"><a:solidFill><a:srgbClr val="FFFFFF"/></a:solidFill><a:latin typeface="Times New Roman"/><a:cs typeface="Times New Roman"/></a:rPr><a:t>{escape(b["text"])}</a:t></a:r></a:p></xdr:txBody></xdr:sp><xdr:clientData fPrintsWithSheet="0"/></xdr:twoCellAnchor>''')
    return ('<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
            '<xdr:wsDr xmlns:xdr="http://schemas.openxmlformats.org/drawingml/2006/spreadsheetDrawing" '
            'xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main">' + "".join(parts) + '</xdr:wsDr>')


def make_xlsm(xlsx_path, vba_bin_path, buttons_by_sheet, wb_obj, out_path):
    """buttons_by_sheet: {ten sheet: [ {x,y,w,h,text,macro,color,size}, ...]}"""
    zin = zipfile.ZipFile(xlsx_path)
    files = {n: zin.read(n) for n in zin.namelist()}
    zin.close()
    # tim sheetN.xml theo ten
    wbxml = files["xl/workbook.xml"].decode()
    rels = files["xl/_rels/workbook.xml.rels"].decode()
    rid_target = dict(re.findall(r'<Relationship[^>]*Id="([^"]+)"[^>]*Target="([^"]+)"', rels))
    rid_target.update({a: b for b, a in re.findall(r'<Relationship[^>]*Target="([^"]+)"[^>]*Id="([^"]+)"', rels)})
    name_path = {}
    for m in re.finditer(r'<sheet [^>]*/>', wbxml):
        tag = m.group(0)
        nm = re.search(r'name="([^"]+)"', tag).group(1)
        rid = re.search(r'r:id="([^"]+)"', tag) or re.search(r'id="([^"]+)"', tag)
        tgt = rid_target[rid.group(1)].lstrip("/")
        if not tgt.startswith("xl/"):
            tgt = "xl/" + tgt
        name_path[nm.replace("&amp;", "&")] = tgt
    ct = files["[Content_Types].xml"].decode()
    ct = ct.replace("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml",
                    "application/vnd.ms-excel.sheet.macroEnabled.main+xml")
    extra_ct = ['<Override PartName="/xl/vbaProject.bin" ContentType="application/vnd.ms-office.vbaProject"/>']
    n = 0
    for sname, btns in buttons_by_sheet.items():
        if not btns:
            continue
        n += 1
        spath = name_path[sname]
        dpath = f"xl/drawings/drawingBtn{n}.xml"
        files[dpath] = drawing_xml(wb_obj[sname], btns).encode("utf-8")
        extra_ct.append(f'<Override PartName="/{dpath}" ContentType="application/vnd.openxmlformats-officedocument.drawing+xml"/>')
        relp = spath.replace("worksheets/", "worksheets/_rels/") + ".rels"
        rid = "rIdBtn1"
        relline = f'<Relationship Id="{rid}" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/drawing" Target="../drawings/drawingBtn{n}.xml"/>'
        if relp in files:
            r = files[relp].decode()
            assert "/drawing\"" not in r, "sheet da co drawing: " + sname
            files[relp] = r.replace("</Relationships>", relline + "</Relationships>").encode()
        else:
            files[relp] = ('<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
                           '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
                           + relline + '</Relationships>').encode()
        sx = files[spath].decode()
        assert "<drawing" not in sx and "<legacyDrawing" not in sx and "<tableParts" not in sx
        root_end = sx.index(">", sx.index("<worksheet"))
        if f'xmlns:r="{NS_R}"' not in sx[:root_end]:
            sx = sx[:root_end] + f' xmlns:r="{NS_R}"' + sx[root_end:]
        tag = f'<drawing r:id="{rid}"/>'
        if "<extLst" in sx:
            sx = sx.replace("<extLst", tag + "<extLst", 1)
        else:
            sx = sx.replace("</worksheet>", tag + "</worksheet>")
        files[spath] = sx.encode("utf-8")
    ct = ct.replace("</Types>", "".join(extra_ct) + "</Types>")
    files["[Content_Types].xml"] = ct.encode()
    rels = rels.replace("</Relationships>",
                        '<Relationship Id="rIdVBA1" Type="http://schemas.microsoft.com/office/2006/relationships/vbaProject" Target="vbaProject.bin"/></Relationships>')
    files["xl/_rels/workbook.xml.rels"] = rels.encode()
    files["xl/vbaProject.bin"] = open(vba_bin_path, "rb").read()
    order = ["[Content_Types].xml"] + [k for k in files if k != "[Content_Types].xml"]
    with zipfile.ZipFile(out_path, "w", zipfile.ZIP_DEFLATED) as z:
        for k in order:
            z.writestr(k, files[k])
    return out_path
