"""v1.2 - sua giao dien file mau (khong dong vao macro).

python3 xml_v12.py <file_goc.xlsm> <file_ra.xlsm>
- Sheet "." : bo nut xam (form control), them 2 nut bo goc: TAO FILE MOI, IN GIAY NGUON
- Them sheet "Giay Nguon" (codeName Sheet2): to in A4 doc, nhap thang vao, tu tinh ngay + tong
"""
import re, sys, zipfile

SRC, OUT = sys.argv[1], sys.argv[2]
MK_HASH = "C84B"          # cung ma khoa nhu sheet "." (lay tu file goc)
TEN_SHEET2 = "Giấy Nguồn"


def esc(s):
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace('"', "&quot;")


# ---------------- Nut bo goc (DrawingML) ----------------
def nut(id_, ten, macro, dong1, dong2, mau, c1, r1, c2, r2, co1=2600, co2=1300):
    p2 = ""
    if dong2:
        p2 = ('<a:p><a:pPr algn="ctr"/><a:r><a:rPr lang="vi-VN" sz="%d" b="0">'
              '<a:solidFill><a:srgbClr val="FFFFFF"/></a:solidFill>'
              '<a:latin typeface="Arial"/><a:cs typeface="Arial"/></a:rPr><a:t>%s</a:t></a:r></a:p>') % (co2, esc(dong2))
    return (
        '<xdr:twoCellAnchor editAs="absolute">'
        '<xdr:from><xdr:col>%d</xdr:col><xdr:colOff>0</xdr:colOff><xdr:row>%d</xdr:row><xdr:rowOff>0</xdr:rowOff></xdr:from>'
        '<xdr:to><xdr:col>%d</xdr:col><xdr:colOff>0</xdr:colOff><xdr:row>%d</xdr:row><xdr:rowOff>0</xdr:rowOff></xdr:to>'
        '<xdr:sp macro="%s" textlink=""><xdr:nvSpPr><xdr:cNvPr id="%d" name="%s"/><xdr:cNvSpPr/></xdr:nvSpPr>'
        '<xdr:spPr><a:prstGeom prst="roundRect"><a:avLst><a:gd name="adj" fmla="val 18000"/></a:avLst></a:prstGeom>'
        '<a:solidFill><a:srgbClr val="%s"/></a:solidFill><a:ln w="19050"><a:solidFill><a:srgbClr val="FFFFFF"/></a:solidFill></a:ln>'
        '<a:effectLst><a:outerShdw blurRad="63500" dist="38100" dir="2700000" algn="tl" rotWithShape="0">'
        '<a:prstClr val="black"><a:alpha val="45000"/></a:prstClr></a:outerShdw></a:effectLst></xdr:spPr>'
        '<xdr:txBody><a:bodyPr vertOverflow="clip" horzOverflow="clip" wrap="square" lIns="45720" rIns="45720" rtlCol="0" anchor="ctr"/>'
        '<a:lstStyle/><a:p><a:pPr algn="ctr"/><a:r><a:rPr lang="vi-VN" sz="%d" b="1">'
        '<a:solidFill><a:srgbClr val="FFFFFF"/></a:solidFill><a:latin typeface="Arial"/><a:cs typeface="Arial"/></a:rPr>'
        '<a:t>%s</a:t></a:r></a:p>%s</xdr:txBody></xdr:sp><xdr:clientData fPrintsWithSheet="0"/></xdr:twoCellAnchor>'
    ) % (c1, r1, c2, r2, macro, id_, ten, mau, co1, esc(dong1), p2)


def wsdr(body):
    return ('<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
            '<xdr:wsDr xmlns:xdr="http://schemas.openxmlformats.org/drawingml/2006/spreadsheetDrawing" '
            'xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main">' + body + '</xdr:wsDr>')


DRAWING1 = wsdr(
    nut(2, "btnTaoFile", "[0]!Module5.NapNgayHienTai", "TẠO FILE MỚI", "Chọn loại heo - tạo file ngày mới",
        "1565C0", 27, 0, 34, 7) +
    nut(3, "btnGiayNguon", "[0]!Module6.MoGiayNguon", "IN GIẤY NGUỒN", "Vòng nguồn quét ngày N+2",
        "E65100", 27, 8, 34, 15))

DRAWING2 = wsdr(
    nut(2, "btnIn", "[0]!Module6.InGiayNguon", "IN", "Xem trước rồi in A4", "2E7D32", 5, 2, 9, 6, 3200, 1300) +
    nut(3, "btnXoa", "[0]!Module6.XoaGiayNguon", "XÓA SỐ LIỆU", "Xóa tên nguồn + số que", "C62828", 5, 7, 9, 10, 2000, 1200) +
    nut(4, "btnQuayLai", "[0]!Module6.QuayLaiPhieu", "QUAY LẠI PHIẾU", "", "455A64", 5, 11, 9, 14, 2000))


# ---------------- Kieu chu (them vao styles.xml) ----------------
def them_styles(s):
    def count_add(tag, items):
        m = re.search(r'<%s count="(\d+)"' % tag, s)
        start = int(m.group(1))
        return start

    fonts = [
        '<font><b/><sz val="13"/><color rgb="FF000000"/><name val="Times New Roman"/><family val="1"/></font>',   # 0 cong ty
        '<font><b/><sz val="32"/><color rgb="FF1F4E79"/><name val="Times New Roman"/><family val="1"/></font>',   # 1 GIAY NGUON
        '<font><b/><sz val="20"/><color rgb="FF000000"/><name val="Times New Roman"/><family val="1"/></font>',   # 2 vong nguon
        '<font><b/><sz val="34"/><color rgb="FFC00000"/><name val="Times New Roman"/><family val="1"/></font>',   # 3 ngay
        '<font><b/><sz val="18"/><color rgb="FFFFFFFF"/><name val="Times New Roman"/><family val="1"/></font>',   # 4 tieu de bang
        '<font><sz val="22"/><color rgb="FF000000"/><name val="Times New Roman"/><family val="1"/></font>',       # 5 ten nguon
        '<font><b/><sz val="22"/><color rgb="FF000000"/><name val="Times New Roman"/><family val="1"/></font>',   # 6 so
        '<font><b/><sz val="26"/><color rgb="FF000000"/><name val="Times New Roman"/><family val="1"/></font>',   # 7 TONG
        '<font><b/><sz val="32"/><color rgb="FFC00000"/><name val="Times New Roman"/><family val="1"/></font>',   # 8 so tong
        '<font><b/><sz val="15"/><color rgb="FF000000"/><name val="Times New Roman"/><family val="1"/></font>',   # 9 nguoi lap
        '<font><i/><sz val="13"/><color rgb="FF000000"/><name val="Times New Roman"/><family val="1"/></font>',   # 10 ky ten
    ]
    fills = [
        '<fill><patternFill patternType="solid"><fgColor rgb="FF1F4E79"/><bgColor indexed="64"/></patternFill></fill>',  # 0 xanh dam
        '<fill><patternFill patternType="solid"><fgColor rgb="FFFFF2CC"/><bgColor indexed="64"/></patternFill></fill>',  # 1 vang nhat
        '<fill><patternFill patternType="solid"><fgColor rgb="FFE65100"/><bgColor indexed="64"/></patternFill></fill>',  # 2 cam
    ]
    borders = [
        '<border><left style="thin"><color auto="1"/></left><right style="thin"><color auto="1"/></right>'
        '<top style="thin"><color auto="1"/></top><bottom style="thin"><color auto="1"/></bottom><diagonal/></border>',
        '<border><left style="medium"><color auto="1"/></left><right style="medium"><color auto="1"/></right>'
        '<top style="medium"><color auto="1"/></top><bottom style="medium"><color auto="1"/></bottom><diagonal/></border>',
    ]
    f0 = int(re.search(r'<fonts count="(\d+)"', s).group(1))
    p0 = int(re.search(r'<fills count="(\d+)"', s).group(1))
    b0 = int(re.search(r'<borders count="(\d+)"', s).group(1))
    x0 = int(re.search(r'<cellXfs count="(\d+)"', s).group(1))

    def xf(font, fill=None, border=None, h="center", numfmt=0, unlocked=False, indent=0, wrap=False):
        a = '<xf numFmtId="%d" fontId="%d" fillId="%d" borderId="%d" xfId="0" applyNumberFormat="1" applyFont="1" ' \
            'applyFill="1" applyBorder="1" applyAlignment="1" applyProtection="1">' % (
                numfmt, f0 + font, 0 if fill is None else p0 + fill, 0 if border is None else b0 + border)
        a += '<alignment horizontal="%s" vertical="center"%s%s/>' % (
            h, ' indent="%d"' % indent if indent else "", ' wrapText="1"' if wrap else "")
        a += '<protection locked="%d"/></xf>' % (0 if unlocked else 1)
        return a

    xfs = {
        "congty": xf(0), "tieude": xf(1), "vong": xf(2), "ngay": xf(3, numfmt=164),
        "head": xf(4, fill=0, border=1, wrap=True), "headdp": xf(4, fill=2, border=1, wrap=True),
        "stt": xf(6, border=0), "ten": xf(5, border=0, h="left", unlocked=True, indent=1),
        "que": xf(6, border=0, numfmt=3, unlocked=True),
        "tonglb": xf(7, fill=1, border=1), "tong": xf(8, fill=1, border=1, numfmt=165),
        "nguoilap": xf(9), "kyten": xf(10),
    }
    idx = {k: x0 + i for i, k in enumerate(xfs)}

    s = re.sub(r'<fonts count="\d+"', '<fonts count="%d"' % (f0 + len(fonts)), s)
    s = s.replace("</fonts>", "".join(fonts) + "</fonts>")
    s = re.sub(r'<fills count="\d+"', '<fills count="%d"' % (p0 + len(fills)), s)
    s = s.replace("</fills>", "".join(fills) + "</fills>")
    s = re.sub(r'<borders count="\d+"', '<borders count="%d"' % (b0 + len(borders)), s)
    s = s.replace("</borders>", "".join(borders) + "</borders>")
    s = re.sub(r'<cellXfs count="\d+"', '<cellXfs count="%d"' % (x0 + len(xfs)), s)
    s = s.replace("</cellXfs>", "".join(xfs.values()) + "</cellXfs>")
    assert "<numFmts" not in s
    nf = ('<numFmts count="2"><numFmt numFmtId="164" formatCode="dd/mm/yyyy"/>'
          '<numFmt numFmtId="165" formatCode="#,##0&quot; que&quot;"/></numFmts>')
    s = s.replace("<fonts ", nf + "<fonts ", 1)
    return s, idx


# ---------------- Sheet Giay Nguon ----------------
def sheet2(st):
    J = "'.'!$J$1"
    d = 'VALUE(MID(%s,SEARCH("Rạng",%s)+5,2))' % (J, J)
    m = 'VALUE(MID(%s,SEARCH("Tháng",%s)+6,2))' % (J, J)
    y = 'VALUE(MID(%s,SEARCH("năm",%s)+4,4))' % (J, J)
    f_ngay = 'IFERROR(IF(%s<1,TODAY()+2,DATE(%s,%s,%s)+1),TODAY()+2)' % (d, y, m, d)

    rows = {}   # r -> (ht, [cells])

    def txt(ref, s, k):
        return '<c r="%s" s="%d" t="inlineStr"><is><t>%s</t></is></c>' % (ref, st[k], esc(s))

    def emp(ref, k):
        return '<c r="%s" s="%d"/>' % (ref, st[k])

    def fml(ref, f, k):
        return '<c r="%s" s="%d"><f>%s</f></c>' % (ref, st[k], esc(f))

    def num(ref, v, k):
        return '<c r="%s" s="%d"><v>%s</v></c>' % (ref, st[k], v)

    rows[1] = (20, [txt("B1", "VIỆT NAM KỸ NGHỆ SÚC SẢN - KHO VẬN", "congty"), emp("C1", "congty"), emp("D1", "congty")])
    rows[2] = (8, [])
    rows[3] = (46, [txt("B3", "GIẤY NGUỒN", "tieude"), emp("C3", "tieude"), emp("D3", "tieude")])
    rows[4] = (30, [txt("B4", "VÒNG NGUỒN QUÉT NGÀY (N+2)", "vong"), emp("C4", "vong"), emp("D4", "vong")])
    rows[5] = (48, [fml("B5", f_ngay, "ngay"), emp("C5", "ngay"), emp("D5", "ngay")])
    rows[6] = (10, [])
    rows[7] = (34, [txt("B7", "STT", "head"), txt("C7", "NGUỒN ƯU TIÊN", "head"), txt("D7", "SỐ QUE", "head")])
    for i in range(10):
        r = 8 + i
        rows[r] = (34, [num("B%d" % r, i + 1, "stt"), emp("C%d" % r, "ten"), emp("D%d" % r, "que")])
    rows[18] = (14, [])
    rows[19] = (34, [txt("B19", "STT", "headdp"), txt("C19", "NGUỒN DỰ PHÒNG", "headdp"), txt("D19", "SỐ QUE", "headdp")])
    for i in range(10):
        r = 20 + i
        rows[r] = (34, [num("B%d" % r, i + 1, "stt"), emp("C%d" % r, "ten"), emp("D%d" % r, "que")])
    rows[30] = (14, [])
    rows[31] = (46, [txt("B31", "TỔNG NGUỒN", "tonglb"), emp("C31", "tonglb"), fml("D31", "SUM(D8:D17,D20:D29)", "tong")])
    rows[32] = (16, [])
    rows[33] = (22, [txt("D33", "NGƯỜI LẬP", "nguoilap")])
    rows[34] = (18, [txt("D34", "(Ký, ghi họ tên)", "kyten")])
    rows[35] = (60, [])

    sd = "".join('<row r="%d" ht="%s" customHeight="1">%s</row>' % (r, ht, "".join(c)) for r, (ht, c) in sorted(rows.items()))
    merges = ["B1:D1", "B3:D3", "B4:D4", "B5:D5", "B31:C31"]
    return (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
        '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
        'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
        '<sheetPr codeName="Sheet2"><tabColor rgb="FFE65100"/><pageSetUpPr fitToPage="1"/></sheetPr>'
        '<dimension ref="B1:D35"/>'
        '<sheetViews><sheetView showGridLines="0" zoomScale="70" zoomScaleNormal="70" workbookViewId="0">'
        '<selection activeCell="C8" sqref="C8"/></sheetView></sheetViews>'
        '<sheetFormatPr defaultRowHeight="15"/>'
        '<cols><col min="1" max="1" width="2.5" customWidth="1"/><col min="2" max="2" width="10" customWidth="1"/>'
        '<col min="3" max="3" width="58" customWidth="1"/><col min="4" max="4" width="24" customWidth="1"/>'
        '<col min="5" max="5" width="4" customWidth="1"/></cols>'
        '<sheetData>' + sd + '</sheetData>'
        '<sheetProtection password="%s" sheet="1" objects="1" scenarios="1"/>' % MK_HASH +
        '<mergeCells count="%d">%s</mergeCells>' % (len(merges), "".join('<mergeCell ref="%s"/>' % x for x in merges)) +
        '<dataValidations count="1"><dataValidation type="whole" operator="between" allowBlank="1" showErrorMessage="1" '
        'errorTitle="%s" error="%s" sqref="D8:D17 D20:D29"><formula1>0</formula1><formula2>100000</formula2>'
        '</dataValidation></dataValidations>' % (esc("CHỈ NHẬP SỐ"), esc("Số que phải là số nguyên (0, 1, 2, ...)")) +
        '<printOptions horizontalCentered="1"/>'
        '<pageMargins left="0.4" right="0.4" top="0.4" bottom="0.4" header="0.2" footer="0.2"/>'
        '<pageSetup paperSize="9" orientation="portrait" fitToWidth="1" fitToHeight="1"/>'
        '<drawing r:id="rId1"/>'
        '</worksheet>')


def main():
    zin = zipfile.ZipFile(SRC)
    files = {n: zin.read(n) for n in zin.namelist()}
    infos = {i.filename: i for i in zin.infolist()}

    # --- sheet "." : bo form control + legacy drawing ---
    s1 = files["xl/worksheets/sheet1.xml"].decode("utf-8")
    s1, n = re.subn(r'<mc:AlternateContent xmlns:mc="[^"]*"><mc:Choice Requires="x14"><controls>.*?</controls></mc:Choice></mc:AlternateContent>', "", s1, flags=re.S)
    assert n == 1, "khong thay nut cu"
    s1, n = re.subn(r'<legacyDrawing r:id="rId3"/>', "", s1)
    assert n == 1
    files["xl/worksheets/sheet1.xml"] = s1.encode("utf-8")
    r1 = files["xl/worksheets/_rels/sheet1.xml.rels"].decode()
    r1 = re.sub(r'<Relationship Id="rId3"[^>]*/>', "", r1)
    r1 = re.sub(r'<Relationship Id="rId4"[^>]*/>', "", r1)
    files["xl/worksheets/_rels/sheet1.xml.rels"] = r1.encode()
    del files["xl/ctrlProps/ctrlProp1.xml"]
    del files["xl/drawings/vmlDrawing1.vml"]
    files["xl/drawings/drawing1.xml"] = DRAWING1.encode("utf-8")

    # --- styles + sheet2 ---
    stl, st = them_styles(files["xl/styles.xml"].decode("utf-8"))
    files["xl/styles.xml"] = stl.encode("utf-8")
    files["xl/worksheets/sheet2.xml"] = sheet2(st).encode("utf-8")
    files["xl/worksheets/_rels/sheet2.xml.rels"] = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/drawing" '
        'Target="../drawings/drawing2.xml"/></Relationships>').encode()
    files["xl/drawings/drawing2.xml"] = DRAWING2.encode("utf-8")

    # --- workbook ---
    wb = files["xl/workbook.xml"].decode("utf-8")
    wb = wb.replace('<sheet name="." sheetId="1" r:id="rId1"/>',
                    '<sheet name="." sheetId="1" r:id="rId1"/><sheet name="%s" sheetId="2" r:id="rId7"/>' % TEN_SHEET2)
    wb = wb.replace("</definedNames>",
                    '<definedName name="_xlnm.Print_Area" localSheetId="1">\'%s\'!$B$1:$D$35</definedName></definedNames>' % TEN_SHEET2)
    assert "rId7" in wb and "localSheetId=\"1\"" in wb
    files["xl/workbook.xml"] = wb.encode("utf-8")
    wr = files["xl/_rels/workbook.xml.rels"].decode()
    assert "rId7" not in wr
    wr = wr.replace("</Relationships>",
                    '<Relationship Id="rId7" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" '
                    'Target="worksheets/sheet2.xml"/></Relationships>')
    files["xl/_rels/workbook.xml.rels"] = wr.encode()

    # --- content types ---
    ct = files["[Content_Types].xml"].decode()
    ct = ct.replace('<Override PartName="/xl/ctrlProps/ctrlProp1.xml" ContentType="application/vnd.ms-excel.controlproperties+xml"/>', "")
    ct = ct.replace('<Default Extension="vml" ContentType="application/vnd.openxmlformats-officedocument.vmlDrawing"/>', "")
    ct = ct.replace("</Types>",
                    '<Override PartName="/xl/worksheets/sheet2.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
                    '<Override PartName="/xl/drawings/drawing2.xml" ContentType="application/vnd.openxmlformats-officedocument.drawing+xml"/></Types>')
    files["[Content_Types].xml"] = ct.encode()

    # --- app.xml (danh sach sheet) ---
    ap = files["docProps/app.xml"].decode("utf-8")
    ap = ap.replace("<vt:i4>1</vt:i4></vt:variant><vt:variant><vt:lpstr>Named Ranges</vt:lpstr></vt:variant><vt:variant><vt:i4>1</vt:i4>",
                    "<vt:i4>2</vt:i4></vt:variant><vt:variant><vt:lpstr>Named Ranges</vt:lpstr></vt:variant><vt:variant><vt:i4>2</vt:i4>")
    ap = ap.replace('<vt:vector size="2" baseType="lpstr"><vt:lpstr>.</vt:lpstr><vt:lpstr>\'.\'!Print_Area</vt:lpstr></vt:vector>',
                    '<vt:vector size="4" baseType="lpstr"><vt:lpstr>.</vt:lpstr><vt:lpstr>%s</vt:lpstr>'
                    '<vt:lpstr>\'.\'!Print_Area</vt:lpstr><vt:lpstr>\'%s\'!Print_Area</vt:lpstr></vt:vector>' % (TEN_SHEET2, TEN_SHEET2))
    files["docProps/app.xml"] = ap.encode("utf-8")

    # --- ghi ra (giu thu tu cu, phan moi o cuoi) ---
    order = [n for n in zin.namelist() if n in files] + [n for n in files if n not in zin.namelist()]
    with zipfile.ZipFile(OUT, "w", zipfile.ZIP_DEFLATED) as z:
        for n in order:
            if n in infos:
                z.writestr(infos[n], files[n])
            else:
                z.writestr(n, files[n])
    print("Da tao:", OUT)


if __name__ == "__main__":
    main()
