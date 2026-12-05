"""v1.4 - giao dien file mau (v1.3 + ngay to o nua duoi to in).

python3 xml_v13.py <file_goc_v1.0.xlsm> <file_ra.xlsm>
- Sheet "." : bo nut xam; 2 nut TAO FILE MOI / IN GIAY NGUON (cot AB-AH)
- Form Giay Nguon nam DUOI phieu (dong 61-112, an san), nut IN NGAY / XOA / DONG / SUA NGAY
- Sheet "Giay Nguon" = to in, AN HAN (veryHidden), macro do so lieu vao roi in
- Mat khau sheet + cau truc file: tots
"""
import re, sys, zipfile

SRC, OUT = sys.argv[1], sys.argv[2]
TEN2 = "Giấy Nguồn"


def hash_mk(pw):
    x = 0
    for c in reversed(pw):
        x = ((x >> 14) & 1) | ((x << 1) & 0x7FFF)
        x ^= ord(c)
    x = ((x >> 14) & 1) | ((x << 1) & 0x7FFF)
    x ^= len(pw)
    x ^= 0xCE4B
    return "%04X" % x


MK = hash_mk("tots")          # CB8B


def esc(s):
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace('"', "&quot;")


# ---------------- Nut bo goc ----------------
def nut(id_, ten, macro, dong1, dong2, mau, c1, r1, c2, r2, co1=2600, co2=1300,
        absolute=True, an=False, off=(0, 0, 0, 0)):
    p2 = ""
    if dong2:
        p2 = ('<a:p><a:pPr algn="ctr"/><a:r><a:rPr lang="vi-VN" sz="%d" b="0">'
              '<a:solidFill><a:srgbClr val="FFFFFF"/></a:solidFill>'
              '<a:latin typeface="Arial"/><a:cs typeface="Arial"/></a:rPr><a:t>%s</a:t></a:r></a:p>') % (co2, esc(dong2))
    return (
        '<xdr:twoCellAnchor%s>'
        '<xdr:from><xdr:col>%d</xdr:col><xdr:colOff>%d</xdr:colOff><xdr:row>%d</xdr:row><xdr:rowOff>%d</xdr:rowOff></xdr:from>'
        '<xdr:to><xdr:col>%d</xdr:col><xdr:colOff>%d</xdr:colOff><xdr:row>%d</xdr:row><xdr:rowOff>%d</xdr:rowOff></xdr:to>'
        '<xdr:sp macro="%s" textlink=""><xdr:nvSpPr><xdr:cNvPr id="%d" name="%s"%s/><xdr:cNvSpPr/></xdr:nvSpPr>'
        '<xdr:spPr><a:prstGeom prst="roundRect"><a:avLst><a:gd name="adj" fmla="val 18000"/></a:avLst></a:prstGeom>'
        '<a:solidFill><a:srgbClr val="%s"/></a:solidFill><a:ln w="19050"><a:solidFill><a:srgbClr val="FFFFFF"/></a:solidFill></a:ln>'
        '<a:effectLst><a:outerShdw blurRad="63500" dist="38100" dir="2700000" algn="tl" rotWithShape="0">'
        '<a:prstClr val="black"><a:alpha val="45000"/></a:prstClr></a:outerShdw></a:effectLst></xdr:spPr>'
        '<xdr:txBody><a:bodyPr vertOverflow="clip" horzOverflow="clip" wrap="square" lIns="45720" tIns="0" rIns="45720" bIns="0" rtlCol="0" anchor="ctr"/>'
        '<a:lstStyle/><a:p><a:pPr algn="ctr"/><a:r><a:rPr lang="vi-VN" sz="%d" b="1">'
        '<a:solidFill><a:srgbClr val="FFFFFF"/></a:solidFill><a:latin typeface="Arial"/><a:cs typeface="Arial"/></a:rPr>'
        '<a:t>%s</a:t></a:r></a:p>%s</xdr:txBody></xdr:sp><xdr:clientData fPrintsWithSheet="0"/></xdr:twoCellAnchor>'
    ) % (' editAs="absolute"' if absolute else "",
         c1, off[0], r1, off[1], c2, off[2], r2, off[3],
         macro, id_, ten, ' hidden="1"' if an else "", mau, co1, esc(dong1), p2)


def wsdr(body):
    return ('<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
            '<xdr:wsDr xmlns:xdr="http://schemas.openxmlformats.org/drawingml/2006/spreadsheetDrawing" '
            'xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main">' + body + '</xdr:wsDr>')


G = (70000, 45000, -70000, -45000)   # khoang ho quanh nut trong form (EMU)


def gap(o):
    # colOff/rowOff khong duoc am: dung o cot/dong truoc voi offset lon
    return o


DRAWING1 = wsdr(
    nut(2, "btnTaoFile", "[0]!Module5.NapNgayHienTai", "TẠO FILE MỚI", "Chọn loại heo - tạo file ngày mới",
        "1565C0", 27, 0, 34, 7) +
    nut(3, "btnGiayNguon", "[0]!Module6.MoGiayNguon", "IN GIẤY NGUỒN", "Vòng nguồn quét ngày N+2",
        "E65100", 27, 8, 34, 15) +
    # nut trong form (an san, an/hien cung form). Dong 0-based: 62 = dong 63 Excel
    nut(4, "frm_SuaNgay", "[0]!Module6.SuaNgay", "SỬA NGÀY", "", "1565C0", 10, 62, 13, 63, 1400, absolute=False, an=True,
        off=(60000, 40000, 0, 0)) +
    nut(5, "frm_InNgay", "[0]!Module6.InNgay", "IN NGAY", "", "2E7D32", 1, 110, 5, 111, 1800, absolute=False, an=True,
        off=(0, 30000, 0, 0)) +
    nut(6, "frm_Xoa", "[0]!Module6.XoaGiayNguon", "XÓA", "", "C62828", 5, 110, 9, 111, 1800, absolute=False, an=True,
        off=(80000, 30000, 0, 0)) +
    nut(7, "frm_Dong", "[0]!Module6.DongGiayNguon", "ĐÓNG", "", "607D8B", 9, 110, 13, 111, 1800, absolute=False, an=True,
        off=(80000, 30000, 0, 0)))


# ---------------- Styles ----------------
def them_styles(s):
    A = '<name val="Arial"/><family val="2"/>'
    T = '<name val="Times New Roman"/><family val="1"/>'

    def F(sz, color="FF000000", b=False, i=False, face=A):
        return '<font>%s%s<sz val="%s"/><color rgb="%s"/>%s</font>' % ("<b/>" if b else "", "<i/>" if i else "", sz, color, face)

    fonts = {
        "f_title": F(18, "FFFFFFFF", b=True), "f_lbl": F(13, b=True), "f_date": F(16, "FFC00000", b=True),
        "f_dasua": F(11, "FFE65100", b=True, i=True), "f_hdr": F(12, "FFFFFFFF", b=True), "f_stt": F(12, b=True),
        "f_ten": F(13), "f_que": F(13, b=True), "f_gc": F(12), "f_tonglb": F(16, b=True), "f_tong": F(18, "FFC00000", b=True),
        "p_title": F(24, b=True, face=T), "p_date": F(36, b=True, face=T), "p_grp": F(18, b=True, face=T),
        "p_hdr": F(16, b=True, face=T), "p_stt": F(18, b=True, face=T), "p_ten": F(18, face=T), "p_que": F(18, b=True, face=T),
        "p_gc": F(15, face=T), "p_tonglb": F(24, b=True, face=T), "p_tong": F(26, b=True, face=T),
        "p_ngaylb": F(20, b=True, face=T), "p_ngayto": F(160, b=True, face=T),
    }

    def P(rgb):
        return '<fill><patternFill patternType="solid"><fgColor rgb="FF%s"/><bgColor indexed="64"/></patternFill></fill>' % rgb

    fills = {"xanh": P("1F4E79"), "cam": P("E65100"), "xam": P("F2F2F2"), "vang": P("FFF8D6"), "vangtong": P("FFF2CC"),
             "xamin": P("D9D9D9"), "trang": P("FFFFFF")}

    def B(st):
        return ('<border><left style="%s"><color auto="1"/></left><right style="%s"><color auto="1"/></right>'
                '<top style="%s"><color auto="1"/></top><bottom style="%s"><color auto="1"/></bottom><diagonal/></border>') % ((st,) * 4)

    borders = {"thin": B("thin"), "medium": B("medium")}

    f0 = int(re.search(r'<fonts count="(\d+)"', s).group(1))
    p0 = int(re.search(r'<fills count="(\d+)"', s).group(1))
    b0 = int(re.search(r'<borders count="(\d+)"', s).group(1))
    x0 = int(re.search(r'<cellXfs count="(\d+)"', s).group(1))
    fi = {k: f0 + i for i, k in enumerate(fonts)}
    pi = {k: p0 + i for i, k in enumerate(fills)}
    bi = {k: b0 + i for i, k in enumerate(borders)}

    def X(font, fill=None, border=None, h="center", nf=0, unlocked=False, indent=0, wrap=False):
        return ('<xf numFmtId="%d" fontId="%d" fillId="%d" borderId="%d" xfId="0" applyNumberFormat="1" applyFont="1" '
                'applyFill="1" applyBorder="1" applyAlignment="1" applyProtection="1">'
                '<alignment horizontal="%s" vertical="center"%s%s/><protection locked="%d"/></xf>') % (
            nf, fi[font], pi[fill] if fill else 0, bi[border] if border else 0, h,
            ' indent="%d"' % indent if indent else "", ' wrapText="1"' if wrap else "", 0 if unlocked else 1)

    xfs = {
        "title": X("f_title", "xanh"), "lbl": X("f_lbl", h="right"),
        "date": X("f_date", "trang", "thin", nf=164), "dasua": X("f_dasua", h="left"),
        "hdr_ut": X("f_hdr", "xanh", "thin"), "hdr_dp": X("f_hdr", "cam", "thin"),
        "stt": X("f_stt", "xam", "thin"), "ten": X("f_ten", "vang", "thin", h="left", unlocked=True, indent=1),
        "que": X("f_que", "vang", "thin", nf=3, unlocked=True), "gc": X("f_gc", "vang", "thin", h="left", unlocked=True, indent=1),
        "tonglb": X("f_tonglb", "vangtong", "medium", h="left", indent=1), "tong": X("f_tong", "vangtong", "medium", nf=165),
        "p_title": X("p_title"), "p_date": X("p_date", nf=164), "p_grp": X("p_grp", h="left"),
        "p_hdr": X("p_hdr", "xamin", "medium", wrap=True), "p_stt": X("p_stt", None, "thin"),
        "p_ten": X("p_ten", None, "thin", h="left", indent=1), "p_que": X("p_que", None, "thin", nf=3),
        "p_gc": X("p_gc", None, "thin", h="left", indent=1, wrap=True),
        "p_tonglb": X("p_tonglb", None, "medium"), "p_tong": X("p_tong", None, "medium", nf=165),
        "p_ngayan": X("p_gc", nf=164),
        "p_ngaylb": X("p_ngaylb"), "p_ngayto": X("p_ngayto", nf=166),
    }
    idx = {k: x0 + i for i, k in enumerate(xfs)}

    for tag, d in (("fonts", fonts), ("fills", fills), ("borders", borders), ("cellXfs", xfs)):
        n = int(re.search(r'<%s count="(\d+)"' % tag, s).group(1))
        s = re.sub(r'<%s count="\d+"' % tag, '<%s count="%d"' % (tag, n + len(d)), s)
        s = s.replace("</%s>" % tag, "".join(d.values()) + "</%s>" % tag)
    assert "<numFmts" not in s
    s = s.replace("<fonts ", '<numFmts count="3"><numFmt numFmtId="164" formatCode="dd/mm/yyyy"/><numFmt numFmtId="166" formatCode="dd/mm"/>'
                             '<numFmt numFmtId="165" formatCode="#,##0&quot; que&quot;"/></numFmts><fonts ', 1)
    return s, idx


# ---------------- O (cell) helpers ----------------
def cols_range(a, b):
    def n(c):
        return ord(c) - 64
    return [chr(64 + i) for i in range(n(a), n(b) + 1)]


class Rows:
    def __init__(self, st):
        self.st = st
        self.rows = {}
        self.merges = []

    def row(self, r, ht, hidden=False):
        self.rows.setdefault(r, [ht, hidden, []])

    def put(self, ref, k, txt=None, f=None, v=None):
        r = int(re.sub("[A-Z]", "", ref))
        cells = self.rows[r][2]
        if txt is not None:
            cells.append('<c r="%s" s="%d" t="inlineStr"><is><t>%s</t></is></c>' % (ref, self.st[k], esc(txt)))
        elif f is not None:
            cells.append('<c r="%s" s="%d"><f>%s</f></c>' % (ref, self.st[k], esc(f)))
        elif v is not None:
            cells.append('<c r="%s" s="%d"><v>%s</v></c>' % (ref, self.st[k], v))
        else:
            cells.append('<c r="%s" s="%d"/>' % (ref, self.st[k]))

    def block(self, r, c1, c2, k, **kw):
        """O gop c1..c2 o dong r; noi dung o o dau."""
        cs = cols_range(c1, c2)
        self.put("%s%d" % (cs[0], r), k, **kw)
        for c in cs[1:]:
            self.put("%s%d" % (c, r), k)
        if len(cs) > 1:
            self.merges.append("%s%d:%s%d" % (c1, r, c2, r))

    def xml(self, extra_attr=""):
        out = []
        for r in sorted(self.rows):
            ht, hid, cells = self.rows[r]
            out.append('<row r="%d" ht="%s" customHeight="1"%s%s>%s</row>' % (
                r, ht, ' hidden="1"' if hid else "", extra_attr, "".join(cells)))
        return "".join(out)


# ---------------- Form tren sheet "." (dong 61-112, an san) ----------------
UT1, UT2, DP1, DP2 = 66, 85, 88, 107


def form_rows(st):
    R = Rows(st)
    J = "'%s'!" % TEN2
    R.row(61, 12, True)
    R.row(62, 36, True); R.block(62, "B", "M", "title", txt="GIẤY NGUỒN")
    R.row(63, 32, True)
    R.block(63, "B", "F", "lbl", txt="NGÀY QUÉT (N+2):  ")
    R.block(63, "G", "H", "date", f='IF(%s$H$2<>"",%s$H$2,%s$G$2)' % (J, J, J))
    R.block(63, "I", "J", "dasua", f='IF(%s$H$2<>"","(đã sửa)","")' % J)
    R.row(64, 8, True)
    for (h, r1, r2, ten, k) in ((65, UT1, UT2, "NGUỒN ƯU TIÊN", "hdr_ut"), (87, DP1, DP2, "NGUỒN DỰ PHÒNG", "hdr_dp")):
        R.row(h, 26, True)
        R.put("B%d" % h, k, txt="STT")
        R.block(h, "C", "F", k, txt=ten)
        R.block(h, "G", "H", k, txt="SỐ QUE")
        R.block(h, "I", "M", k, txt="GHI CHÚ")
        for i, r in enumerate(range(r1, r2 + 1)):
            R.row(r, 26, True)
            R.put("B%d" % r, "stt", v=i + 1)
            R.block(r, "C", "F", "ten")
            R.block(r, "G", "H", "que")
            R.block(r, "I", "M", "gc")
    R.row(86, 10, True)
    R.row(108, 10, True)
    R.row(109, 34, True)
    R.block(109, "B", "F", "tonglb", txt="TỔNG NGUỒN")
    R.block(109, "G", "H", "tong", f="SUM(G%d:G%d,G%d:G%d)" % (UT1, UT2, DP1, DP2))
    R.row(110, 10, True)
    R.row(111, 44, True)
    R.row(112, 12, True)
    return R


# ---------------- Sheet to in (an han) ----------------
def sheet2_xml(st):
    R = Rows(st)
    Jr = "'.'!$J$1"
    d = 'VALUE(MID(%s,SEARCH("Rạng",%s)+5,2))' % (Jr, Jr)
    m = 'VALUE(MID(%s,SEARCH("Tháng",%s)+6,2))' % (Jr, Jr)
    y = 'VALUE(MID(%s,SEARCH("năm",%s)+4,4))' % (Jr, Jr)
    f_n2 = 'IFERROR(IF(%s<1,TODAY()+2,DATE(%s,%s,%s)+1),TODAY()+2)' % (d, y, m, d)

    R.row(1, 36); R.block(1, "B", "E", "p_title", txt="VÒNG NGUỒN QUÉT NGÀY")
    R.row(2, 52); R.block(2, "B", "E", "p_date", f='IF(H2<>"",H2,G2)')
    R.put("G2", "p_ngayan", f=f_n2)          # N+2 tu dong (ngoai vung in)
    R.put("H2", "p_ngayan")                  # ngay sua tay (trong = dung N+2)
    R.row(3, 14)
    for (g, h, r1, r2, ten) in ((4, 5, 6, 25, "NGUỒN ƯU TIÊN"), (27, 28, 29, 48, "NGUỒN DỰ PHÒNG")):
        R.row(g, 30); R.block(g, "B", "E", "p_grp", txt=ten)
        R.row(h, 32)
        for c, t in zip("BCDE", ("STT", "NGUỒN", "SỐ QUE", "GHI CHÚ")):
            R.put("%s%d" % (c, h), "p_hdr", txt=t)
        for r in range(r1, r2 + 1):
            R.row(r, 32)
            R.put("B%d" % r, "p_stt"); R.put("C%d" % r, "p_ten"); R.put("D%d" % r, "p_que"); R.put("E%d" % r, "p_gc")
    R.row(26, 14)
    R.row(49, 20)
    R.row(50, 46)
    R.block(50, "B", "C", "p_tonglb", txt="TỔNG NGUỒN")
    R.block(50, "D", "E", "p_tong", v=0)
    # v1.4: ngay to o nua duoi
    R.row(51, 24)
    R.row(52, 30); R.block(52, "B", "E", "p_ngaylb", txt="NGÀY QUÉT")
    R.row(53, 200); R.block(53, "B", "E", "p_ngayto", f="B2")
    return (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
        '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
        'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
        '<sheetPr codeName="Sheet2"><pageSetUpPr fitToPage="1"/></sheetPr><dimension ref="B1:H53"/>'
        '<sheetViews><sheetView showGridLines="0" workbookViewId="0"/></sheetViews>'
        '<sheetFormatPr defaultRowHeight="15"/>'
        '<cols><col min="1" max="1" width="2" customWidth="1"/><col min="2" max="2" width="8" customWidth="1"/>'
        '<col min="3" max="3" width="42" customWidth="1"/><col min="4" max="4" width="15" customWidth="1"/>'
        '<col min="5" max="5" width="32" customWidth="1"/><col min="7" max="8" width="12" customWidth="1"/></cols>'
        '<sheetData>' + R.xml() + '</sheetData>'
        '<sheetProtection password="%s" sheet="1" objects="1" scenarios="1"/>' % MK +
        '<mergeCells count="%d">%s</mergeCells>' % (len(R.merges), "".join('<mergeCell ref="%s"/>' % x for x in R.merges)) +
        '<printOptions horizontalCentered="1"/>'
        '<pageMargins left="0.4" right="0.4" top="0.5" bottom="0.4" header="0.2" footer="0.2"/>'
        '<pageSetup paperSize="9" orientation="portrait" fitToWidth="1" fitToHeight="1"/>'
        '</worksheet>')


def main():
    zin = zipfile.ZipFile(SRC)
    files = {n: zin.read(n) for n in zin.namelist()}
    infos = {i.filename: i for i in zin.infolist()}

    stl, st = them_styles(files["xl/styles.xml"].decode("utf-8"))
    files["xl/styles.xml"] = stl.encode("utf-8")

    # ----- sheet "." -----
    s1 = files["xl/worksheets/sheet1.xml"].decode("utf-8")
    s1, n = re.subn(r'<mc:AlternateContent xmlns:mc="[^"]*"><mc:Choice Requires="x14"><controls>.*?</controls></mc:Choice></mc:AlternateContent>', "", s1, flags=re.S)
    assert n == 1
    s1, n = re.subn(r'<legacyDrawing r:id="rId3"/>', "", s1); assert n == 1
    # bo cac dong rong cu tu 61 tro di, thay bang form
    s1, n = re.subn(r'<row r="(6[1-9]|[7-9]\d|1\d\d)"[^>]*?(?:/>|>.*?</row>)', "", s1, flags=re.S)
    FR = form_rows(st)
    s1 = s1.replace("</sheetData>", FR.xml() + "</sheetData>")
    s1 = re.sub(r'<dimension ref="[^"]*"/>', '<dimension ref="A1:AD112"/>', s1)
    # mat khau tots
    s1, n = re.subn(r'<sheetProtection password="C84B"', '<sheetProtection password="%s"' % MK, s1); assert n == 1
    # gop o
    m = re.search(r'<mergeCells count="(\d+)">', s1)
    s1 = s1.replace(m.group(0), '<mergeCells count="%d">' % (int(m.group(1)) + len(FR.merges)))
    s1 = s1.replace("</mergeCells>", "".join('<mergeCell ref="%s"/>' % x for x in FR.merges) + "</mergeCells>")
    # kiem tra so que
    m = re.search(r'<dataValidations count="(\d+)">', s1)
    s1 = s1.replace(m.group(0), '<dataValidations count="%d">' % (int(m.group(1)) + 1))
    s1 = s1.replace("</dataValidations>",
                    '<dataValidation type="whole" operator="between" allowBlank="1" showErrorMessage="1" errorTitle="%s" '
                    'error="%s" sqref="G%d:H%d G%d:H%d"><formula1>0</formula1><formula2>100000</formula2></dataValidation>'
                    '</dataValidations>' % (esc("CHỈ NHẬP SỐ"), esc("Số que phải là số nguyên (0, 1, 2, ...)"), UT1, UT2, DP1, DP2))
    files["xl/worksheets/sheet1.xml"] = s1.encode("utf-8")
    r1 = files["xl/worksheets/_rels/sheet1.xml.rels"].decode()
    r1 = re.sub(r'<Relationship Id="rId[34]"[^>]*/>', "", r1)
    files["xl/worksheets/_rels/sheet1.xml.rels"] = r1.encode()
    del files["xl/ctrlProps/ctrlProp1.xml"]
    del files["xl/drawings/vmlDrawing1.vml"]
    files["xl/drawings/drawing1.xml"] = DRAWING1.encode("utf-8")

    # ----- sheet to in -----
    files["xl/worksheets/sheet2.xml"] = sheet2_xml(st).encode("utf-8")

    # ----- workbook -----
    wb = files["xl/workbook.xml"].decode("utf-8")
    wb, n = re.subn(r'<workbookProtection [^>]*/>', '<workbookProtection workbookPassword="%s" lockStructure="1"/>' % MK, wb)
    assert n == 1
    wb = wb.replace('<sheet name="." sheetId="1" r:id="rId1"/>',
                    '<sheet name="." sheetId="1" r:id="rId1"/><sheet name="%s" sheetId="2" state="veryHidden" r:id="rId7"/>' % TEN2)
    wb = wb.replace("</definedNames>",
                    '<definedName name="_xlnm.Print_Area" localSheetId="1">\'%s\'!$B$1:$E$53</definedName></definedNames>' % TEN2)
    assert "rId7" in wb
    files["xl/workbook.xml"] = wb.encode("utf-8")
    wr = files["xl/_rels/workbook.xml.rels"].decode()
    wr = wr.replace("</Relationships>",
                    '<Relationship Id="rId7" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" '
                    'Target="worksheets/sheet2.xml"/></Relationships>')
    files["xl/_rels/workbook.xml.rels"] = wr.encode()
    files["xl/calcChain.xml"] = None   # bo calcChain cu cho Excel tu tinh lai
    wr = files["xl/_rels/workbook.xml.rels"].decode()
    wr = re.sub(r'<Relationship Id="rId5"[^>]*calcChain[^>]*/>', "", wr)
    files["xl/_rels/workbook.xml.rels"] = wr.encode()

    ct = files["[Content_Types].xml"].decode()
    ct = ct.replace('<Override PartName="/xl/ctrlProps/ctrlProp1.xml" ContentType="application/vnd.ms-excel.controlproperties+xml"/>', "")
    ct = ct.replace('<Default Extension="vml" ContentType="application/vnd.openxmlformats-officedocument.vmlDrawing"/>', "")
    ct = ct.replace('<Override PartName="/xl/calcChain.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.calcChain+xml"/>', "")
    ct = ct.replace("</Types>",
                    '<Override PartName="/xl/worksheets/sheet2.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/></Types>')
    files["[Content_Types].xml"] = ct.encode()

    ap = files["docProps/app.xml"].decode("utf-8")
    ap = ap.replace("<vt:i4>1</vt:i4></vt:variant><vt:variant><vt:lpstr>Named Ranges</vt:lpstr></vt:variant><vt:variant><vt:i4>1</vt:i4>",
                    "<vt:i4>2</vt:i4></vt:variant><vt:variant><vt:lpstr>Named Ranges</vt:lpstr></vt:variant><vt:variant><vt:i4>2</vt:i4>")
    ap = ap.replace('<vt:vector size="2" baseType="lpstr"><vt:lpstr>.</vt:lpstr><vt:lpstr>\'.\'!Print_Area</vt:lpstr></vt:vector>',
                    '<vt:vector size="4" baseType="lpstr"><vt:lpstr>.</vt:lpstr><vt:lpstr>%s</vt:lpstr>'
                    '<vt:lpstr>\'.\'!Print_Area</vt:lpstr><vt:lpstr>\'%s\'!Print_Area</vt:lpstr></vt:vector>' % (TEN2, TEN2))
    files["docProps/app.xml"] = ap.encode("utf-8")

    order = [n for n in zin.namelist() if files.get(n) is not None] + \
            [n for n in files if n not in zin.namelist() and files[n] is not None]
    with zipfile.ZipFile(OUT, "w", zipfile.ZIP_DEFLATED) as z:
        for n in order:
            if n in infos:
                z.writestr(infos[n], files[n])
            else:
                z.writestr(n, files[n])
    print("Da tao:", OUT)


if __name__ == "__main__":
    main()
