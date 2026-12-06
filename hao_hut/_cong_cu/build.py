"""Dung file HAO_HUT_TTKD_TUAN_HOA_vX.xlsm tu file goc v1.0 + macro Module1.bas.

Chay:  python3 build.py [--test]
  --test : them module KiemTra + bo mat khau khoa (chi de thu bang LibreOffice, KHONG dua cho Thi)
"""
import os
import re
import shutil
import subprocess
import sys
import time
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
from vba_convert import convert  # noqa: E402

VERSION = "v1.2"
GOC = os.path.join(ROOT, "_backup", "HAO_HUT_TTKD_TUAN_HOA_v1.0_goc.xlsm")
BAS = os.path.join(ROOT, "vba", "Module1.bas")
TEST = "--test" in sys.argv
TMP = os.environ.get("BUILD_TMP", "/tmp/build_hh")
OUT = (os.path.join(TMP, f"HAO_HUT_TEST.xlsm") if TEST
       else os.path.join(ROOT, f"HAO_HUT_TTKD_TUAN_HOA_{VERSION}.xlsm"))

PX = 9525  # EMU tren 1 pixel
NUTS = [
    # (ten, macro, chu, mau)
    ("Nut Them Khach", "NutThemKhach", "THÊM KHÁCH HÀNG", "2E7D32"),
    ("Nut Xoa Khach", "NutXoaKhach", "XÓA KHÁCH HÀNG", "C0392B"),
]
NUT_W, NUT_H, NUT_GAP = 280, 38, 16
# chieu rong cot (pixel) sheet "Thong ke thang": A, B..H, I, J, K..S
COT_PX = [178] + [157] * 7 + [167, 216] + [157] * 9 + [157] * 20
X0 = 520   # nut dau nam sau chu tieu de (A+B+C = 492 px)


def doc(path):
    return open(path, encoding="utf8").read()


def ghi(path, s):
    open(path, "w", encoding="utf8", newline="").write(s)


def sub1(s, a, b, dem=1):
    assert s.count(a) == dem, (a[:80], s.count(a))
    return s.replace(a, b)


def xml_nut(i, ten, macro, chu, mau, x_px):
    col, off = 0, x_px
    while off >= COT_PX[col]:
        off -= COT_PX[col]
        col += 1
    cx, cy = NUT_W * PX, NUT_H * PX
    return (
        f'<xdr:oneCellAnchor><xdr:from><xdr:col>{col}</xdr:col><xdr:colOff>{off*PX}</xdr:colOff>'
        f'<xdr:row>0</xdr:row><xdr:rowOff>{11*PX}</xdr:rowOff></xdr:from><xdr:ext cx="{cx}" cy="{cy}"/>'
        f'<xdr:sp macro="[0]!{macro}" textlink=""><xdr:nvSpPr><xdr:cNvPr id="{i+1}" name="{ten}"/><xdr:cNvSpPr/></xdr:nvSpPr>'
        f'<xdr:spPr><a:xfrm><a:off x="0" y="0"/><a:ext cx="{cx}" cy="{cy}"/></a:xfrm>'
        f'<a:prstGeom prst="roundRect"><a:avLst/></a:prstGeom>'
        f'<a:solidFill><a:srgbClr val="{mau}"/></a:solidFill>'
        f'<a:ln w="19050"><a:solidFill><a:srgbClr val="FFFFFF"/></a:solidFill></a:ln></xdr:spPr>'
        f'<xdr:txBody><a:bodyPr vertOverflow="clip" horzOverflow="clip" wrap="square" lIns="45720" tIns="22860" rIns="45720" bIns="22860" rtlCol="0" anchor="ctr"/>'
        f'<a:lstStyle/><a:p><a:pPr algn="ctr"/><a:r><a:rPr lang="vi-VN" sz="1400" b="1"><a:solidFill><a:srgbClr val="FFFFFF"/></a:solidFill>'
        f'<a:latin typeface="Times New Roman"/><a:cs typeface="Times New Roman"/></a:rPr><a:t>{chu.replace("&", "&amp;")}</a:t></a:r></a:p></xdr:txBody></xdr:sp>'
        f'<xdr:clientData fPrintsWithSheet="0"/></xdr:oneCellAnchor>'
    )


def sua_goi(d):
    """Sua XML cua goi (chua co vbaProject)."""
    W = lambda *p: os.path.join(d, *p)

    # ---------- LOI 1: KIEU ANH!A12 la chu "20/10/2026" -> ngay that ----------
    p = W("xl/worksheets/sheet3.xml")
    s = doc(p)
    s = sub1(s, '<c r="A12" s="35" t="s"><v>74</v></c>', '<c r="A12" s="35"><v>46315</v></c>')

    # ---------- LOI 4: luat to mau thua (VG(N)/TM(N)) o 3 sheet khach ----------
    cf_thua = re.compile(r'<conditionalFormatting sqref="A1 A2:G1048576">.*?</conditionalFormatting>', re.S)
    s, n = cf_thua.subn("", s)
    assert n == 1
    ghi(p, s)

    # ---------- template sheet "MAU" (an) tao tu sheet KIEU ANH, xoa het du lieu ----------
    tp = s
    tp = sub1(tp, '<sheetPr codeName="Sheet3">', '<sheetPr codeName="Sheet5">')
    tp = re.sub(r'<sheetProtection [^>]*/>', '', tp)
    tp = sub1(tp, '<pane ySplit="3" topLeftCell="A10" activePane="bottomLeft" state="frozen"/><selection/>'
                  '<selection pane="bottomLeft" activeCell="I14" sqref="I14"/>',
              '<pane ySplit="3" topLeftCell="A4" activePane="bottomLeft" state="frozen"/><selection/>'
              '<selection pane="bottomLeft" activeCell="A4" sqref="A4"/>')
    tp = sub1(tp, '<c r="A1" s="24" t="s"><v>65</v></c>',
              '<c r="A1" s="24" t="inlineStr"><is><t>TÊN KHÁCH HÀNG</t></is></c>')

    def xoa_nhap(m):                      # A..E hang >= 4: bo gia tri/cong thuc nhap tay
        if int(m.group(2)) < 4:
            return m.group(0)
        return f'<c r="{m.group(1)}{m.group(2)}" s="{m.group(3)}"/>'
    tp = re.sub(r'<c r="([A-E])(\d+)" s="(\d+)"[^>]*?(?:/>|>(?:(?!</c>).)*</c>)', xoa_nhap, tp, flags=re.S)

    def bo_cache(m):                      # o co cong thuc: bo gia tri nho cu
        t = m.group(0)
        if "<f" not in t:
            return t
        t = re.sub(r'<v>[^<]*</v>', '', t)
        t = t.replace(' t="str"', '')
        return t
    tp = re.sub(r'<c r="[A-Z]+\d+"[^>]*[^/>]>(?:(?!</c>).)*</c>', bo_cache, tp, flags=re.S)
    ghi(W("xl/worksheets/sheet5.xml"), tp)
    ghi(W("xl/worksheets/_rels/sheet5.xml.rels"),
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/table" Target="../tables/table4.xml"/>'
        '</Relationships>')
    t3 = doc(W("xl/tables/table3.xml"))
    t4 = sub1(t3, 'id="3" name="Table_NguonMoi" displayName="Table_NguonMoi"',
              'id="4" name="Table_Mau" displayName="Table_Mau"')
    ghi(W("xl/tables/table4.xml"), t4)

    # ---------- LOI 3: Tuan Hoa dong Tong cong den dong 39920 -> dong bo 199809 ----------
    p = W("xl/worksheets/sheet1.xml")
    s = doc(p)
    for c in "BCDF":
        s = sub1(s, f"SUBTOTAL(9,{c}4:{c}39920)", f"SUBTOTAL(9,{c}4:{c}199809)")
    s, n = cf_thua.subn("", s)
    assert n == 1
    ghi(p, s)
    p = W("xl/worksheets/sheet2.xml")
    s = doc(p)
    s, n = cf_thua.subn("", s)
    assert n == 1
    ghi(p, s)

    # ---------- sheet Thong ke thang: nam chuyen B2 -> A3, them 2 nut ----------
    p = W("xl/worksheets/sheet4.xml")
    s = doc(p)
    s = sub1(s, '<c r="B2" s="3"><v>2026</v></c>', '')
    s = sub1(s, '<c r="A3" s="5"/>', '<c r="A3" s="3"><v>2026</v></c>')
    dem = len(re.findall(r'\$B\$2(?!\d)', s))
    assert dem == 432, dem
    s = re.sub(r'\$B\$2(?!\d)', '$A$3', s)
    s = sub1(s, 'sqref="B2"><formula1>2000', 'sqref="A3"><formula1>2000')
    s = sub1(s, "<headerFooter/></worksheet>", '<headerFooter/><drawing r:id="rId1"/></worksheet>')
    ghi(p, s)
    ghi(W("xl/worksheets/_rels/sheet4.xml.rels"),
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/drawing" Target="../drawings/drawing1.xml"/>'
        '</Relationships>')
    os.makedirs(W("xl/drawings"), exist_ok=True)
    anchors = ""
    for i, (ten, macro, chu, mau) in enumerate(NUTS, 1):
        anchors += xml_nut(i, ten, macro, chu, mau, X0 + (i - 1) * (NUT_W + NUT_GAP))
    ghi(W("xl/drawings/drawing1.xml"),
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
        '<xdr:wsDr xmlns:xdr="http://schemas.openxmlformats.org/drawingml/2006/spreadsheetDrawing" '
        'xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main">' + anchors + "</xdr:wsDr>")

    # ---------- workbook.xml ----------
    p = W("xl/workbook.xml")
    w = doc(p)
    # LOI 2: ten vung in bi hong (#REF!) -> bo; them dong tieu de lap lai khi in (dong 2-3)
    w, n = re.subn(r'<definedName name="_xlnm\.Print_(?:Area|Titles)"[^>]*>[^<]*#REF![^<]*</definedName>', '', w)
    assert n == 4, n
    titles = ("<definedName name=\"_xlnm.Print_Titles\" localSheetId=\"0\">'Tuấn Hoa'!$2:$3</definedName>"
              "<definedName name=\"_xlnm.Print_Titles\" localSheetId=\"1\">TTKD!$2:$3</definedName>"
              "<definedName name=\"_xlnm.Print_Titles\" localSheetId=\"2\">'KIỀU ANH'!$2:$3</definedName>"
              "<definedName name=\"_xlnm.Print_Titles\" localSheetId=\"4\">MAU!$2:$3</definedName>")
    w = sub1(w, "</definedNames>", titles + "</definedNames>")
    w = sub1(w, '<sheet name="Thống kê tháng" sheetId="4" r:id="rId4"/>',
             '<sheet name="Thống kê tháng" sheetId="4" r:id="rId4"/><sheet name="MAU" sheetId="6" state="hidden" r:id="rId10"/>')
    w = sub1(w, '<calcPr calcId="191029"/>', '<calcPr calcId="191029" fullCalcOnLoad="1"/>')
    ghi(p, w)
    p = W("xl/_rels/workbook.xml.rels")
    s = doc(p)
    s = sub1(s, "</Relationships>",
             '<Relationship Id="rId10" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet5.xml"/></Relationships>')
    ghi(p, s)
    p = W("[Content_Types].xml")
    s = doc(p)
    s = sub1(s, '<Override PartName="/xl/worksheets/sheet4.xml"',
             '<Override PartName="/xl/worksheets/sheet5.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
             '<Override PartName="/xl/tables/table4.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.table+xml"/>'
             '<Override PartName="/xl/drawings/drawing1.xml" ContentType="application/vnd.openxmlformats-officedocument.drawing+xml"/>'
             '<Override PartName="/xl/worksheets/sheet4.xml"')
    ghi(p, s)
    p = W("docProps/app.xml")
    s = doc(p)
    s = sub1(s, "<vt:i4>4</vt:i4>", "<vt:i4>5</vt:i4>")
    s = sub1(s, '<vt:vector size="4" baseType="lpstr">', '<vt:vector size="5" baseType="lpstr">')
    s = sub1(s, "<vt:lpstr>Thống kê tháng</vt:lpstr>", "<vt:lpstr>Thống kê tháng</vt:lpstr><vt:lpstr>MAU</vt:lpstr>")
    ghi(p, s)


def bo_mat_khau(d):
    """Chi cho ban TEST: bo hash mat khau (de LibreOffice tu dat mat khau thu)."""
    for n in (1, 2, 3, 4):
        p = os.path.join(d, f"xl/worksheets/sheet{n}.xml")
        s = doc(p)
        s = re.sub(r"<sheetProtection [^>]*/>", '<sheetProtection sheet="1" objects="1" scenarios="1" autoFilter="0"/>', s)
        ghi(p, s)
    p = os.path.join(d, "xl/workbook.xml")
    s = doc(p)
    s = re.sub(r"<workbookProtection [^>]*/>", '<workbookProtection lockStructure="1"/>', s)
    ghi(p, s)


def sua_goi_xlsm(d, vba_bin):
    shutil.copy(vba_bin, os.path.join(d, "xl/vbaProject.bin"))
    p = os.path.join(d, "[Content_Types].xml")
    s = doc(p)
    ct = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"
    if ct in s:
        s = s.replace(ct, "application/vnd.ms-excel.sheet.macroEnabled.main+xml")
    assert "macroEnabled.main" in s
    s = sub1(s, "</Types>", '<Override PartName="/xl/vbaProject.bin" ContentType="application/vnd.ms-office.vbaProject"/></Types>')
    ghi(p, s)
    p = os.path.join(d, "xl/_rels/workbook.xml.rels")
    s = doc(p)
    s = sub1(s, "</Relationships>",
             '<Relationship Id="rId11" Type="http://schemas.microsoft.com/office/2006/relationships/vbaProject" Target="vbaProject.bin"/></Relationships>')
    ghi(p, s)


def zip_dir(src_dir, out):
    if os.path.exists(out):
        os.remove(out)
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        z.write(os.path.join(src_dir, "[Content_Types].xml"), "[Content_Types].xml")
        for base, _, files in os.walk(src_dir):
            for f in sorted(files):
                full = os.path.join(base, f)
                arc = os.path.relpath(full, src_dir).replace(os.sep, "/")
                if arc == "[Content_Types].xml":
                    continue
                z.write(full, arc)


def lo_tao_vba(base_xlsx, bas_ascii, out_xlsm):
    import uno
    from com.sun.star.beans import PropertyValue

    port = 2012
    prof = os.path.join(TMP, "lo_profile")
    proc = subprocess.Popen(
        ["soffice", "--headless", "--norestore", "--nologo", f"-env:UserInstallation=file://{prof}",
         f"--accept=socket,host=localhost,port={port};urp;"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        local = uno.getComponentContext()
        resolver = local.ServiceManager.createInstanceWithContext("com.sun.star.bridge.UnoUrlResolver", local)
        ctx = None
        for _ in range(60):
            try:
                ctx = resolver.resolve(f"uno:socket,host=localhost,port={port};urp;StarOffice.ComponentContext")
                break
            except Exception:
                time.sleep(1)
        assert ctx, "Khong ket noi duoc LibreOffice"
        desktop = ctx.ServiceManager.createInstanceWithContext("com.sun.star.frame.Desktop", ctx)

        def pv(n, v):
            p = PropertyValue()
            p.Name, p.Value = n, v
            return p

        d = desktop.loadComponentFromURL("file://" + base_xlsx, "_blank", 0, (pv("Hidden", True),))
        from com.sun.star.script import ModuleInfo
        lib = d.BasicLibraries
        lib.VBACompatibilityMode = True
        lib.ProjectName = "VBAProject"
        if not lib.hasByName("VBAProject"):
            lib.createLibrary("VBAProject")
        std = lib.getByName("VBAProject")
        for n in list(std.getElementNames()):
            std.removeByName(n)

        def them(ten, nguon, loai, doi_tuong=None):
            std.insertByName(ten, nguon)
            mi = ModuleInfo()
            mi.ModuleType = loai
            if doi_tuong is not None:
                mi.ModuleObject = doi_tuong
            std.insertModuleInfo(ten, mi)

        d.CodeName = "ThisWorkbook"
        them("ThisWorkbook", "", 4, d)
        for i, ten_sheet in enumerate(d.Sheets.ElementNames, 1):
            sh = d.Sheets.getByName(ten_sheet)
            sh.CodeName = "Sheet%d" % i
            them("Sheet%d" % i, "", 4, sh)
        nguon = bas_ascii.replace("Attribute VB_Name = \"Module1\"\r\n", "")
        if TEST:
            nguon += "\r\n" + convert(doc(os.path.join(ROOT, "vba", "kiem_tra.bas")))
        them("Module1", nguon.replace("\r\n", "\n"), 1)
        d.storeToURL("file://" + out_xlsm, (pv("FilterName", "Calc MS Excel 2007 VBA XML"),))
        d.close(True)
        try:
            desktop.terminate()
        except Exception:
            pass
    finally:
        time.sleep(1)
        proc.terminate()


def main():
    if os.path.exists(TMP):
        shutil.rmtree(TMP)
    os.makedirs(TMP)
    print("Che do:", "KIEM TRA (khong giao Thi)" if TEST else "BAN GIAO")
    bas_ascii = convert(doc(BAS))
    ghi(os.path.join(TMP, "Module1_ascii.bas"), bas_ascii)
    pkg = os.path.join(TMP, "pkg")
    with zipfile.ZipFile(GOC) as z:
        z.extractall(pkg)
    sua_goi(pkg)
    if TEST:
        bo_mat_khau(pkg)
    base = os.path.join(TMP, "base.xlsx")
    zip_dir(pkg, base)
    lo_out = os.path.join(TMP, "lo_out.xlsm")
    lo_tao_vba(base, bas_ascii, lo_out)
    with zipfile.ZipFile(lo_out) as z:
        assert "xl/vbaProject.bin" in z.namelist(), z.namelist()
        z.extract("xl/vbaProject.bin", TMP)
    sua_goi_xlsm(pkg, os.path.join(TMP, "xl", "vbaProject.bin"))
    zip_dir(pkg, OUT)
    print("XONG:", OUT, os.path.getsize(OUT), "byte")


if __name__ == "__main__":
    main()
