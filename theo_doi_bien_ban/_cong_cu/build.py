"""Dung file Theo_doi_Bien_ban_vX.xlsm tu file goc (.xlsx) + macro Module1.bas.

Chay:  python3 build.py [--test]
  --test : them module KiemTra (chi de thu bang LibreOffice, KHONG dua cho Thi)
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

VERSION = "v1.3"
GOC = os.path.join(ROOT, "_backup", "Theo_doi_Bien_ban_v1.2_goc.xlsx")
BAS = os.path.join(ROOT, "vba", "Module1.bas")
TEST = "--test" in sys.argv
TMP = os.environ.get("BUILD_TMP", "/tmp/build_bb")
OUT = (os.path.join(TMP, f"Theo_doi_Bien_ban_{VERSION}_TEST.xlsm") if TEST
       else os.path.join(ROOT, f"Theo_doi_Bien_ban_{VERSION}.xlsm"))

PX = 9525  # EMU tren 1 pixel
NUTS = [
    # (ten, macro, chu, mau)
    ("Nut Loc", "NutLoc", "LỌC DỮ LIỆU", "1F6FB2"),
    ("Nut Bo Loc Sap Xep", "NutBoLocSapXep", "BỎ LỌC & SẮP XẾP", "1F6F78"),
    ("Nut Xoa Hoan Thanh", "NutXoaHoanThanh", "XÓA DÒNG HOÀN THÀNH", "C0392B"),
]
NUT_W, NUT_H, NUT_GAP = 250, 38, 14      # pixel
COT_PX = [54, 110, 247, 299, 115, 115, 115, 101, 115, 293]  # A..J (chieu rong cot theo pixel)
X0 = 60                                    # nut dau cach mep trai bang 60 px


def doc(path):
    return open(path, encoding="utf8").read()


def xml_nut(i, ten, macro, chu, mau, x_px):
    # tinh cot + do lech theo pixel
    col, off = 0, x_px
    while off >= COT_PX[col]:
        off -= COT_PX[col]
        col += 1
    cx, cy = NUT_W * PX, NUT_H * PX
    return (
        f'<xdr:oneCellAnchor><xdr:from><xdr:col>{col}</xdr:col><xdr:colOff>{off*PX}</xdr:colOff>'
        f'<xdr:row>2</xdr:row><xdr:rowOff>{4*PX}</xdr:rowOff></xdr:from><xdr:ext cx="{cx}" cy="{cy}"/>'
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


def sua_goi(src_dir):
    """Sua XML cua goi (khong dung vbaProject)."""
    # --- sheet2: hang 3 cao hon, bao ve doi tuong, them drawing, footer
    p = os.path.join(src_dir, "xl/worksheets/sheet2.xml")
    s = doc(p)
    a = '<row r="3" spans="1:10" ht="15" x14ac:dyDescent="0.25"/>'
    assert a in s
    s = s.replace(a, '<row r="3" spans="1:10" ht="40.5" customHeight="1" x14ac:dyDescent="0.25"/>')
    # A1 (Thi chon): giu khoa sheet nhung BO MAT KHAU -> macro khong phai hoi mat khau
    dem = len(re.findall(r'<sheetProtection [^>]*/>', s))
    assert dem == 1, dem
    s = re.sub(r'<sheetProtection [^>]*/>',
               '<sheetProtection objects="1" sheet="1" formatColumns="0" formatRows="0" sort="0" autoFilter="0"/>', s)
    # STT tu danh lai: so thu tu = so lon nhat phia tren + 1 (dong trong bi bo qua, xoa dong van lien so)
    def _stt(m):
        n = int(m.group(1))
        if n < 8:
            return m.group(0)
        assert 's="3"' in m.group(0), m.group(0)
        return f'<c r="A{n}" s="3"><f>IF(COUNTA(B{n}:J{n})=0,"",MAX($A$7:A{n-1})+1)</f></c>'
    s, sl = re.subn(r'<c r="A(\d+)"[^>]*>(?:(?!</c>).)*</c>', _stt, s)
    assert sl == 1005, sl
    assert "BIEN_BAN v1.2" in s
    s = s.replace("BIEN_BAN v1.2", f"BIEN_BAN {VERSION}")
    assert s.count("</headerFooter></worksheet>") == 1
    s = s.replace("</headerFooter></worksheet>", '</headerFooter><drawing r:id="rId2"/></worksheet>')
    open(p, "w", encoding="utf8").write(s)

    p = os.path.join(src_dir, "xl/worksheets/_rels/sheet2.xml.rels")
    s = doc(p)
    s = s.replace("</Relationships>",
                  '<Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/drawing" Target="../drawings/drawing1.xml"/></Relationships>')
    open(p, "w", encoding="utf8").write(s)

    # --- codeName cho workbook va 2 sheet (khop voi module trong vbaProject)
    p = os.path.join(src_dir, "xl/workbook.xml")
    w = doc(p)
    assert "<workbookPr/>" in w
    w = w.replace("<workbookPr/>", '<workbookPr codeName="ThisWorkbook"/>')
    assert '<calcPr calcId="162913"/>' in w
    w = w.replace('<calcPr calcId="162913"/>', '<calcPr calcId="162913" fullCalcOnLoad="1"/>')
    open(p, "w", encoding="utf8").write(w)
    for n in (1, 2):
        p = os.path.join(src_dir, f"xl/worksheets/sheet{n}.xml")
        w = doc(p)
        assert "<sheetPr>" in w, n
        open(p, "w", encoding="utf8").write(w.replace("<sheetPr>", f'<sheetPr codeName="Sheet{n}">', 1))

    # --- drawing
    os.makedirs(os.path.join(src_dir, "xl/drawings"), exist_ok=True)
    anchors = ""
    for i, (ten, macro, chu, mau) in enumerate(NUTS, 1):
        anchors += xml_nut(i, ten, macro, chu, mau, X0 + (i - 1) * (NUT_W + NUT_GAP))
    open(os.path.join(src_dir, "xl/drawings/drawing1.xml"), "w", encoding="utf8").write(
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
        '<xdr:wsDr xmlns:xdr="http://schemas.openxmlformats.org/drawingml/2006/spreadsheetDrawing" '
        'xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main">' + anchors + "</xdr:wsDr>")


def sua_goi_xlsm(src_dir, vba_bin):
    """Them vbaProject + doi loai file thanh xlsm."""
    shutil.copy(vba_bin, os.path.join(src_dir, "xl/vbaProject.bin"))
    p = os.path.join(src_dir, "[Content_Types].xml")
    s = doc(p)
    s = s.replace("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml",
                  "application/vnd.ms-excel.sheet.macroEnabled.main+xml")
    s = s.replace("</Types>",
                  '<Override PartName="/xl/drawings/drawing1.xml" ContentType="application/vnd.openxmlformats-officedocument.drawing+xml"/>'
                  '<Override PartName="/xl/vbaProject.bin" ContentType="application/vnd.ms-office.vbaProject"/></Types>')
    open(p, "w", encoding="utf8").write(s)
    p = os.path.join(src_dir, "xl/_rels/workbook.xml.rels")
    s = doc(p)
    s = s.replace("</Relationships>",
                  '<Relationship Id="rId7" Type="http://schemas.microsoft.com/office/2006/relationships/vbaProject" Target="vbaProject.bin"/></Relationships>')
    open(p, "w", encoding="utf8").write(s)


def zip_dir(src_dir, out):
    if os.path.exists(out):
        os.remove(out)
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        # [Content_Types].xml phai dung dau
        z.write(os.path.join(src_dir, "[Content_Types].xml"), "[Content_Types].xml")
        for base, _, files in os.walk(src_dir):
            for f in sorted(files):
                full = os.path.join(base, f)
                arc = os.path.relpath(full, src_dir).replace(os.sep, "/")
                if arc == "[Content_Types].xml":
                    continue
                z.write(full, arc)


def lo_tao_vba(base_xlsx, bas_ascii, out_xlsm):
    """Dung LibreOffice mo base_xlsx, nhet module, luu xlsm -> lay vbaProject.bin."""
    import uno
    from com.sun.star.beans import PropertyValue

    port = 2002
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
        them("Module1", nguon.replace("\r\n", "\n"), 1)   # LibreOffice tu doi \n thanh \r\n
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
    # 1) macro ASCII
    bas_ascii = convert(doc(BAS))
    open(os.path.join(TMP, "Module1_ascii.bas"), "w", encoding="ascii", newline="").write(bas_ascii)
    # 2) goi da sua (chua co macro)
    pkg = os.path.join(TMP, "pkg")
    with zipfile.ZipFile(GOC) as z:
        z.extractall(pkg)
    sua_goi(pkg)
    base = os.path.join(TMP, "base.xlsx")
    zip_dir(pkg, base)
    # 3) LibreOffice tao vbaProject.bin
    lo_out = os.path.join(TMP, "lo_out.xlsm")
    lo_tao_vba(base, bas_ascii, lo_out)
    with zipfile.ZipFile(lo_out) as z:
        names = z.namelist()
        assert "xl/vbaProject.bin" in names, "LibreOffice khong xuat vbaProject.bin: " + str(names)
        z.extract("xl/vbaProject.bin", TMP)
    vba_bin = os.path.join(TMP, "xl", "vbaProject.bin")
    # 4) ghep thanh xlsm
    sua_goi_xlsm(pkg, vba_bin)
    zip_dir(pkg, OUT)
    print("XONG:", OUT, os.path.getsize(OUT), "byte")


if __name__ == "__main__":
    main()
