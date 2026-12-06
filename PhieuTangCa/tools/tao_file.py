# -*- coding: utf-8 -*-
"""Tao file Phieu Tang Ca (.xlsm) tu file goc cua Thi.
Chay: python3 tao_file.py <file goc.xlsx> <file ra.xlsm>
File goc chi dung de lay danh sach nhan su (khong luu ho ten trong ma nguon)."""
import os, re, sys, subprocess, tempfile
import openpyxl
from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
from openpyxl.formatting.rule import FormulaRule
from openpyxl.worksheet.datavalidation import DataValidation
from openpyxl.worksheet.protection import SheetProtection

VERSION = "v1.0"
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

FONT = "Times New Roman"
XANH_DAM = "1F4E78"
XANH_NHAT = "DDEBF7"
XAM = "F2F2F2"
DS0, DS1 = 5, 154
LD0, LD1 = 4, 53

thin = Side(style="thin", color="8EA9C1")
med = Side(style="medium", color=XANH_DAM)
BOX = Border(left=thin, right=thin, top=thin, bottom=thin)

LY_DO_MAU = [
    "Kiểm kê rổ và pallet",
    "Tăng cường do nhân viên nghỉ",
    "Hàng về trễ",
    "Hàng nhập nhiều",
    "Hàng xuất nhiều",
    "Sắp xếp, vệ sinh kho",
    "Hỗ trợ tổ khác",
]


def gon(s):
    return re.sub(r"\s+", " ", str(s or "").replace("\xa0", " ")).strip()


def doc_danh_sach(path):
    wb = openpyxl.load_workbook(path, data_only=True)
    ws = wb["Danh sách"]
    out = []
    for r in range(1, ws.max_row + 1):
        a, b = gon(ws.cell(r, 1).value), gon(ws.cell(r, 2).value)
        if a or b:
            out.append((a, b))
    return out


def f(size=13, bold=False, color="000000", italic=False):
    return Font(name=FONT, size=size, bold=bold, color=color, italic=italic)


def sheet_danh_sach(wb, ds):
    ws = wb.active
    ws.title = "DANH SACH"
    ws.sheet_properties.tabColor = XANH_DAM
    ws.sheet_view.showGridLines = False
    ws.sheet_view.zoomScale = 100
    for col, w in zip("ABCDE", (7, 15, 34, 15, 36)):
        ws.column_dimensions[col].width = w

    ws.merge_cells("A1:E1")
    c = ws["A1"]
    c.value = "DANH SÁCH NHÂN SỰ  –  TỔ TƯƠI SỐNG"
    c.font = f(18, True, "FFFFFF")
    c.fill = PatternFill("solid", fgColor=XANH_DAM)
    c.alignment = Alignment(horizontal="center", vertical="center")
    ws.row_dimensions[1].height = 34
    ws.row_dimensions[2].height = 42   # hang dat nut
    ws.row_dimensions[3].height = 24
    ws.row_dimensions[4].height = 30

    # dong 3: tong hop
    rg = f"{DS0}:{DS1}"
    ws["A3"].value = "Tổng:"
    ws["A3"].font = f(12, True)
    ws["A3"].alignment = Alignment(horizontal="right", vertical="center")
    ws["B3"].value = f'=SUMPRODUCT((TRIM(C{DS0}:C{DS1})<>"")*1)&" người"'
    ws["C3"].value = (f'="Đang làm: "&COUNTIF(D{DS0}:D{DS1},"Đang làm")&"     Nghỉ việc: "&COUNTIF(D{DS0}:D{DS1},"Nghỉ việc")')
    ws["D3"].value = (f'=IF(SUMPRODUCT((B{DS0}:B{DS1}<>"")*(COUNTIF(B{DS0}:B{DS1},B{DS0}:B{DS1})>1))>0,'
                      f'"⚠ TRÙNG TÊN GỌI: "&SUMPRODUCT((B{DS0}:B{DS1}<>"")*(COUNTIF(B{DS0}:B{DS1},B{DS0}:B{DS1})>1))&" ô (tô đỏ)","")')
    ws.merge_cells("D3:E3")
    for k in ("B3", "C3"):
        ws[k].font = f(12, True, XANH_DAM)
        ws[k].alignment = Alignment(vertical="center")
    ws["D3"].font = f(12, True, "C00000")
    ws["D3"].alignment = Alignment(horizontal="right", vertical="center")
    ws["E2"].value = "Chọn 1 ô trên dòng người cần xóa rồi bấm XÓA"
    ws["E2"].font = f(10, False, "7F7F7F", True)
    ws["E2"].alignment = Alignment(horizontal="right", vertical="bottom", wrap_text=True)

    # tieu de bang
    for col, t in zip("ABCDE", ("STT", "Tên gọi", "Họ và tên", "Trạng thái", "Ghi chú")):
        c = ws[f"{col}4"]
        c.value = t
        c.font = f(13, True, "FFFFFF")
        c.fill = PatternFill("solid", fgColor="2E75B6")
        c.alignment = Alignment(horizontal="center", vertical="center")
        c.border = Border(left=thin, right=thin, top=med, bottom=med)

    for i in range(DS0, DS1 + 1):
        ws.row_dimensions[i].height = 21
        ws[f"A{i}"].value = f'=IF(AND(TRIM(B{i})="",TRIM(C{i})=""),"",ROW()-{DS0 - 1})'
        for col in "ABCDE":
            c = ws[f"{col}{i}"]
            c.border = BOX
            c.font = f(13, col == "B")
            c.alignment = Alignment(horizontal="center" if col in "AD" else "left", vertical="center", indent=0 if col in "AD" else 1)
            if col != "A":
                c.protection = openpyxl.styles.Protection(locked=False)
    for k, (ten, ht) in enumerate(ds):
        r = DS0 + k
        ws[f"B{r}"].value = ten
        ws[f"C{r}"].value = ht
        ws[f"D{r}"].value = "Đang làm"

    # danh sach chon trang thai
    dv = DataValidation(type="list", formula1='"Đang làm,Nghỉ việc"', allow_blank=True,
                        showErrorMessage=True, errorTitle="Trạng thái",
                        error="Chỉ chọn: Đang làm  hoặc  Nghỉ việc")
    dv.add(f"D{DS0}:D{DS1}")
    # chan go trung ten goi
    dv2 = DataValidation(type="custom", formula1=f'COUNTIF($B${DS0}:$B${DS1},B{DS0})<=1', allow_blank=True,
                         showErrorMessage=True, errorTitle="Trùng tên gọi",
                         error="Tên gọi này đã có trong danh sách. Hãy đặt tên khác (ví dụ thêm số: Vũ 4).")
    dv2.add(f"B{DS0}:B{DS1}")
    ws.add_data_validation(dv)
    ws.add_data_validation(dv2)

    # to mau tu dong
    vung = f"A{DS0}:E{DS1}"
    ws.conditional_formatting.add(f"B{DS0}:B{DS1}", FormulaRule(
        formula=[f'AND(TRIM($B{DS0})<>"",COUNTIF($B${DS0}:$B${DS1},$B{DS0})>1)'],
        fill=PatternFill("solid", bgColor="FFC7CE"), font=Font(color="9C0006", bold=True), stopIfTrue=True))
    ws.conditional_formatting.add(f"B{DS0}:C{DS1}", FormulaRule(
        formula=[f'AND(TRIM(B{DS0})="",OR(TRIM($B{DS0})<>"",TRIM($C{DS0})<>""))'],
        fill=PatternFill("solid", bgColor="FFE699"), stopIfTrue=True))
    ws.conditional_formatting.add(vung, FormulaRule(
        formula=[f'$D{DS0}="Nghỉ việc"'],
        fill=PatternFill("solid", bgColor="E7E6E6"), font=Font(color="808080", italic=True), stopIfTrue=True))
    ws.conditional_formatting.add(vung, FormulaRule(
        formula=[f'AND(MOD(ROW(),2)=0,OR(TRIM($B{DS0})<>"",TRIM($C{DS0})<>""))'],
        fill=PatternFill("solid", bgColor=XANH_NHAT)))

    ws.freeze_panes = "A5"
    ws.print_title_rows = "4:4"
    ws.page_setup.orientation = "portrait"
    ws.page_setup.paperSize = ws.PAPERSIZE_A4
    ws.page_setup.fitToWidth = 1
    ws.page_setup.fitToHeight = 0
    ws.sheet_properties.pageSetUpPr.fitToPage = True
    ws.print_options.horizontalCentered = True
    ws.page_margins.left = ws.page_margins.right = 0.5
    ws.oddFooter.center.text = "Trang &P / &N"
    ws.protection = SheetProtection(sheet=True, objects=True, scenarios=True,
                                    formatCells=True, formatColumns=True, formatRows=True,
                                    selectLockedCells=False, selectUnlockedCells=False)
    return ws


def sheet_ly_do(wb):
    ws = wb.create_sheet("LY DO")
    ws.sheet_properties.tabColor = "548235"
    ws.sheet_view.showGridLines = False
    ws.column_dimensions["A"].width = 7
    ws.column_dimensions["B"].width = 55
    ws.merge_cells("A1:B1")
    c = ws["A1"]
    c.value = "DANH MỤC LÝ DO TĂNG CA"
    c.font = f(16, True, "FFFFFF")
    c.fill = PatternFill("solid", fgColor="548235")
    c.alignment = Alignment(horizontal="center", vertical="center")
    ws.row_dimensions[1].height = 30
    ws.merge_cells("A2:B2")
    ws["A2"].value = "Sửa, thêm lý do ở cột B (để chọn nhanh ở phiếu). Gõ thẳng vào ô trống."
    ws["A2"].font = f(11, False, "7F7F7F", True)
    ws["A2"].alignment = Alignment(horizontal="center")
    for col, t in zip("AB", ("STT", "Lý do")):
        c = ws[f"{col}3"]
        c.value = t
        c.font = f(13, True, "FFFFFF")
        c.fill = PatternFill("solid", fgColor="70AD47")
        c.alignment = Alignment(horizontal="center", vertical="center")
        c.border = BOX
    ws.row_dimensions[3].height = 26
    for i in range(LD0, LD1 + 1):
        ws.row_dimensions[i].height = 20
        ws[f"A{i}"].value = f'=IF(TRIM(B{i})="","",ROW()-{LD0 - 1})'
        for col in "AB":
            c = ws[f"{col}{i}"]
            c.border = BOX
            c.font = f(13)
            c.alignment = Alignment(horizontal="center" if col == "A" else "left", vertical="center", indent=0 if col == "A" else 1)
    for k, t in enumerate(LY_DO_MAU):
        ws[f"B{LD0 + k}"].value = t
    ws.conditional_formatting.add(f"A{LD0}:B{LD1}", FormulaRule(
        formula=[f'AND(MOD(ROW(),2)=1,TRIM($B{LD0})<>"")'], fill=PatternFill("solid", bgColor="E2EFDA")))
    ws.freeze_panes = "A4"
    return ws


def build_bas(src_path, dst_path, test=False):
    src = open(src_path, encoding="utf-8").read()
    if test:
        a, b = src.index("'@@HOI_BEGIN"), src.index("'@@HOI_END")
        src = src[:a] + open(os.path.join(HERE, "test_stub.bas"), encoding="utf-8").read() + src[b + len("'@@HOI_END"):]
        a, b = src.index("'@@NHAP_BEGIN"), src.index("'@@NHAP_END")
        src = src[:a] + src[b + len("'@@NHAP_END"):]

    def esc(m):
        out = []
        for ch in m.group(0):
            if ord(ch) < 128:
                out.append(ch)
            else:
                for u in re.findall("....", ch.encode("utf-16-be").hex().upper()):
                    out.append("\\u" + u)
        return "".join(out)
    src = re.sub(r'"[^"\n]*"', esc, src)
    src.encode("ascii")
    open(dst_path, "w", encoding="ascii", newline="\n").write(src)
    return dst_path


def nut(ws, col, row, dx, w, text, macro, color):
    from xlsm_tool import cell_xy
    x, y = cell_xy(ws, col, row)
    return {"x": x + dx, "y": y + 6, "w": w, "h": 44, "text": text, "macro": macro, "color": color, "size": 13}


def main(goc, out, test=False):
    from xlsm_tool import make_xlsm
    ds = doc_danh_sach(goc)
    wb = openpyxl.Workbook()
    sheet_danh_sach(wb, ds)
    sheet_ly_do(wb)
    from openpyxl.workbook.defined_name import DefinedName
    pa = DefinedName("_xlnm.Print_Area", localSheetId=0,
                     attr_text=f"OFFSET('DANH SACH'!$A$1,0,0,4+MAX(1,COUNTIF('DANH SACH'!$C${DS0}:$C${DS1},\"?*\")),5)")
    wb["DANH SACH"].defined_names["_xlnm.Print_Area"] = pa
    wb.properties.title = f"Phiếu Tăng Ca {VERSION}"
    tmp = tempfile.mkdtemp()
    xlsx = os.path.join(tmp, "t.xlsx")
    wb.save(xlsx)
    bas = build_bas(os.path.join(HERE, "TangCa_src.bas"), os.path.join(tmp, "TangCa.bas"), test)
    vbin = os.path.join(tmp, "vbaProject.bin")
    subprocess.run([sys.executable, os.path.join(HERE, "lo_vba.py"), bas, vbin], check=True)
    ws = wb["DANH SACH"]
    btn = {"DANH SACH": [
        nut(ws, "B", 2, 4, 190, "+   THÊM NHÂN SỰ", "ThemNhanSu", "2E7D32"),
        nut(ws, "C", 2, 120, 190, "×   XÓA NHÂN SỰ", "XoaNhanSu", "C62828"),
    ]}
    make_xlsm(xlsx, vbin, btn, wb, out)
    print("Da tao:", out, "-", len(ds), "nguoi")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], test=("--test" in sys.argv))
