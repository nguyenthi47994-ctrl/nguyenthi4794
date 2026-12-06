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

VERSION = "v2.0"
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
    for i in range(LD0, LD1 + 1):
        ws[f"B{i}"].protection = openpyxl.styles.Protection(locked=False)
    # cai dat kieu hop thoai (du phong neu hop thoai moi bi loi tren may)
    ws.column_dimensions["C"].width = 4
    ws.column_dimensions["D"].width = 20
    ws.column_dimensions["E"].width = 12
    ws["D3"].value = "CÀI ĐẶT"
    ws["D3"].font = f(12, True, "FFFFFF")
    ws["D3"].fill = PatternFill("solid", fgColor="7F7F7F")
    ws["D3"].alignment = Alignment(horizontal="center", vertical="center")
    ws.merge_cells("D3:E3")
    ws["D4"].value = "Kiểu hộp thoại:"
    ws["D4"].font = f(12, True)
    ws["E4"].value = "Mới"
    ws["E4"].font = f(12, True, "C00000")
    ws["E4"].alignment = Alignment(horizontal="center")
    ws["E4"].fill = PatternFill("solid", fgColor="FFF2CC")
    ws["E4"].protection = openpyxl.styles.Protection(locked=False)
    for k in ("D3", "E3", "D4", "E4"):
        ws[k].border = BOX
    dvh = DataValidation(type="list", formula1='"Mới,Cũ"', allow_blank=False, showErrorMessage=True,
                         errorTitle="Kiểu hộp thoại", error="Chọn Mới hoặc Cũ")
    dvh.add("E4")
    ws.add_data_validation(dvh)
    ws.merge_cells("D5:E7")
    ws["D5"].value = "Mới = hộp hỏi đẹp, nút ghi rõ việc.\nNếu hộp hỏi bị lỗi, chọn Cũ."
    ws["D5"].font = f(10, False, "7F7F7F", True)
    ws["D5"].alignment = Alignment(wrap_text=True, vertical="top")
    return ws



def cong_thuc_ra(r):
    """Gio ra = gio vao + 9 tieng, kieu gio.phut (19.30 -> 4.30)"""
    m = f"MOD(INT(D{r})*60+ROUND(MOD(D{r},1)*100,0)+540,1440)"
    return f'=IF(D{r}="","",INT({m}/60)+MOD({m},60)/100)'


P0, P1 = 11, 25          # 15 dong phieu
GIO_FMT = '00.00'          # phieu: so gio.phut (19.30 = 19 gio 30)
GIO_SO = 'hh"."mm'         # so: gia tri gio that, hien 19.30


def doc_phieu_mau(path, ds):
    """Lay phieu mau tu sheet ngay (vd 06.12) cua file goc -> [(ten goi, vao, tc_tu, tc_den, ly do)]"""
    import datetime as dt
    wb = openpyxl.load_workbook(path, data_only=True)
    ten_cu = [s for s in wb.sheetnames if s != "Danh sách"]
    if not ten_cu:
        return None, []
    ws = wb[ten_cu[0]]
    theo_ht = {ht.lower(): ten for ten, ht in ds}

    def gio(v):
        if isinstance(v, dt.time):
            return round(v.hour + v.minute / 100, 2)
        m = re.match(r"\s*(\d{1,2})\s*[Hh:]\s*(\d{0,2})", str(v or ""))
        return round(int(m.group(1)) % 24 + int(m.group(2) or 0) / 100, 2) if m else None
    ngay = ws["G4"].value if isinstance(ws["G4"].value, dt.datetime) else None
    out = []
    for r in range(11, ws.max_row + 1):
        ht = gon(ws.cell(r, 2).value)
        if not ht:
            break
        out.append((theo_ht.get(ht.lower(), ht), gio(ws.cell(r, 3).value), gio(ws.cell(r, 5).value),
                    gio(ws.cell(r, 6).value), gon(ws.cell(r, 7).value)))
    return ngay, out


def sheet_tinh_toan(wb):
    """Sheet an: danh sach ten goi DANG LAM va ly do (gon, khong dong trong) cho o chon."""
    ws = wb.create_sheet("TINH TOAN")
    ws.sheet_state = "hidden"
    ws["A4"], ws["B4"], ws["C4"], ws["D4"] = "Tên gọi đang làm", "Đếm", "Lý do", "Đếm"
    for i in range(DS0, DS1 + 1):
        ws[f"B{i}"] = (f"=IF(AND('DANH SACH'!D{i}=\"Đang làm\",TRIM('DANH SACH'!B{i})<>\"\"),"
                       f"MAX(B${DS0 - 1}:B{i - 1})+1,\"\")")
        ws[f"A{i}"] = f"=IFERROR(INDEX('DANH SACH'!$B${DS0}:$B${DS1},MATCH(ROW()-{DS0 - 1},$B${DS0}:$B${DS1},0)),\"\")"
    ws[f"B{DS0 - 1}"] = 0
    for i in range(LD0 + 1, LD0 + 1 + (LD1 - LD0 + 1)):
        src = i - 1
        ws[f"D{i}"] = f"=IF(TRIM('LY DO'!B{src})<>\"\",MAX(D${LD0}:D{i - 1})+1,\"\")"
        ws[f"C{i}"] = f"=IFERROR(INDEX('LY DO'!$B${LD0}:$B${LD1},MATCH(ROW()-{LD0},$D${LD0 + 1}:$D${LD1 + 1},0)),\"\")"
    ws[f"D{LD0}"] = 0
    from openpyxl.workbook.defined_name import DefinedName
    wb.defined_names["DS_DANGLAM"] = DefinedName(
        "DS_DANGLAM", attr_text=f"OFFSET('TINH TOAN'!$A${DS0},0,0,MAX(1,COUNTIF('TINH TOAN'!$A${DS0}:$A${DS1},\"?*\")),1)")
    wb.defined_names["DS_LYDO"] = DefinedName(
        "DS_LYDO", attr_text=f"OFFSET('TINH TOAN'!$C${LD0 + 1},0,0,MAX(1,COUNTIF('TINH TOAN'!$C${LD0 + 1}:$C${LD1 + 1},\"?*\")),1)")
    return ws


def sheet_phieu(wb, ngay, mau):
    ws = wb.create_sheet("PHIEU TANG CA", 1)
    ws.sheet_properties.tabColor = "C55A11"
    ws.sheet_view.showGridLines = False
    widths = {"A": 17, "B": 6, "C": 27, "D": 10, "E": 10, "F": 10, "G": 10, "H": 33, "I": 3, "J": 20, "K": 30}
    for k, w in widths.items():
        ws.column_dimensions[k].width = w
    ws.column_dimensions["J"].hidden = True
    VANG = PatternFill("solid", fgColor="FFF2CC")
    den = Side(style="thin", color="000000")
    dam = Side(style="medium", color="000000")
    unlock = openpyxl.styles.Protection(locked=False)
    C = Alignment(horizontal="center", vertical="center", wrap_text=True)

    def put(ref, val, font, align=C, merge=None):
        if merge:
            ws.merge_cells(merge)
        ws[ref].value = val
        ws[ref].font = font
        ws[ref].alignment = align
        return ws[ref]

    # --- vung nhap (cot A, khong in) ---
    put("A1", "◄ VÙNG NHẬP\n(không in)", f(10, True, "C55A11"))
    ws.row_dimensions[1].height = 30
    put("A3", "NGÀY TĂNG CA ▼", f(11, True, "FFFFFF")).fill = PatternFill("solid", fgColor="C55A11")
    d = ws["A5"]
    d.value = ngay
    d.number_format = "dd/mm/yyyy"
    d.font = f(13, True, "C00000")
    d.alignment = C
    d.fill = VANG
    d.protection = unlock
    d.border = Border(left=dam, right=dam, top=dam, bottom=dam)
    put("A6", '=IF(ISNUMBER(A5),CHOOSE(WEEKDAY(A5),"Chủ nhật","Thứ Hai","Thứ Ba","Thứ Tư","Thứ Năm","Thứ Sáu","Thứ Bảy"),IF(A5="","◄ gõ ngày","⚠ ngày sai"))',
        f(11, True, "1F4E78"))
    put("A7", "Xem đúng ngày, tháng ở dòng trên phiếu", f(9, False, "7F7F7F", True))
    ws.row_dimensions[7].height = 26
    put("A9", "CHỌN TÊN ▼", f(11, True, "FFFFFF"), merge="A9:A10").fill = PatternFill("solid", fgColor="C55A11")

    # --- dau phieu ---
    put("B1", "CÔNG TY CỔ PHẦN", f(12, True), merge="B1:D1")
    put("B2", "VIỆT NAM KỸ NGHỆ SÚC SẢN", f(12, True), merge="B2:D2")
    put("B3", "KHO VẬN", Font(name=FONT, size=12, bold=True, underline="single"), merge="B3:D3")
    put("F3", '=IF(ISNUMBER(A5),A6&", ngày "&TEXT(DAY(A5),"00")&" tháng "&TEXT(MONTH(A5),"00")&" năm "&YEAR(A5),"Ngày ..... tháng ..... năm ........")',
        f(12, False, "000000", True), merge="F3:H3")
    ws.row_dimensions[4].height = 10
    put("B5", "PHIẾU TĂNG CA", f(22, True), merge="B5:H5")
    ws.row_dimensions[5].height = 36
    put("B6", '=IF(ISNUMBER(A5),"Ngày tăng ca: "&TEXT(DAY(A5),"00")&"/"&TEXT(MONTH(A5),"00")&"/"&YEAR(A5),"")',
        f(13, True), merge="B6:H6")
    ws.row_dimensions[6].height = 22
    put("B7", "Tổ công tác:  Tổ Tươi Sống", f(13, True), Alignment(horizontal="left", vertical="center"), merge="B7:E7")
    put("F7", f'="Số người tăng ca:  "&COUNTIF(A{P0}:A{P1},"?*")', f(13, True),
        Alignment(horizontal="right", vertical="center"), merge="F7:H7")
    ws.row_dimensions[7].height = 22
    ws.row_dimensions[8].height = 8

    # --- tieu de bang ---
    hdr = f(12, True)
    put("B9", "STT", hdr, merge="B9:B10")
    put("C9", "Họ và tên nhân viên", hdr, merge="C9:C10")
    put("D9", "Thời gian làm việc", hdr, merge="D9:E9")
    put("F9", "Thời gian tăng ca", hdr, merge="F9:G9")
    put("H9", "Lý do tăng ca", hdr, merge="H9:H10")
    for k, t in zip("DEFG", ("Từ", "Đến", "Từ", "Đến")):
        put(f"{k}10", t, hdr)
    for r in (9, 10):
        ws.row_dimensions[r].height = 22
        for k in "BCDEFGH":
            ws[f"{k}{r}"].border = Border(left=den, right=den, top=den, bottom=den)
            ws[f"{k}{r}"].fill = PatternFill("solid", fgColor="D9E1F2")
    for r in (9, 10):
        ws[f"A{r}"].border = Border(left=den, right=den, top=den, bottom=den)

    # --- 15 dong ---
    for r in range(P0, P1 + 1):
        ws.row_dimensions[r].height = 33
        last = (r == P1)
        a = ws[f"A{r}"]
        a.fill = VANG
        a.protection = unlock
        a.font = f(13, True)
        a.alignment = C
        a.border = Border(left=den, right=dam, top=den, bottom=den)
        ws[f"B{r}"] = f'=IF(TRIM(A{r})="","",COUNTIF(A${P0}:A{r},"?*"))'
        ws[f"C{r}"] = (f'=IF(TRIM(A{r})="","",IFERROR(INDEX(\'DANH SACH\'!$C${DS0}:$C${DS1},'
                       f'MATCH(TRIM(A{r}),\'DANH SACH\'!$B${DS0}:$B${DS1},0)),"⚠ Không có trong danh sách"))')
        ws[f"E{r}"] = cong_thuc_ra(r)
        ws[f"J{r}"] = (f'=IF(TRIM(A{r})="","",IF(TRIM(H{r})<>"",TRIM(H{r}),IF(TRIM(A{r - 1})="","",J{r - 1})))'
                       if r > P0 else f'=IF(TRIM(A{r})="","",TRIM(H{r}))')
        for k in "BCDEFGH":
            c = ws[f"{k}{r}"]
            c.font = f(13, k == "C")
            c.alignment = Alignment(horizontal="left" if k == "C" else "center", vertical="center",
                                    indent=1 if k == "C" else 0, shrink_to_fit=(k in "CH"))
            if k == "H":
                c.alignment = Alignment(horizontal="left", vertical="center", indent=1, wrap_text=True)
                c.font = f(13)
                c.border = Border(left=den, right=den, bottom=den if last else None)
            else:
                c.border = Border(left=den, right=den, top=den, bottom=den)
            if k in "DEFG":
                c.number_format = GIO_FMT
            if k in "DEFGH":
                c.protection = unlock
    for r in range(P0, P1 + 1):
        ws[f"H{r}"].border = Border(left=den, right=den, top=den if r == P0 else None, bottom=den if r == P1 else None)

    # --- ghi chu ---
    gr = P1 + 2
    put(f"B{gr}", "Ghi chú:", f(12, True, "000000", True), Alignment(horizontal="left", vertical="top"), merge=f"B{gr}:C{gr}")
    for r in range(gr, gr + 3):
        k0 = "D" if r == gr else "B"
        gc = put(f"{k0}{r}", None, f(12, False, "000000", True),
                 Alignment(horizontal="left", vertical="center", shrink_to_fit=True), merge=f"{k0}{r}:H{r}")
        ws.row_dimensions[r].height = 21
        for k in "BCDEFGH"[("BCDEFGH".index(k0)):]:
            ws[f"{k}{r}"].border = Border(bottom=Side(style="dotted", color="000000"))
            ws[f"{k}{r}"].protection = unlock
    ws[f"A{gr}"].value = "◄ ghi chú thêm (nếu có)"
    ws[f"A{gr}"].font = f(9, False, "7F7F7F", True)
    ws[f"A{gr}"].alignment = C

    # --- chu ky ---
    kr = gr + 4
    ws.row_dimensions[kr - 1].height = 10
    for rng, t in (("B{0}:C{0}", "NGƯỜI LẬP PHIẾU"), ("D{0}:F{0}", "TỔ TRƯỞNG"), ("G{0}:H{0}", "BAN QUẢN ĐỐC")):
        a1 = rng.format(kr).split(":")[0]
        put(a1, t, f(12, True), merge=rng.format(kr))
        a2 = rng.format(kr + 1).split(":")[0]
        put(a2, "(Ký, ghi rõ họ tên)", f(11, False, "000000", True), merge=rng.format(kr + 1))
        a3 = rng.format(kr + 6).split(":")[0]
        c = put(a3, None, f(12, True), merge=rng.format(kr + 6))
        c.protection = unlock
        for k in "BCDEFGH":
            ws[f"{k}{kr + 6}"].protection = unlock
    for r in range(kr + 2, kr + 6):
        ws.row_dimensions[r].height = 18
    ws[f"A{kr + 6}"].value = "◄ gõ họ tên người ký (giữ lại cho phiếu sau)"
    ws[f"A{kr + 6}"].font = f(9, False, "7F7F7F", True)
    ws[f"A{kr + 6}"].alignment = C
    ws.row_dimensions[kr + 6].height = 30
    cuoi = kr + 6

    # --- du lieu mau ---
    for k, (ten, vao, tu, den_, ld) in enumerate(mau[:P1 - P0 + 1]):
        r = P0 + k
        ws[f"A{r}"] = ten
        ws[f"D{r}"] = vao
        ws[f"F{r}"] = tu
        ws[f"G{r}"] = den_
        ws[f"H{r}"] = ld or None

    # --- chon ten / ly do / gio ---
    dv = DataValidation(type="list", formula1="DS_DANGLAM", allow_blank=True, showErrorMessage=True,
                        errorTitle="Tên gọi", error="Chọn tên trong danh sách (người ĐANG LÀM ở sheet DANH SACH).")
    dv.add(f"A{P0}:A{P1}")
    dv2 = DataValidation(type="list", formula1="DS_LYDO", allow_blank=True, showErrorMessage=False)
    dv2.add(f"H{P0}:H{P1}")
    dv3 = DataValidation(type="custom", formula1=f"AND(ISNUMBER(D{P0}),D{P0}>=0,D{P0}<24,ABS(D{P0}*100-ROUND(D{P0}*100,0))<0.000001,MOD(ROUND(D{P0}*100,0),100)<60)",
                         allow_blank=True, showErrorMessage=True, errorTitle="Giờ sai",
                         error="Gõ giờ kiểu  GIỜ.PHÚT  ví dụ:  19.00   7.30   16.30   (phút từ 00 đến 59)")
    dv3.add(f"D{P0}:G{P1}")
    dv4 = DataValidation(type="date", operator="between", formula1="36526", formula2="73051", allow_blank=True,
                         showErrorMessage=True, errorTitle="Ngày sai", error="Gõ ngày, ví dụ: 06/12/2026")
    dv4.add("A5")
    for x in (dv, dv2, dv3, dv4):
        ws.add_data_validation(x)

    # --- to mau canh bao (chi hien tren may, in trang den khong ra mau) ---
    rg = f"A{P0}:A{P1}"
    ws.conditional_formatting.add(rg, FormulaRule(
        formula=[f'AND(TRIM(A{P0})<>"",COUNTIF($A${P0}:$A${P1},A{P0})>1)'],
        fill=PatternFill("solid", bgColor="FFC7CE"), font=Font(color="9C0006", bold=True), stopIfTrue=True))
    ws.conditional_formatting.add(rg, FormulaRule(
        formula=[f'AND(TRIM(A{P0})<>"",COUNTIFS(\'DANH SACH\'!$B${DS0}:$B${DS1},TRIM(A{P0}),\'DANH SACH\'!$D${DS0}:$D${DS1},"Nghỉ việc")>0)'],
        fill=PatternFill("solid", bgColor="F8CBAD"), stopIfTrue=True))
    ws.conditional_formatting.add(f"C{P0}:C{P1}", FormulaRule(
        formula=[f'LEFT(C{P0},1)="⚠"'], font=Font(color="C00000", bold=True, italic=True), stopIfTrue=True))
    ws.conditional_formatting.add(f"D{P0}:D{P1}", FormulaRule(
        formula=[f'AND(TRIM($A{P0})<>"",D{P0}="")'], fill=PatternFill("solid", bgColor="FFE699")))
    ws.conditional_formatting.add(f"F{P0}:G{P1}", FormulaRule(
        formula=[f'AND(TRIM($A{P0})<>"",F{P0}="")'], fill=PatternFill("solid", bgColor="FFE699")))
    # ly do: dong lien nhau cung ly do (hoac de trong) -> an chu, bo vach ngang => nhin nhu 1 o gop
    # moi quy tac ghi du canh vien (Excel va LibreOffice hieu giong nhau), dung o quy tac dau tien dung
    T = Side(style="thin", color="000000")
    RED = PatternFill("solid", bgColor="FFC7CE")
    WH = Font(color="FFFFFF")
    for rg, r, r0, cuoi_bang in ((f"H{P0}", P0, None, False), (f"H{P0 + 1}:H{P1 - 1}", P0 + 1, P0, False),
                                  (f"H{P1}", P1, P1 - 1, True)):
        B = T if cuoi_bang else None
        thieu = f'AND(TRIM($A{r})<>"",$J{r}="")'
        ws.conditional_formatting.add(rg, FormulaRule(formula=[thieu], fill=RED,
                                      border=Border(left=T, right=T, top=T, bottom=B), stopIfTrue=True))
        if r0:
            noi = f'AND(TRIM($A{r})<>"",TRIM($A{r0})<>"",$J{r}=$J{r0},$J{r}<>"")'
            ws.conditional_formatting.add(rg, FormulaRule(formula=[noi], font=WH,
                                          border=Border(left=T, right=T, bottom=B), stopIfTrue=True))
            ws.conditional_formatting.add(rg, FormulaRule(formula=[f"NOT({noi})"],
                                          border=Border(left=T, right=T, top=T, bottom=B), stopIfTrue=True))

    # --- in A4 doc, trang den ---
    ws.print_area = f"B1:H{cuoi}"
    ws.page_setup.orientation = "portrait"
    ws.page_setup.paperSize = ws.PAPERSIZE_A4
    ws.page_setup.fitToWidth = 1
    ws.page_setup.fitToHeight = 1
    ws.page_setup.blackAndWhite = True
    ws.sheet_properties.pageSetUpPr.fitToPage = True
    ws.print_options.horizontalCentered = True
    ws.page_margins.left = 0.6
    ws.page_margins.right = 0.5
    ws.page_margins.top = 0.6
    ws.page_margins.bottom = 0.5
    ws.protection = SheetProtection(sheet=True, objects=True, scenarios=True,
                                    formatCells=True, formatColumns=True, formatRows=True,
                                    selectLockedCells=False, selectUnlockedCells=False)
    ws["K23"].value = "Cách gõ giờ:  GIỜ.PHÚT\nVí dụ:  19.00   7.30   16.45\nGiờ ra tự = giờ vào + 9 tiếng\n(gõ đè được nếu ca khác)"
    ws["K23"].font = f(11, False, "595959", True)
    ws["K23"].alignment = Alignment(wrap_text=True, vertical="top", indent=1)
    ws.merge_cells("K23:K25")
    ws["K23"].border = Border(left=Side(style="thin", color="BFBFBF"))
    ws.sheet_view.selection[0].activeCell = f"A{P0}"
    ws.sheet_view.selection[0].sqref = f"A{P0}"
    return ws



def sheet_so(wb):
    ws = wb.create_sheet("SO TANG CA", 2)
    ws.sheet_properties.tabColor = "7030A0"
    ws.sheet_view.showGridLines = False
    cols = [("Ngày", 12), ("Thứ", 10), ("STT", 6), ("Tên gọi", 12), ("Họ và tên", 26), ("Làm từ", 9), ("Làm đến", 9),
            ("TC từ", 9), ("TC đến", 9), ("Số giờ TC", 9), ("Lý do tăng ca", 34), ("Ghi chú phiếu", 26), ("Lưu lúc", 16)]
    from openpyxl.utils import get_column_letter as CL
    for i, (t, w) in enumerate(cols, 1):
        ws.column_dimensions[CL(i)].width = w
    ws.merge_cells("A1:M1")
    c = ws["A1"]
    c.value = "SỔ TĂNG CA  –  TỔ TƯƠI SỐNG"
    c.font = f(18, True, "FFFFFF")
    c.fill = PatternFill("solid", fgColor="7030A0")
    c.alignment = Alignment(horizontal="center", vertical="center")
    ws.row_dimensions[1].height = 32
    ws.merge_cells("A2:M2")
    ws["A2"].value = ("Tự ghi khi bấm LƯU PHIẾU ở sheet PHIẾU TĂNG CA (mỗi người 1 dòng). "
                      "Bấm mũi tên ở dòng tiêu đề để lọc theo ngày / tên.")
    ws["A2"].font = f(11, False, "7F7F7F", True)
    ws["A2"].alignment = Alignment(horizontal="center")
    ws["A3"].value = '="Tổng: "&COUNTA(A5:A20000)&" dòng"'
    ws["A3"].font = f(12, True, "7030A0")
    ws.merge_cells("A3:C3")
    ws["I3"].value = "Cộng giờ:"
    ws["I3"].font = f(12, True, "7030A0")
    ws["I3"].alignment = Alignment(horizontal="right")
    ws["J3"].value = "=SUBTOTAL(9,J5:J20000)"
    ws["J3"].font = f(12, True, "7030A0")
    ws["J3"].number_format = "0.0#"
    ws["J3"].alignment = Alignment(horizontal="center")
    ws["K3"].value = "(cộng theo dòng đang lọc)"
    ws["K3"].font = f(10, False, "7F7F7F", True)
    for i, (t, w) in enumerate(cols, 1):
        c = ws.cell(4, i, t)
        c.font = f(12, True, "FFFFFF")
        c.fill = PatternFill("solid", fgColor="8E5CC2")
        c.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
        c.border = BOX
    ws.row_dimensions[4].height = 30
    fmt = {1: "dd/mm/yyyy", 6: GIO_SO, 7: GIO_SO, 8: GIO_SO, 9: GIO_SO, 10: "0.0#", 13: "dd/mm/yyyy hh:mm"}
    for r in range(5, 1005):
        for i in range(1, 14):
            c = ws.cell(r, i)
            c.font = f(12, i == 5)
            c.alignment = Alignment(horizontal="left" if i in (4, 5, 11, 12) else "center", vertical="center",
                                    indent=1 if i in (4, 5, 11, 12) else 0)
            if i in fmt:
                c.number_format = fmt[i]
    ws.conditional_formatting.add("A5:M20000", FormulaRule(
        formula=['AND($A5<>"",MOD(DAY($A5),2)=0)'], fill=PatternFill("solid", bgColor="EDE4F5"),
        border=Border(left=thin, right=thin, top=thin, bottom=thin), stopIfTrue=True))
    ws.conditional_formatting.add("A5:M20000", FormulaRule(
        formula=['$A5<>""'], border=Border(left=thin, right=thin, top=thin, bottom=thin), stopIfTrue=True))
    ws.auto_filter.ref = "A4:M4"
    ws.freeze_panes = "A5"
    ws.page_setup.orientation = "landscape"
    ws.page_setup.paperSize = ws.PAPERSIZE_A4
    ws.page_setup.fitToWidth = 1
    ws.page_setup.fitToHeight = 0
    ws.sheet_properties.pageSetUpPr.fitToPage = True
    ws.print_title_rows = "4:4"
    return ws



TH0, TH1 = 10, 49        # 40 dong tong hop


def sheet_tong_hop(wb):
    import datetime as dt
    tt = wb["TINH TOAN"]
    ws = wb.create_sheet("TONG HOP THANG", 3)
    ws.sheet_properties.tabColor = "BF8F00"
    ws.sheet_view.showGridLines = False
    for k, w in {"A": 17, "B": 6, "C": 32, "D": 15, "E": 15, "F": 24, "G": 3, "H": 30}.items():
        ws.column_dimensions[k].width = w
    VANG = PatternFill("solid", fgColor="FFF2CC")
    den = Side(style="thin", color="000000")
    BX = Border(left=den, right=den, top=den, bottom=den)
    unlock = openpyxl.styles.Protection(locked=False)
    C = Alignment(horizontal="center", vertical="center", wrap_text=True)

    def put(ref, val, font, align=C, merge=None):
        if merge:
            ws.merge_cells(merge)
        ws[ref].value = val
        ws[ref].font = font
        ws[ref].alignment = align
        return ws[ref]

    # vung nhap
    put("A1", "◄ VÙNG NHẬP\n(không in)", f(10, True, "BF8F00"))
    ws.row_dimensions[1].height = 30
    hom_nay = dt.date.today()
    for lab, ref_l, ref_v, val, lo, hi in (("THÁNG ▼", "A3", "A4", hom_nay.month, 1, 12),
                                          ("NĂM ▼", "A6", "A7", hom_nay.year, 2020, 2100)):
        put(ref_l, lab, f(11, True, "FFFFFF")).fill = PatternFill("solid", fgColor="BF8F00")
        c = ws[ref_v]
        c.value = val
        c.font = f(14, True, "C00000")
        c.alignment = C
        c.fill = VANG
        c.protection = unlock
        c.border = Border(left=Side(style="medium"), right=Side(style="medium"), top=Side(style="medium"), bottom=Side(style="medium"))
        dv = DataValidation(type="whole", operator="between", formula1=str(lo), formula2=str(hi), allow_blank=False,
                            showErrorMessage=True, errorTitle="Sai", error=f"Gõ số từ {lo} đến {hi}")
        dv.add(ref_v)
        ws.add_data_validation(dv)
    ws.row_dimensions[4].height = 24
    ws.row_dimensions[7].height = 24
    put("A8", "Đổi tháng/năm → bảng tự tính lại từ SỔ TĂNG CA", f(9, False, "7F7F7F", True))
    ws.row_dimensions[8].height = 36

    # ngay dau thang / dau thang sau (o an)
    ws["J1"] = "=DATE(A7,A4,1)"
    ws["J2"] = "=DATE(A7,A4+1,1)"
    ws.column_dimensions["J"].hidden = True
    S, E = "'TONG HOP THANG'!$J$1", "'TONG HOP THANG'!$J$2"

    # tinh toan an: moi nguoi trong DANH SACH -> so ngay, so gio trong thang
    tt["E4"], tt["F4"], tt["G4"] = "Số ngày TC tháng", "Giờ TC tháng", "Đếm"
    tt[f"G{DS0 - 1}"] = 0
    for i in range(DS0, DS1 + 1):
        crit = (f"'SO TANG CA'!$D:$D,TRIM('DANH SACH'!$B{i}),'SO TANG CA'!$A:$A,\">=\"&{S},"
                f"'SO TANG CA'!$A:$A,\"<\"&{E}")
        tt[f"E{i}"] = f"=IF(TRIM('DANH SACH'!$B{i})=\"\",0,COUNTIFS({crit}))"
        tt[f"F{i}"] = f"=IF(TRIM('DANH SACH'!$B{i})=\"\",0,SUMIFS('SO TANG CA'!$J:$J,{crit}))"
        tt[f"G{i}"] = f"=IF(E{i}>0,MAX(G${DS0 - 1}:G{i - 1})+1,\"\")"

    # dau trang
    put("B1", "CÔNG TY CỔ PHẦN", f(12, True), merge="B1:C1")
    put("B2", "VIỆT NAM KỸ NGHỆ SÚC SẢN", f(12, True), merge="B2:C2")
    put("B3", "KHO VẬN", Font(name=FONT, size=12, bold=True, underline="single"), merge="B3:C3")
    put("D3", '="Ngày "&TEXT(DAY(TODAY()),"00")&" tháng "&TEXT(MONTH(TODAY()),"00")&" năm "&YEAR(TODAY())',
        f(12, False, "000000", True), merge="D3:F3")
    ws.row_dimensions[4].height = 24
    put("B5", "BẢNG TỔNG HỢP TĂNG CA", f(20, True), merge="B5:F5")
    ws.row_dimensions[5].height = 32
    put("B6", '="Tháng "&TEXT(A4,"00")&" năm "&A7', f(14, True), merge="B6:F6")
    ws.row_dimensions[6].height = 22
    put("B7", "Tổ công tác:  Tổ Tươi Sống", f(13, True), Alignment(horizontal="left", vertical="center"), merge="B7:D7")
    put("E7", f'="Số người tăng ca:  "&COUNT(D{TH0}:D{TH1})', f(13, True),
        Alignment(horizontal="right", vertical="center"), merge="E7:F7")
    ws.row_dimensions[7].height = 22
    ws.row_dimensions[8].height = 8
    for k, t in zip("BCDEF", ("STT", "Họ và tên nhân viên", "Số ngày\ntăng ca", "Tổng giờ\ntăng ca", "Ghi chú")):
        c = put(f"{k}9", t, f(12, True))
        c.border = BX
        c.fill = PatternFill("solid", fgColor="D9E1F2")
    ws.row_dimensions[9].height = 36
    for r in range(TH0, TH1 + 1):
        k = r - TH0 + 1
        ws.row_dimensions[r].height = 17
        m = f"MATCH({k},'TINH TOAN'!$G${DS0}:$G${DS1},0)"
        ws[f"B{r}"] = f'=IF(ISNUMBER({m}),{k},"")'
        ws[f"C{r}"] = f"=IFERROR(INDEX('DANH SACH'!$C${DS0}:$C${DS1},{m}),\"\")"
        ws[f"D{r}"] = f"=IFERROR(INDEX('TINH TOAN'!$E${DS0}:$E${DS1},{m}),\"\")"
        ws[f"E{r}"] = f"=IFERROR(INDEX('TINH TOAN'!$F${DS0}:$F${DS1},{m}),\"\")"
        for col in "BCDEF":
            c = ws[f"{col}{r}"]
            c.border = BX
            c.font = f(12, col == "C")
            c.alignment = Alignment(horizontal="left" if col == "C" else "center", vertical="center",
                                    indent=1 if col == "C" else 0, shrink_to_fit=(col == "C"))
        ws[f"E{r}"].number_format = "0.0#"
    tr = TH1 + 1
    put(f"B{tr}", "TỔNG CỘNG", f(12, True), merge=f"B{tr}:C{tr}")
    ws[f"D{tr}"] = f"=SUM(D{TH0}:D{TH1})"
    ws[f"E{tr}"] = f"=SUM(E{TH0}:E{TH1})"
    ws[f"E{tr}"].number_format = "0.0#"
    for col in "BCDEF":
        c = ws[f"{col}{tr}"]
        c.border = Border(left=den, right=den, top=Side(style="double"), bottom=den)
        c.font = f(12, True)
        c.alignment = C
        c.fill = PatternFill("solid", fgColor="D9E1F2")
    ws.row_dimensions[tr].height = 22
    # kiem tra khop so (khong in)
    put(f"H{tr}", f'=IF(COUNTIFS(\'SO TANG CA\'!$A:$A,">="&{S},\'SO TANG CA\'!$A:$A,"<"&{E})<>D{tr},'
                  f'"⚠ Sổ có "&(COUNTIFS(\'SO TANG CA\'!$A:$A,">="&{S},\'SO TANG CA\'!$A:$A,"<"&{E})-D{tr})'
                  f'&" dòng tên không có trong DANH SÁCH","✓ Khớp với SỔ TĂNG CA")',
        f(10, True, "C00000"), Alignment(horizontal="left", vertical="center", wrap_text=True))
    ws.conditional_formatting.add(f"H{tr}", FormulaRule(formula=[f'LEFT(H{tr},1)="✓"'], font=Font(color="2E7D32")))
    put(f"H{TH0 + 2}", f'=IF(COUNT(\'TINH TOAN\'!$G${DS0}:$G${DS1})>{TH1 - TH0 + 1},"⚠ Quá {TH1 - TH0 + 1} người, bảng không đủ dòng","")',
        f(10, True, "C00000"), Alignment(horizontal="left", vertical="center", wrap_text=True))
    ws.conditional_formatting.add(f"B{TH0}:F{TH1}", FormulaRule(
        formula=[f'AND($B{TH0}<>"",MOD($B{TH0},2)=0)'], fill=PatternFill("solid", bgColor="F2F2F2")))

    # chu ky
    kr = tr + 2
    for rng, t in (("B{0}:C{0}", "NGƯỜI LẬP"), ("D{0}:E{0}", "TỔ TRƯỞNG"), ("F{0}:F{0}", "BAN QUẢN ĐỐC")):
        a = rng.format(kr).split(":")[0]
        put(a, t, f(12, True), merge=rng.format(kr) if rng[0] != "F" else None)
        a = rng.format(kr + 1).split(":")[0]
        put(a, "(Ký, ghi rõ họ tên)", f(11, False, "000000", True), merge=rng.format(kr + 1) if rng[0] != "F" else None)
        a = rng.format(kr + 6).split(":")[0]
        c = put(a, None, f(12, True), merge=rng.format(kr + 6) if rng[0] != "F" else None)
    for r in range(kr + 2, kr + 6):
        ws.row_dimensions[r].height = 20
    ws.row_dimensions[kr + 6].height = 24
    for col in "BCDEF":
        ws[f"{col}{kr + 6}"].protection = unlock
    ws[f"A{kr + 6}"].value = "◄ gõ họ tên người ký"
    ws[f"A{kr + 6}"].font = f(9, False, "7F7F7F", True)
    ws[f"A{kr + 6}"].alignment = C
    cuoi = kr + 6

    ws.print_area = f"B1:F{cuoi}"
    ws.page_setup.orientation = "portrait"
    ws.page_setup.paperSize = ws.PAPERSIZE_A4
    ws.page_setup.fitToWidth = 1
    ws.page_setup.fitToHeight = 1
    ws.page_setup.blackAndWhite = True
    ws.sheet_properties.pageSetUpPr.fitToPage = True
    ws.print_options.horizontalCentered = True
    ws.page_margins.left = 0.6
    ws.page_margins.right = 0.5
    ws.page_margins.top = 0.5
    ws.page_margins.bottom = 0.4
    ws.protection = SheetProtection(sheet=True, objects=True, scenarios=True,
                                    formatCells=True, formatColumns=True, formatRows=True,
                                    selectLockedCells=False, selectUnlockedCells=False)
    return ws


def bao_ve(wb, mk):
    """Khoa tat ca sheet bang mat khau, an cong thuc, khoa cau truc file."""
    from openpyxl.workbook.protection import WorkbookProtection
    for ws in wb.worksheets:
        for row in ws.iter_rows():
            for c in row:
                if isinstance(c.value, str) and c.value.startswith("=") and c.protection.locked:
                    c.protection = openpyxl.styles.Protection(locked=True, hidden=True)
        so = ws.title == "SO TANG CA"
        ws.protection = SheetProtection(sheet=True, objects=True, scenarios=True,
                                        formatCells=True, formatColumns=True, formatRows=True,
                                        selectLockedCells=False, selectUnlockedCells=False,
                                        autoFilter=not so, sort=True)
        ws.protection.password = mk
    wb.security = WorkbookProtection(workbookPassword=mk, lockStructure=True)


def build_bas(src_path, dst_path, test=False, mk=""):
    src = open(src_path, encoding="utf-8").read()
    src = src.replace("@@MK@@", mk).replace("@@CTRA@@", cong_thuc_ra("{r}").replace('"', '""'))
    if test:
        a, b = src.index("'@@HOI_BEGIN"), src.index("'@@HOI_END")
        src = src[:a] + open(os.path.join(HERE, "test_stub.bas"), encoding="utf-8").read() + src[b + len("'@@HOI_END"):]
        for tag in ("NHAP", "PRINT"):
            a, b = src.index(f"'@@{tag}_BEGIN"), src.index(f"'@@{tag}_END")
            src = src[:a] + src[b + len(f"'@@{tag}_END"):]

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


def main(goc, out, test=False, trong=False):
    from xlsm_tool import make_xlsm
    mk = os.environ.get("PTC_MK", "")
    if not mk:
        sys.exit("Thieu mat khau: dat bien moi truong PTC_MK (khong ghi mat khau vao ma nguon).")
    ds = doc_danh_sach(goc)
    wb = openpyxl.Workbook()
    sheet_danh_sach(wb, ds)
    sheet_ly_do(wb)
    ngay, mau = doc_phieu_mau(goc, ds)
    if trong:   # ban chinh thuc: phieu trong, ngay hom nay
        import datetime as _dt
        ngay, mau = _dt.datetime.combine(_dt.date.today(), _dt.time()), []
    sheet_phieu(wb, ngay, mau)
    sheet_so(wb)
    sheet_tinh_toan(wb)
    sheet_tong_hop(wb)
    from openpyxl.workbook.defined_name import DefinedName
    pa = DefinedName("_xlnm.Print_Area", localSheetId=0,
                     attr_text=f"OFFSET('DANH SACH'!$A$1,0,0,4+MAX(1,COUNTIF('DANH SACH'!$C${DS0}:$C${DS1},\"?*\")),5)")
    wb["DANH SACH"].defined_names["_xlnm.Print_Area"] = pa
    bao_ve(wb, mk)
    wb.properties.title = f"Phiếu Tăng Ca {VERSION}"
    tmp = tempfile.mkdtemp()
    xlsx = os.path.join(tmp, "t.xlsx")
    wb.save(xlsx)
    bas = build_bas(os.path.join(HERE, "TangCa_src.bas"), os.path.join(tmp, "TangCa.bas"), test, mk)
    vbin = os.path.join(tmp, "vbaProject.bin")
    subprocess.run([sys.executable, os.path.join(HERE, "lo_vba.py"), bas, vbin], check=True)
    ws = wb["DANH SACH"]
    btn = {"DANH SACH": [
        nut(ws, "B", 2, 4, 190, "+   THÊM NHÂN SỰ", "ThemNhanSu", "2E7D32"),
        nut(ws, "C", 2, 120, 190, "×   XÓA NHÂN SỰ", "XoaNhanSu", "C62828"),
    ]}
    wp = wb["PHIEU TANG CA"]
    btn["PHIEU TANG CA"] = [
        nut(wp, "K", 9, 14, 200, "IN PHIẾU", "InPhieu", "1F4E78"),
        nut(wp, "K", 12, 14, 200, "LƯU PHIẾU VÀO SỔ", "LuuPhieu", "2E7D32"),
        nut(wp, "K", 15, 14, 200, "PHIẾU MỚI", "PhieuMoi", "C55A11"),
        nut(wp, "K", 19, 14, 200, "MỞ LẠI PHIẾU CŨ", "MoPhieuCu", "595959"),
    ]
    wt = wb["TONG HOP THANG"]
    btn["TONG HOP THANG"] = [nut(wt, "H", 3, 14, 200, "IN TỔNG HỢP", "InTongHop", "1F4E78")]
    make_xlsm(xlsx, vbin, btn, wb, out)
    print("Da tao:", out, "-", len(ds), "nguoi")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], test=("--test" in sys.argv), trong=("--trong" in sys.argv))
