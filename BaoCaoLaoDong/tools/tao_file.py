# -*- coding: utf-8 -*-
"""Tao file BAO CAO LAO DONG tong hop Kho + Boc Xep (Excel 2016).
Chay: python3 tao_file.py <kho.xlsm> <bx.xlsm> <file_ra.xlsx>
Lay danh sach + lich mau tu 2 file cu cua Thi.
"""
import sys, datetime
import openpyxl
from openpyxl.styles import Font, Alignment, PatternFill, Border, Side
from openpyxl.formatting.rule import FormulaRule
from openpyxl.worksheet.datavalidation import DataValidation
from openpyxl.worksheet.pagebreak import Break
from openpyxl.utils import get_column_letter as CL

VERSION = "v1.0"
FONT = "Times New Roman"
DS0, DS1 = 5, 64          # dong danh sach nhan su (60 nguoi)
L0, L1 = 6, 45            # dong lich (40 dong viec)
DAYCOLS = [CL(6 + d) for d in range(7)]   # F..L
NROW = 30                 # so dong nguoi moi phieu
BLK = 40                  # chieu cao 1 phieu
SH_DS, SH_K, SH_B = "DANH SACH", "LICH KHO", "LICH BOC XEP"
SH_PK, SH_PB, SH_T = "PHIEU KHO", "PHIEU BOC XEP", "TINH TOAN"
THU = 'CHOOSE(WEEKDAY({d}),"Chủ nhật","Thứ Hai","Thứ Ba","Thứ Tư","Thứ Năm","Thứ Sáu","Thứ Bảy")'

thin = Side(style="thin", color="555555")
BOX = Border(left=thin, right=thin, top=thin, bottom=thin)
C_HEAD = PatternFill("solid", fgColor="1F4E78")
C_SUB = PatternFill("solid", fgColor="DDEBF7")
C_IN = PatternFill("solid", fgColor="FFF2CC")
CENTER = Alignment(horizontal="center", vertical="center", wrap_text=True)
LEFT = Alignment(horizontal="left", vertical="center", wrap_text=True)


def q(name):
    return "'" + name + "'"


def f(sz=12, b=False, color="000000", i=False):
    return Font(name=FONT, size=sz, bold=b, color=color, italic=i)


def put(ws, ref, val, font=None, align=None, fill=None, border=None, fmt=None):
    c = ws[ref]
    c.value = val
    if font: c.font = font
    if align: c.alignment = align
    if fill: c.fill = fill
    if border: c.border = border
    if fmt: c.number_format = fmt
    return c


# ---------------- doc file cu ----------------
def val(ws, ref):
    v = ws[ref].value
    while isinstance(v, str) and v.startswith("=+"):
        v = ws[v[2:]].value
    if isinstance(v, str):
        v = v.strip()
    return v


def doc_cu(kho_path, bx_path):
    wk = openpyxl.load_workbook(kho_path)
    wb = openpyxl.load_workbook(bx_path)
    pk, tk = wk["Kho"], wk["TS(Kho) "]
    pb, tb = wb["FORMBOCXEP"], wb["BX"]
    ds = []
    seen = set()
    for r in range(7, 27):
        ds.append([val(tk, f"B{r}"), val(tk, f"C{r}"), "KHO", ""]); seen.add(val(tk, f"C{r}"))
    for r in range(7, 19):
        if val(tb, f"C{r}") in seen:
            continue
        ds.append([val(tb, f"B{r}"), val(tb, f"C{r}"), "BX", ""]); seen.add(val(tb, f"C{r}"))
    ds.append(["Cường (chưa có họ tên)", "Cường", "BX", "Có trong lịch BX nhưng phiếu cũ thiếu"])
    for p in ds:
        if "ung" in (p[0] or "").lower().replace("ứ", "u"):
            p[3] = p[3] or "Cung ứng"

    def lich(ws, r0, r1, cols, sang, dem):
        rows = []
        for r in range(r0, r1 + 1):
            ca = "Sáng" if r in sang else ("Đêm" if r in dem else "Nghỉ")
            rows.append([val(ws, f"B{r}"), val(ws, f"C{r}"), val(ws, f"D{r}"), ca,
                         [val(ws, f"{c}{r}") for c in cols]])
        return rows
    lk = lich(pk, 5, 31, "EFGHIJK", {5, 6}, set(range(7, 25)))
    lb = lich(pb, 5, 21, "EFGHIJK", {5}, set(range(6, 17)))
    return ds, lk, lb


# ---------------- sheet HUONG DAN ----------------
def sheet_hd(ws):
    ws.column_dimensions["A"].width = 4
    ws.column_dimensions["B"].width = 110
    put(ws, "B2", f"BÁO CÁO LAO ĐỘNG TUẦN - KHO + BỐC XẾP  ({VERSION})", f(18, True, "1F4E78"))
    lines = [
        "1. DANH SACH: nhập 1 lần. Cột TÊN GỌI phải KHÔNG TRÙNG (tô đỏ nếu trùng). Tổ chính: KHO hoặc BX.",
        "2. LICH KHO: gõ ngày THỨ HAI đầu tuần vào ô vàng F2. 6 ngày sau tự nhảy (LICH BOC XEP dùng chung ngày này).",
        "3. LICH KHO và LICH BOC XEP: gõ / dán tên gọi vào 7 cột ngày. Cột CA: Sáng / Đêm / Nghỉ (tự điền theo giờ vô, sửa được).",
        "4. PHIEU KHO và PHIEU BOC XEP tự ra 7 phiếu cho 7 ngày (mỗi phiếu 1 trang A4). Không cần copy gì.",
        "5. Người chuyển tổ: ngày nào tên nằm trong lịch tổ nào thì tự lên phiếu tổ đó.",
        "6. Người không có trong lịch ngày đó: vẫn hiện ở phiếu tổ chính, dòng tô VÀNG để Thi kiểm.",
        "",
        "MÀU BÁO LỖI ở 2 sheet LICH:",
        "   - ĐỎ: tên gõ sai, không có trong DANH SACH (phiếu sẽ không tính người này).",
        "   - CAM: 1 người bị xếp 2 chỗ trở lên trong cùng 1 ngày (tính cả 2 tổ).",
        "   - Cột CA đỏ: dòng có tên nhưng chưa chọn Sáng / Đêm / Nghỉ.",
        "",
        "KHÔNG gõ vào 2 sheet PHIEU (toàn công thức). Sheet TINH TOAN ẩn, không sửa.",
    ]
    for i, t in enumerate(lines):
        put(ws, f"B{4 + i}", t, f(13, t.startswith("MÀU")), LEFT)


# ---------------- sheet DANH SACH ----------------
def sheet_ds(ws, ds):
    widths = {"A": 7, "B": 34, "C": 14, "D": 12, "E": 40}
    for k, w in widths.items():
        ws.column_dimensions[k].width = w
    ws.merge_cells("A1:E1")
    put(ws, "A1", "DANH SÁCH NHÂN SỰ - TỔ TƯƠI SỐNG (KHO + BỐC XẾP)", f(16, True, "1F4E78"), CENTER)
    ws.merge_cells("A2:E2")
    put(ws, "A2", "Tên gọi = tên gõ trong lịch, không được trùng. Tổ chính chỉ dùng khi người đó không có trong lịch ngày đó.",
        f(11, i=True, color="7F7F7F"), CENTER)
    for col, t in zip("ABCDE", ["STT", "HỌ VÀ TÊN", "TÊN GỌI", "TỔ CHÍNH", "GHI CHÚ"]):
        put(ws, f"{col}4", t, f(12, True, "FFFFFF"), CENTER, C_HEAD, BOX)
    ws.row_dimensions[4].height = 24
    for i, r in enumerate(range(DS0, DS1 + 1)):
        put(ws, f"A{r}", f'=IF(C{r}="","",COUNTA($C${DS0}:C{r}))', f(12), CENTER, border=BOX)
        p = ds[i] if i < len(ds) else [None, None, None, None]
        put(ws, f"B{r}", p[0], f(12), LEFT, border=BOX)
        put(ws, f"C{r}", p[1], f(12, True), CENTER, border=BOX)
        put(ws, f"D{r}", p[2], f(12), CENTER, border=BOX)
        put(ws, f"E{r}", p[3] or None, f(11), LEFT, border=BOX)
    dv = DataValidation(type="list", formula1='"KHO,BX"', allow_blank=True)
    ws.add_data_validation(dv); dv.add(f"D{DS0}:D{DS1}")
    red = PatternFill("solid", fgColor="FF9999")
    ws.conditional_formatting.add(f"C{DS0}:C{DS1}", FormulaRule(
        formula=[f'AND(C{DS0}<>"",COUNTIF($C${DS0}:$C${DS1},C{DS0})>1)'], fill=red))
    ws.conditional_formatting.add(f"D{DS0}:D{DS1}", FormulaRule(
        formula=[f'AND(C{DS0}<>"",D{DS0}="")'], fill=red))
    ws.freeze_panes = "A5"
    ws.page_setup.paperSize = 9
    ws.page_setup.fitToWidth = 1; ws.page_setup.fitToHeight = 1
    ws.sheet_properties.pageSetUpPr.fitToPage = True
    ws.print_title_rows = "4:4"


# ---------------- sheet LICH ----------------
def sheet_lich(ws, ten_to, rows, is_kho):
    widths = {"A": 5, "B": 30, "C": 8, "D": 8, "E": 8}
    for k, w in widths.items():
        ws.column_dimensions[k].width = w
    for c in DAYCOLS:
        ws.column_dimensions[c].width = 12
    ws.merge_cells("A1:L1")
    put(ws, "A1", f"PHÂN CÔNG NHÂN VIÊN {ten_to} - TỔ TƯƠI SỐNG - KHO VẬN", f(16, True, "1F4E78"), CENTER)
    ws.row_dimensions[1].height = 26
    ws.merge_cells("A2:E2")
    put(ws, "A2", "Ngày THỨ HAI đầu tuần  →", f(13, True), Alignment(horizontal="right", vertical="center"))
    if is_kho:
        put(ws, "F2", datetime.date(2026, 11, 23), f(13, True, "C00000"), CENTER, C_IN, BOX, "dd/mm/yyyy")
        ws.merge_cells("G2:L2")
        put(ws, "G2", f'=IF(F2="","",IF(WEEKDAY(F2)<>2,"⚠ Ngày này không phải Thứ Hai!","Tuần: "&TEXT(F2,"dd/mm")&" đến "&TEXT(F2+6,"dd/mm/yyyy")))',
            f(12, True, "C00000"), LEFT)
    else:
        put(ws, "F2", f"={q(SH_K)}!F2", f(13, True), CENTER, C_SUB, BOX, "dd/mm/yyyy")
        ws.merge_cells("G2:L2")
        put(ws, "G2", "(lấy theo LICH KHO, đổi ngày ở sheet LICH KHO)", f(11, i=True, color="7F7F7F"), LEFT)
    for col, t in zip("ABCDE", ["STT", "CÔNG VIỆC", "Giờ vô", "Giờ về", "CA"]):
        ws.merge_cells(f"{col}4:{col}5")
        put(ws, f"{col}4", t, f(12, True, "FFFFFF"), CENTER, C_HEAD, BOX)
        ws[f"{col}5"].border = BOX
    for d, c in enumerate(DAYCOLS):
        put(ws, f"{c}4", "=" + THU.format(d=f"$F$2+{d}"), f(12, True, "FFFFFF"), CENTER, C_HEAD, BOX)
        put(ws, f"{c}5", f"=$F$2+{d}", f(12, True), CENTER, C_SUB, BOX, "dd/mm")
    ws.row_dimensions[4].height = 20
    for i, r in enumerate(range(L0, L1 + 1)):
        put(ws, f"A{r}", f"=ROW()-{L0 - 1}", f(11, color="7F7F7F"), CENTER, border=BOX)
        if i < len(rows):
            job, gv, gr, ca, names = rows[i]
            put(ws, f"B{r}", job, f(12), LEFT, border=BOX)
            put(ws, f"C{r}", gv, f(11), CENTER, border=BOX)
            put(ws, f"D{r}", gr, f(11), CENTER, border=BOX)
            put(ws, f"E{r}", ca, f(12, True), CENTER, border=BOX)
            for c, n in zip(DAYCOLS, names):
                put(ws, f"{c}{r}", n, f(12), CENTER, border=BOX)
        else:
            for c in "BCD":
                ws[f"{c}{r}"].border = BOX; ws[f"{c}{r}"].font = f(12)
            ws[f"B{r}"].alignment = LEFT; ws[f"C{r}"].alignment = CENTER; ws[f"D{r}"].alignment = CENTER
            put(ws, f"E{r}", f'=IFERROR(IF(C{r}="","",IF(VALUE(LEFT(C{r},2))<12,"Sáng","Đêm")),"")',
                f(12, True), CENTER, border=BOX)
            for c in DAYCOLS:
                put(ws, f"{c}{r}", None, f(12), CENTER, border=BOX)
    # dong tong
    tr = L1 + 2
    labels = [("Số người Ca Sáng", "Sáng"), ("Số người Ca Đêm", "Đêm"), ("Số người Nghỉ", "Nghỉ")]
    for k, (lab, ca) in enumerate(labels):
        r = tr + k
        ws.merge_cells(f"A{r}:E{r}")
        put(ws, f"A{r}", lab, f(12, True), Alignment(horizontal="right", vertical="center"), C_SUB, BOX)
        for c in DAYCOLS:
            put(ws, f"{c}{r}", f'=COUNTIFS($E${L0}:$E${L1},"{ca}",{c}${L0}:{c}${L1},"?*")',
                f(12, True), CENTER, C_SUB, BOX)
    if is_kho:
        r = tr + 3
        ws.merge_cells(f"A{r}:E{r}")
        put(ws, f"A{r}", "Người trong DANH SACH chưa có lịch (cả 2 tổ)", f(12, True, "C00000"),
            Alignment(horizontal="right", vertical="center"), C_IN, BOX)
        for d, c in enumerate(DAYCOLS):
            base = 3 + d * 8
            put(ws, f"{c}{r}", f'=COUNTIFS({q(SH_T)}!$A${DS0}:$A${DS1},"?*",{q(SH_T)}!{CL(base)}${DS0}:{CL(base)}${DS1},0,{q(SH_T)}!{CL(base+1)}${DS0}:{CL(base+1)}${DS1},0)',
                f(12, True, "C00000"), CENTER, C_IN, BOX)
    # data validation
    dv1 = DataValidation(type="list", formula1='"Sáng,Đêm,Nghỉ"', allow_blank=True)
    ws.add_data_validation(dv1); dv1.add(f"E{L0}:E{L1}")
    dv2 = DataValidation(type="list", formula1=f"={q(SH_DS)}!$C${DS0}:$C${DS1}", allow_blank=True,
                         showErrorMessage=False)
    ws.add_data_validation(dv2); dv2.add(f"F{L0}:L{L1}")
    # to mau
    rng = f"F{L0}:L{L1}"
    ws.conditional_formatting.add(rng, FormulaRule(
        formula=[f'AND(F{L0}<>"",COUNTIF({q(SH_DS)}!$C${DS0}:$C${DS1},F{L0})=0)'],
        fill=PatternFill("solid", fgColor="FF7C80"), font=Font(bold=True, color="FFFFFF"), stopIfTrue=True))
    ws.conditional_formatting.add(rng, FormulaRule(
        formula=[f'AND(F{L0}<>"",COUNTIF({q(SH_K)}!F${L0}:F${L1},F{L0})+COUNTIF({q(SH_B)}!F${L0}:F${L1},F{L0})>1)'],
        fill=PatternFill("solid", fgColor="FFC000"), font=Font(bold=True), stopIfTrue=True))
    ws.conditional_formatting.add(f"E{L0}:E{L1}", FormulaRule(
        formula=[f'AND(E{L0}="",COUNTA($F{L0}:$L{L0})>0)'], fill=PatternFill("solid", fgColor="FF7C80"), stopIfTrue=True))
    ws.conditional_formatting.add(f"A{L0}:L{L1}", FormulaRule(
        formula=[f'$E{L0}="Nghỉ"'], fill=PatternFill("solid", fgColor="FCE4D6")))
    ws.conditional_formatting.add(f"A{L0}:L{L1}", FormulaRule(
        formula=[f'$E{L0}="Sáng"'], fill=PatternFill("solid", fgColor="FFF9E5")))
    ws.freeze_panes = f"F{L0}"
    ws.page_setup.paperSize = 9; ws.page_setup.orientation = "landscape"
    ws.page_setup.fitToWidth = 1; ws.page_setup.fitToHeight = 1
    ws.sheet_properties.pageSetUpPr.fitToPage = True
    ws.print_area = f"A1:L{tr + 3}"
    ws.page_margins.left = ws.page_margins.right = 0.3
    ws.page_margins.top = ws.page_margins.bottom = 0.4


# ---------------- sheet TINH TOAN ----------------
def sheet_tt(ws):
    put(ws, "A1", "SHEET TÍNH TOÁN - KHÔNG SỬA", f(12, True, "C00000"))
    put(ws, "A4", "Tên gọi", f(10, True)); put(ws, "B4", "Tổ chính", f(10, True))
    heads = ["nKho", "nBX", "Tổ", "Sáng", "Đêm", "Nghỉ", "idxKHO", "idxBX"]
    for d in range(7):
        base = 3 + d * 8
        put(ws, f"{CL(base)}3", f"Ngày {d + 1}", f(10, True))
        for k, h in enumerate(heads):
            put(ws, f"{CL(base + k)}4", h, f(10, True))
    for r in range(DS0, DS1 + 1):
        ws[f"A{r}"] = f'=IF(TRIM({q(SH_DS)}!C{r})="","",TRIM({q(SH_DS)}!C{r}))'
        ws[f"B{r}"] = f'=IF({q(SH_DS)}!D{r}="BX","BX","KHO")'
        for d in range(7):
            base = 3 + d * 8
            dc = DAYCOLS[d]
            K = f"{q(SH_K)}!${dc}${L0}:${dc}${L1}"; KE = f"{q(SH_K)}!$E${L0}:$E${L1}"
            B = f"{q(SH_B)}!${dc}${L0}:${dc}${L1}"; BE = f"{q(SH_B)}!$E${L0}:$E${L1}"
            c = [CL(base + k) for k in range(8)]
            ws[f"{c[0]}{r}"] = f'=IF($A{r}="","",COUNTIF({K},$A{r}))'
            ws[f"{c[1]}{r}"] = f'=IF($A{r}="","",COUNTIF({B},$A{r}))'
            ws[f"{c[2]}{r}"] = f'=IF($A{r}="","",IF({c[0]}{r}>0,"KHO",IF({c[1]}{r}>0,"BX",$B{r})))'
            for k, ca in ((3, "Sáng"), (4, "Đêm"), (5, "Nghỉ")):
                ws[f"{c[k]}{r}"] = f'=IF($A{r}="","",COUNTIFS({K},$A{r},{KE},"{ca}")+COUNTIFS({B},$A{r},{BE},"{ca}"))'
            ws[f"{c[6]}{r}"] = f'=IF({c[2]}{r}="KHO",COUNTIF({c[2]}${DS0}:{c[2]}{r},"KHO"),"")'
            ws[f"{c[7]}{r}"] = f'=IF({c[2]}{r}="BX",COUNTIF({c[2]}${DS0}:{c[2]}{r},"BX"),"")'
    ws.sheet_state = "hidden"


# ---------------- sheet PHIEU ----------------
def sheet_phieu(ws, to_code, to_ten):
    widths = {"A": 7, "B": 34, "C": 13, "D": 13, "E": 13, "F": 18, "G": 4}
    for k, w in widths.items():
        ws.column_dimensions[k].width = w
    ws.column_dimensions["G"].hidden = True
    T = q(SH_T)
    for d in range(7):
        s = 1 + d * BLK
        base = 3 + d * 8
        idx = CL(base + (6 if to_code == "KHO" else 7))
        cS, cD, cN = CL(base + 3), CL(base + 4), CL(base + 5)
        dref = f"{q(SH_K)}!$F$2+{d}"
        ws.merge_cells(f"A{s}:B{s}")
        put(ws, f"A{s}", "Kho Vận", f(13, True), LEFT)
        ws.merge_cells(f"C{s}:F{s + 1}")
        put(ws, f"C{s}", "PHIẾU BÁO LAO ĐỘNG", f(20, True, "1F4E78"), CENTER)
        ws.merge_cells(f"A{s + 1}:B{s + 1}")
        put(ws, f"A{s + 1}", f"Tổ: TƯƠI SỐNG_{to_ten}", f(13, True), LEFT)
        ws.merge_cells(f"A{s + 2}:F{s + 2}")
        put(ws, f"A{s + 2}",
            f'="Ngày "&TEXT(DAY({dref}),"00")&"/"&TEXT(MONTH({dref}),"00")&"/"&YEAR({dref})&"  ("&{THU.format(d=dref)}&")"',
            f(14, True, "C00000"), CENTER)
        ws.row_dimensions[s + 2].height = 22
        h1, h2 = s + 4, s + 5
        for col, t in (("A", "STT"), ("B", "Họ và Tên"), ("C", "TÊN"), ("F", "Nghỉ phép /\nNghỉ ca")):
            ws.merge_cells(f"{col}{h1}:{col}{h2}")
            put(ws, f"{col}{h1}", t, f(12, True, "FFFFFF"), CENTER, C_HEAD, BOX)
            ws[f"{col}{h2}"].border = BOX
        ws.merge_cells(f"D{h1}:E{h1}")
        put(ws, f"D{h1}", "CA LÀM VIỆC", f(12, True, "FFFFFF"), CENTER, C_HEAD, BOX)
        ws[f"E{h1}"].border = BOX
        put(ws, f"D{h2}", "Ca Sáng", f(12, True), CENTER, C_SUB, BOX)
        put(ws, f"E{h2}", "Ca Đêm", f(12, True), CENTER, C_SUB, BOX)
        ws.row_dimensions[h1].height = 20; ws.row_dimensions[h2].height = 22
        p0, p1 = s + 6, s + 5 + NROW
        for k in range(NROW):
            r = p0 + k
            put(ws, f"G{r}", f'=IFERROR(MATCH({k + 1},{T}!${idx}${DS0}:${idx}${DS1},0),"")', f(9))
            put(ws, f"A{r}", f'=IF(G{r}="","",{k + 1})', f(12), CENTER, border=BOX)
            put(ws, f"B{r}", f'=IF(G{r}="","",INDEX({q(SH_DS)}!$B${DS0}:$B${DS1},G{r}))', f(12), LEFT, border=BOX)
            put(ws, f"C{r}", f'=IF(G{r}="","",INDEX({T}!$A${DS0}:$A${DS1},G{r}))', f(12, True), CENTER, border=BOX)
            put(ws, f"D{r}", f'=IF(G{r}="","",IF(INDEX({T}!${cS}${DS0}:${cS}${DS1},G{r})>0,"X",""))', f(12, True), CENTER, border=BOX)
            put(ws, f"E{r}", f'=IF(G{r}="","",IF(INDEX({T}!${cD}${DS0}:${cD}${DS1},G{r})>0,"X",""))', f(12, True), CENTER, border=BOX)
            put(ws, f"F{r}", f'=IF(G{r}="","",IF(INDEX({T}!${cN}${DS0}:${cN}${DS1},G{r})>0,"CA",""))', f(12, True, "C00000"), CENTER, border=BOX)
            ws.row_dimensions[r].height = 19
        # vang: khong co lich; cam: >1 cho
        rng = f"A{p0}:F{p1}"
        ws.conditional_formatting.add(rng, FormulaRule(
            formula=[f'AND($G{p0}<>"",COUNTIF($D{p0}:$F{p0},"?*")>1)'], fill=PatternFill("solid", fgColor="FFC000"), stopIfTrue=True))
        ws.conditional_formatting.add(rng, FormulaRule(
            formula=[f'AND($G{p0}<>"",COUNTIF($D{p0}:$F{p0},"?*")=0)'], fill=PatternFill("solid", fgColor="FFFF99")))
        tr = p1 + 1
        ws.merge_cells(f"A{tr}:B{tr}")
        put(ws, f"A{tr}", "Tổng cộng", f(13, True), CENTER, C_SUB, BOX)
        put(ws, f"C{tr}", f"=SUM(D{tr}:F{tr})", f(13, True), CENTER, C_SUB, BOX)
        put(ws, f"D{tr}", f'=COUNTIF(D{p0}:D{p1},"X")', f(13, True), CENTER, C_SUB, BOX)
        put(ws, f"E{tr}", f'=COUNTIF(E{p0}:E{p1},"X")', f(13, True), CENTER, C_SUB, BOX)
        put(ws, f"F{tr}", f'=COUNTIF(F{p0}:F{p1},"CA")', f(13, True, "C00000"), CENTER, C_SUB, BOX)
        put(ws, f"A{tr + 1}", f'=IF(COUNT({T}!${idx}${DS0}:${idx}${DS1})>{NROW},"⚠ QUÁ {NROW} NGƯỜI - phiếu thiếu dòng, báo Claude","")',
            f(11, True, "C00000"))
        ws.merge_cells(f"D{tr + 2}:F{tr + 2}")
        put(ws, f"D{tr + 2}", "Ban điều hành Tổ", f(13, True), CENTER)
        if d < 6:
            ws.row_breaks.append(Break(id=s + BLK - 1))
    ws.print_area = f"A1:F{7 * BLK}"
    ws.page_setup.paperSize = 9; ws.page_setup.orientation = "portrait"
    ws.page_setup.fitToWidth = 1; ws.page_setup.fitToHeight = 0
    ws.sheet_properties.pageSetUpPr.fitToPage = True
    ws.page_margins.left = ws.page_margins.right = 0.4
    ws.page_margins.top = ws.page_margins.bottom = 0.4
    ws.print_options.horizontalCentered = True
    ws.oddFooter.center.text = f"Báo cáo lao động {VERSION} - Trang &P/&N"
    ws.sheet_view.showGridLines = False


def main(kho, bx, out):
    ds, lk, lb = doc_cu(kho, bx)
    wb = openpyxl.Workbook()
    hd = wb.active; hd.title = "HUONG DAN"
    wsd = wb.create_sheet(SH_DS); wk = wb.create_sheet(SH_K); wbx = wb.create_sheet(SH_B)
    pk = wb.create_sheet(SH_PK); pb = wb.create_sheet(SH_PB); tt = wb.create_sheet(SH_T)
    sheet_hd(hd); sheet_ds(wsd, ds)
    sheet_lich(wk, "KHO", lk, True); sheet_lich(wbx, "BỐC XẾP", lb, False)
    sheet_tt(tt)
    sheet_phieu(pk, "KHO", "Kho"); sheet_phieu(pb, "BX", "Nhóm BX")
    hd.sheet_properties.tabColor = "7F7F7F"; wsd.sheet_properties.tabColor = "70AD47"
    wk.sheet_properties.tabColor = "FFC000"; wbx.sheet_properties.tabColor = "FFC000"
    pk.sheet_properties.tabColor = "1F4E78"; pb.sheet_properties.tabColor = "1F4E78"
    wb.active = 2
    for w in wb.worksheets: w.sheet_view.tabSelected = (w is wk)
    wb.calculation.fullCalcOnLoad = True
    wb.save(out)
    print("OK", out, "nguoi:", len(ds))


if __name__ == "__main__":
    main(*sys.argv[1:4])
