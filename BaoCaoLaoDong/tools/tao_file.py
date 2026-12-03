# -*- coding: utf-8 -*-
"""Tao file BAO CAO LAO DONG tong hop Kho + Boc Xep (Excel 2016) - v1.1
Chay: python3 tao_file.py <phieu_kho_cu.xlsm> <phieu_bx_cu.xlsm> <lich_kho.xlsx> <lich_bx.xlsx> <file_ra.xlsx>
- 2 sheet LICH chep y chang form lich cua Thi (sheet tuan moi nhat).
- Ho ten day du lay tu 2 phieu cu.
"""
import sys, re
from copy import copy
from collections import Counter
import openpyxl
from openpyxl.styles import Font, Alignment, PatternFill, Border, Side
from openpyxl.formatting.rule import FormulaRule
from openpyxl.worksheet.datavalidation import DataValidation
from openpyxl.worksheet.pagebreak import Break
from openpyxl.utils import get_column_letter as CL

VERSION = "v2.2"
TEMPLATE_SHEET = "30.11"
FONT = "Times New Roman"
DS0, DS1 = 5, 64                      # danh sach 60 nguoi
DAYCOLS = [CL(5 + d) for d in range(7)]   # E..K
CACOL = "L"
NROW, BLK = 30, 40
SH_DS, SH_K, SH_B = "DANH SACH", "LICH KHO", "LICH BOC XEP"
SH_PK, SH_PB, SH_T = "PHIEU KHO", "PHIEU BOC XEP", "TINH TOAN"
SH_TH = "TONG HOP TUAN"
SH_IN = "IN PHIEU"
BW = 10   # so cot moi ngay trong TINH TOAN
# vung lich: (dong dau, dong cuoi, dong bat dau NGHI)
LAYOUT = {SH_K: (5, 32, 26), SH_B: (5, 21, 17)}
THU = 'CHOOSE(WEEKDAY({d}),"Chủ nhật","Thứ Hai","Thứ Ba","Thứ Tư","Thứ Năm","Thứ Sáu","Thứ Bảy")'

thin = Side(style="thin", color="555555")
BOX = Border(left=thin, right=thin, top=thin, bottom=thin)
C_HEAD = PatternFill("solid", fgColor="1F4E78")
C_SUB = PatternFill("solid", fgColor="DDEBF7")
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


def clean_name(v):
    """Bo phan ghi chu trong ( ) va khoang trang du."""
    if not isinstance(v, str):
        return v
    v = re.sub(r"\(.*?\)", "", v)
    v = re.sub(r"\s+", " ", v).strip()
    return v or None


# ---------------- chep sheet form lich ----------------
def copy_sheet(src, dst):
    for row in src.iter_rows():
        for c in row:
            d = dst.cell(row=c.row, column=c.column)
            d.value = c.value
            if c.has_style:
                d.font = copy(c.font); d.fill = copy(c.fill); d.border = copy(c.border)
                d.alignment = copy(c.alignment); d.number_format = c.number_format
                d.protection = copy(c.protection)
    for m in src.merged_cells.ranges:
        dst.merge_cells(str(m))
    for k, cd in src.column_dimensions.items():
        lo, hi = (cd.min or 1), (cd.max or cd.min or 1)
        for ci in range(lo, min(hi, 30) + 1):
            dst.column_dimensions[CL(ci)].width = cd.width
            dst.column_dimensions[CL(ci)].hidden = cd.hidden
    for r, rd in src.row_dimensions.items():
        if rd.height is not None:
            dst.row_dimensions[r].height = rd.height
    ps, pd = src.page_setup, dst.page_setup
    pd.orientation = ps.orientation; pd.paperSize = ps.paperSize or 9
    pd.fitToWidth = ps.fitToWidth if ps.fitToWidth is not None else 1
    pd.fitToHeight = ps.fitToHeight if ps.fitToHeight is not None else 1
    pd.scale = ps.scale
    dst.sheet_properties.pageSetUpPr.fitToPage = True
    for a in ("left", "right", "top", "bottom", "header", "footer"):
        setattr(dst.page_margins, a, getattr(src.page_margins, a))
    dst.print_options.horizontalCentered = src.print_options.horizontalCentered
    dst.print_area = src.print_area[0] if isinstance(src.print_area, list) else src.print_area
    dst.freeze_panes = src.freeze_panes
    dst.sheet_view.zoomScale = src.sheet_view.zoomScale


def ca_cua_dong(ws, r, nghi0):
    if r >= nghi0:
        return "Nghỉ"
    ref = f"C{r}"
    for m in ws.merged_cells.ranges:
        if ref in m:
            ref = m.start_cell.coordinate
            break
    gv = ws[ref].value
    try:
        return "Sáng" if int(str(gv).strip()[:2]) < 12 else "Đêm"
    except (ValueError, TypeError):
        return "Đêm"


def lam_lich(src, ws, sh, ten_to):
    r0, r1, nghi0 = LAYOUT[sh]
    copy_sheet(src, ws)
    is_kho = sh == SH_K
    # ngay: chi go E4 o LICH KHO
    if not is_kho:
        ws["E4"].value = f"={q(SH_K)}!E4"
    for d in range(1, 7):
        ws[f"{DAYCOLS[d]}4"].value = f"=$E$4+{d}"
    # o ngay: moi o 1 ten -> bo gop o trong vung ngay
    for m in list(ws.merged_cells.ranges):
        if m.min_col <= 11 and m.max_col >= 5 and m.min_row <= r1 and m.max_row >= r0:
            tl = ws.cell(m.min_row, m.min_col)
            style = (copy(tl.font), copy(tl.fill), copy(tl.border), copy(tl.alignment))
            ws.unmerge_cells(str(m))
            for rr in range(m.min_row, m.max_row + 1):
                for cc in range(m.min_col, m.max_col + 1):
                    c = ws.cell(rr, cc)
                    c.font, c.fill, c.border, c.alignment = (copy(x) for x in style)
            print("  bo gop o:", m)
    # lam sach ten trong o ngay
    for r in range(r0, r1 + 1):
        for c in DAYCOLS:
            ws[f"{c}{r}"].value = clean_name(ws[f"{c}{r}"].value)
    # bo cot M, N (danh sach cu) - an
    for r in range(1, ws.max_row + 1):
        for c in ("M", "N"):
            if not isinstance(ws[f"{c}{r}"], openpyxl.cell.cell.MergedCell):
                ws[f"{c}{r}"].value = None
    # cot CA (ngoai vung in)
    sz = ws["B3"].font.sz or 12
    ws.column_dimensions[CACOL].width = 11 if not is_kho else 15
    ws.merge_cells(f"{CACOL}3:{CACOL}4")
    put(ws, f"{CACOL}3", "CA\n(không in)", f(max(10, sz - 4), True, "FFFFFF"), CENTER, C_HEAD, BOX)
    ws[f"{CACOL}4"].border = BOX
    for r in range(r0, r1 + 1):
        put(ws, f"{CACOL}{r}", ca_cua_dong(src, r, nghi0), f(max(10, sz - 4), True), CENTER, border=BOX)
    dv1 = DataValidation(type="list", formula1='"Sáng,Đêm,Nghỉ"', allow_blank=True)
    ws.add_data_validation(dv1); dv1.add(f"{CACOL}{r0}:{CACOL}{r1}")
    # chon ten tu DANH SACH (cho go tu do, sai thi to do)
    dv2 = DataValidation(type="list", formula1=f"={q(SH_DS)}!$C${DS0}:$C${DS1}", allow_blank=True,
                         showErrorMessage=False)
    ws.add_data_validation(dv2); dv2.add(f"E{r0}:K{r1}")
    # bo to mau cu, them to mau moi
    ws.conditional_formatting = type(ws.conditional_formatting)()
    rng = f"E{r0}:K{r1}"
    ws.conditional_formatting.add(rng, FormulaRule(
        formula=[f'AND(E{r0}<>"",COUNTIF({q(SH_DS)}!$C${DS0}:$C${DS1},E{r0})=0)'],
        fill=PatternFill("solid", fgColor="FF7C80", bgColor="FF7C80"), font=Font(bold=True, color="FFFFFF"), stopIfTrue=True))
    k0, k1, _ = LAYOUT[SH_K]; b0, b1, _ = LAYOUT[SH_B]
    ws.conditional_formatting.add(rng, FormulaRule(
        formula=[f'AND(E{r0}<>"",COUNTIF({q(SH_K)}!E${k0}:E${k1},E{r0})+COUNTIF({q(SH_B)}!E${b0}:E${b1},E{r0})>1)'],
        fill=PatternFill("solid", fgColor="FFC000", bgColor="FFC000"), font=Font(bold=True), stopIfTrue=True))
    ws.conditional_formatting.add(f"{CACOL}{r0}:{CACOL}{r1}", FormulaRule(
        formula=[f'AND({CACOL}{r0}="",COUNTA($E{r0}:$K{r0})>0)'],
        fill=PatternFill("solid", fgColor="FF7C80", bgColor="FF7C80")))
    ws.conditional_formatting.add(f"{CACOL}{r0}:{CACOL}{r1}", FormulaRule(
        formula=[f'{CACOL}{r0}="Nghỉ"'], fill=PatternFill("solid", fgColor="FCE4D6", bgColor="FCE4D6")))
    ws.conditional_formatting.add(f"{CACOL}{r0}:{CACOL}{r1}", FormulaRule(
        formula=[f'{CACOL}{r0}="Sáng"'], fill=PatternFill("solid", fgColor="FFF2CC", bgColor="FFF2CC")))
    if is_kho:
        ws["E4"].fill = PatternFill("solid", fgColor="FFFF00")
        ws.row_dimensions[2].height = 40   # cho nut bam (o man hinh zoom 55%)


def doc_lich(ws, sh):
    r0, r1, nghi0 = LAYOUT[sh]
    rows = []
    for r in range(r0, r1 + 1):
        rows.append((ws[f"{CACOL}{r}"].value, [ws[f"{c}{r}"].value for c in DAYCOLS]))
    return rows


# ---------------- danh sach ----------------
def lam_ds_data(old_kho, old_bx, lk_rows, lb_rows):
    full = {}
    tk = openpyxl.load_workbook(old_kho)["TS(Kho) "]
    tb = openpyxl.load_workbook(old_bx)["BX"]
    order = []
    for ws, r0, r1 in ((tk, 7, 26), (tb, 7, 18)):
        for r in range(r0, r1 + 1):
            ten = clean_name(ws[f"C{r}"].value)
            if ten and ten not in full:
                full[ten] = (ws[f"B{r}"].value or "").strip()
                order.append(ten)
    cnt = {}
    for to, rows in (("KHO", lk_rows), ("BX", lb_rows)):
        for ca, names in rows:
            for n in names:
                if n and "-" not in n:
                    cnt.setdefault(n, Counter())[to] += 1
    for n in cnt:
        if n not in full:
            full[n] = ""
            order.append(n)
    ds = []
    for n in order:
        c = cnt.get(n)
        if c:
            to = "KHO" if c["KHO"] >= c["BX"] else "BX"
        else:
            to = None
        note = ""
        ht = full[n]
        if re.search(r"cung\s*ứng", ht, re.I):
            note = "Cung ứng"
        if not ht:
            ht = f"{n} (chưa có họ tên)"; note = "Thêm họ tên đầy đủ"
        if to is None:
            continue  # khong co lich tuan nay va khong biet to -> bo
        if c and c["KHO"] and c["BX"]:
            note = (note + "; " if note else "") + f"Tuần mẫu: Kho {c['KHO']} lần, BX {c['BX']} lần"
        ds.append([ht, n, to, note])
    ds.sort(key=lambda p: 0 if p[2] == "KHO" else 1)
    return ds


# ---------------- sheet HUONG DAN ----------------
def sheet_hd(ws):
    ws.column_dimensions["A"].width = 4
    ws.column_dimensions["B"].width = 115
    put(ws, "B2", f"BÁO CÁO LAO ĐỘNG TUẦN - KHO + BỐC XẾP  ({VERSION})", f(18, True, "1F4E78"))
    lines = [
        "MỤC TIÊU: gõ lịch 1 lần → ra phiếu báo lao động 7 ngày cho cả Kho và Bốc Xếp.",
        "",
        "HÀNG TUẦN CHỈ CẦN 3 BƯỚC:",
        "   1. Bấm nút TUẦN MỚI: máy xóa hết tên tuần cũ và đổi sang tuần sau (hoặc gõ ngày THỨ HAI vào ô vàng E4 của LICH KHO).",
        "   2. Gõ / chọn tên vào LICH KHO và LICH BOC XEP như form cũ. MỖI Ô CHỈ 1 TÊN.",
        "   3. Sheet IN PHIEU: chọn chế độ (ô vàng) → bấm nút IN theo tổ và ngày.",
        "",
        "SHEET IN PHIEU (bảng điều khiển):",
        "   - Ô vàng CHẾ ĐỘ: XEM TRƯỚC = coi trên màn hình, IN NGAY = in ra giấy.",
        "   - Lưới nút: hàng KHO / BỐC XẾP / CẢ 2 TỔ  x  cột Thứ 2 ... Chủ nhật / CẢ TUẦN.",
        "   - Bảng KIỂM TRA: số người thiếu tên, ô tên sai, người bị xếp 2 chỗ, người chuyển tổ (0 = tốt).",
        "   - Trước khi in, máy TỰ BÁO nếu có người THIẾU TÊN trong lịch hoặc ô tên SAI (kèm danh sách tên).",
        "",
        "NHÂN SỰ:",
        "   - THÊM NHÂN SỰ: máy chọn sẵn dòng trống ở DANH SACH, gõ Họ tên - Tên gọi - Tổ chính.",
        "   - XÓA NHÂN SỰ: bấm vào dòng người cần xóa ở DANH SACH rồi bấm nút. Người bên dưới tự dồn lên.",
        "   - Chuyển tổ vài ngày: chỉ cần gõ tên vào lịch tổ kia → ngày đó tự lên phiếu tổ kia.",
        "   - Chuyển tổ hẳn: đổi cột TỔ CHÍNH trong DANH SACH.",
        "",
        "MÀU BÁO LỖI ở 2 sheet LICH:",
        "   - ĐỎ: tên không khớp DANH SACH (gõ sai, dư khoảng trắng, 2 tên 1 ô...). Phiếu KHÔNG tính ô này.",
        "   - CAM: 1 người bị xếp 2 chỗ trở lên trong cùng 1 ngày (tính cả 2 tổ).",
        "   - Cột L (CA, không in): Sáng / Đêm / Nghỉ cho từng dòng việc.",
        "",
        "Mở file phải bấm 'Enable Content' (Bật nội dung) thì nút mới chạy. Nút không hiện khi in.",
        "TOÀN BỘ FILE ĐƯỢC KHÓA (không mật khẩu): chỉ gõ được vào ô tên trong 2 sheet LICH, ô ngày E4,",
        "ô chế độ in, và bảng DANH SACH. Các nút bấm vẫn chạy đầy đủ.",
        "Muốn sửa chỗ khác (công việc, giờ ca, cột CA): Review > Unprotect Sheet, sửa xong Protect Sheet lại.",
        "Gõ lịch xong nhớ bấm Ctrl + S để lưu.",
    ]
    for i, t in enumerate(lines):
        put(ws, f"B{4 + i}", t, f(13, t.isupper() or t.split(":")[0].isupper()), LEFT)


# ---------------- sheet DANH SACH ----------------
def sheet_ds(ws, ds):
    for k, w in {"A": 7, "B": 34, "C": 14, "D": 12, "E": 44}.items():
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
    red = PatternFill("solid", fgColor="FF9999", bgColor="FF9999")
    ws.conditional_formatting.add(f"C{DS0}:C{DS1}", FormulaRule(
        formula=[f'AND(C{DS0}<>"",COUNTIF($C${DS0}:$C${DS1},C{DS0})>1)'], fill=red))
    ws.conditional_formatting.add(f"D{DS0}:D{DS1}", FormulaRule(
        formula=[f'AND(C{DS0}<>"",D{DS0}="")'], fill=red))
    ws.freeze_panes = "A5"
    ws.page_setup.paperSize = 9
    ws.page_setup.fitToWidth = 1; ws.page_setup.fitToHeight = 1
    ws.sheet_properties.pageSetUpPr.fitToPage = True


# ---------------- sheet TINH TOAN ----------------
def sheet_tt(ws):
    put(ws, "A1", "SHEET TÍNH TOÁN - KHÔNG SỬA", f(12, True, "C00000"))
    put(ws, "A4", "Tên gọi", f(10, True)); put(ws, "B4", "Tổ chính", f(10, True))
    heads = ["nKho", "nBX", "Tổ", "Sáng", "Đêm", "Nghỉ", "idxKHO", "idxBX", "Tổng", "Chuyển"]
    k0, k1, _ = LAYOUT[SH_K]; b0, b1, _ = LAYOUT[SH_B]
    for d in range(7):
        base = 3 + d * BW
        put(ws, f"{CL(base)}3", f"Ngày {d + 1}", f(10, True))
        for k, h in enumerate(heads):
            put(ws, f"{CL(base + k)}4", h, f(10, True))
    for r in range(DS0, DS1 + 1):
        ws[f"A{r}"] = f'=IF(TRIM({q(SH_DS)}!C{r})="","",TRIM({q(SH_DS)}!C{r}))'
        ws[f"B{r}"] = f'=IF({q(SH_DS)}!D{r}="BX","BX","KHO")'
        for d in range(7):
            base = 3 + d * BW
            dc = DAYCOLS[d]
            K = f"{q(SH_K)}!${dc}${k0}:${dc}${k1}"; KE = f"{q(SH_K)}!${CACOL}${k0}:${CACOL}${k1}"
            B = f"{q(SH_B)}!${dc}${b0}:${dc}${b1}"; BE = f"{q(SH_B)}!${CACOL}${b0}:${CACOL}${b1}"
            c = [CL(base + k) for k in range(BW)]
            ws[f"{c[0]}{r}"] = f'=IF($A{r}="","",COUNTIF({K},$A{r}))'
            ws[f"{c[1]}{r}"] = f'=IF($A{r}="","",COUNTIF({B},$A{r}))'
            ws[f"{c[2]}{r}"] = f'=IF($A{r}="","",IF({c[0]}{r}>0,"KHO",IF({c[1]}{r}>0,"BX",$B{r})))'
            for k, ca in ((3, "Sáng"), (4, "Đêm"), (5, "Nghỉ")):
                ws[f"{c[k]}{r}"] = f'=IF($A{r}="","",COUNTIFS({K},$A{r},{KE},"{ca}")+COUNTIFS({B},$A{r},{BE},"{ca}"))'
            ws[f"{c[6]}{r}"] = f'=IF({c[2]}{r}="KHO",COUNTIF({c[2]}${DS0}:{c[2]}{r},"KHO"),"")'
            ws[f"{c[7]}{r}"] = f'=IF({c[2]}{r}="BX",COUNTIF({c[2]}${DS0}:{c[2]}{r},"BX"),"")'
            ws[f"{c[8]}{r}"] = f'=IF($A{r}="","",{c[3]}{r}+{c[4]}{r}+{c[5]}{r})'
            ws[f"{c[9]}{r}"] = f'=IF($A{r}="",0,IF(AND({c[8]}{r}>0,{c[2]}{r}<>$B{r}),1,0))'
    ws.sheet_state = "hidden"


# ---------------- sheet PHIEU ----------------
def sheet_phieu(ws, to_code, to_ten):
    for k, w in {"A": 7, "B": 34, "C": 13, "D": 13, "E": 13, "F": 18, "G": 4}.items():
        ws.column_dimensions[k].width = w
    ws.column_dimensions["G"].hidden = True
    T = q(SH_T)
    for d in range(7):
        s = 1 + d * BLK
        base = 3 + d * BW
        idx = CL(base + (6 if to_code == "KHO" else 7))
        cS, cD, cN = CL(base + 3), CL(base + 4), CL(base + 5)
        dref = f"{q(SH_K)}!$E$4+{d}"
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
        rng = f"A{p0}:F{p1}"
        ws.conditional_formatting.add(rng, FormulaRule(
            formula=[f'AND($G{p0}<>"",COUNTIF($D{p0}:$F{p0},"?*")>1)'],
            fill=PatternFill("solid", fgColor="FFC000", bgColor="FFC000"), stopIfTrue=True))
        ws.conditional_formatting.add(rng, FormulaRule(
            formula=[f'AND($G{p0}<>"",COUNTIF($D{p0}:$F{p0},"?*")=0)'],
            fill=PatternFill("solid", fgColor="FFFF99", bgColor="FFFF99")))
        tr = p1 + 1
        ws.merge_cells(f"A{tr}:B{tr}")
        put(ws, f"A{tr}", "Tổng cộng", f(13, True), CENTER, C_SUB, BOX)
        ws[f"B{tr}"].border = BOX; ws[f"B{tr}"].fill = C_SUB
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


# ---------------- sheet TONG HOP TUAN ----------------
def sheet_th(ws):
    T = q(SH_T)
    for k, w in {"A": 6, "B": 30, "C": 10, "D": 8}.items():
        ws.column_dimensions[k].width = w
    for c in DAYCOLS:
        ws.column_dimensions[c].width = 10
    for c in "LMNOPQ":
        ws.column_dimensions[c].width = 8.5
    ws.column_dimensions["R"].width = 3
    ws.merge_cells("A1:Q1")
    put(ws, "A1", "TỔNG HỢP LAO ĐỘNG TUẦN - TỔ TƯƠI SỐNG (KHO + BỐC XẾP)", f(16, True, "1F4E78"), CENTER)
    ws.row_dimensions[1].height = 24
    ws.merge_cells("A2:Q2")
    put(ws, "A2", f'="Từ "&TEXT(DAY({q(SH_K)}!$E$4),"00")&"/"&TEXT(MONTH({q(SH_K)}!$E$4),"00")&" đến "&TEXT(DAY({q(SH_K)}!$E$4+6),"00")&"/"&TEXT(MONTH({q(SH_K)}!$E$4+6),"00")&"/"&YEAR({q(SH_K)}!$E$4+6)',
        f(13, True, "C00000"), CENTER)
    heads = [("A", "STT"), ("B", "Họ và Tên"), ("C", "TÊN"), ("D", "Tổ\nchính")]
    for col, t in heads:
        ws.merge_cells(f"{col}3:{col}4")
        put(ws, f"{col}3", t, f(11, True, "FFFFFF"), CENTER, C_HEAD, BOX); ws[f"{col}4"].border = BOX
    for d, c in enumerate(DAYCOLS):
        put(ws, f"{c}3", "=" + THU.format(d=f"{q(SH_K)}!$E$4+{d}"), f(11, True, "FFFFFF"), CENTER, C_HEAD, BOX)
        put(ws, f"{c}4", f"={q(SH_K)}!$E$4+{d}", f(11, True), CENTER, C_SUB, BOX, "dd/mm")
    for col, t in zip("LMNOPQ", ["Ca\nSáng", "Ca\nĐêm", "Nghỉ\nCA", "Ngày\nở Kho", "Ngày\nở BX", "Không\nlịch"]):
        ws.merge_cells(f"{col}3:{col}4")
        put(ws, f"{col}3", t, f(10, True, "FFFFFF"), CENTER, PatternFill("solid", fgColor="375623"), BOX); ws[f"{col}4"].border = BOX
    ws.row_dimensions[3].height = 20; ws.row_dimensions[4].height = 20
    for r in range(DS0, DS1 + 1):
        nm = f"{T}!$A{r}"
        put(ws, f"A{r}", f'=IF({nm}="","",COUNTA({q(SH_DS)}!$C${DS0}:$C{r}))', f(11), CENTER, border=BOX)
        put(ws, f"B{r}", f'=IF({nm}="","",{q(SH_DS)}!$B{r})', f(11), LEFT, border=BOX)
        put(ws, f"C{r}", f'=IF({nm}="","",{nm})', f(11, True), CENTER, border=BOX)
        put(ws, f"D{r}", f'=IF({nm}="","",{T}!$B{r})', f(10), CENTER, border=BOX)
        sS, sD, sN, sK, sB, sX = [], [], [], [], [], []
        for d, c in enumerate(DAYCOLS):
            base = 3 + d * BW
            to, S, D, N = (f"{T}!${CL(base + k)}{r}" for k in (2, 3, 4, 5))
            tot = f"({S}+{D}+{N})"
            put(ws, f"{c}{r}",
                f'=IF({nm}="","",IF({tot}=0,"–",TRIM(IF({S}>0,"S ","")&IF({D}>0,"Đ ","")&IF({N}>0,"CA",""))&IF({to}<>{T}!$B{r}," ("&{to}&")","")))',
                f(11, True), CENTER, border=BOX)
            sS.append(f"({S}>0)"); sD.append(f"({D}>0)"); sN.append(f"({N}>0)")
            sK.append(f'(({to}="KHO")*({tot}>0))'); sB.append(f'(({to}="BX")*({tot}>0))'); sX.append(f"({tot}=0)")
        for col, terms in zip("LMNOPQ", (sS, sD, sN, sK, sB, sX)):
            put(ws, f"{col}{r}", f'=IF({nm}="","",' + "+".join(terms) + ")", f(11, True), CENTER, border=BOX)
        ws.row_dimensions[r].height = 17
    tr = DS1 + 1
    labels = [("Số người Ca Sáng", "*S*"), ("Số người Ca Đêm", "*Đ*"), ("Số người Nghỉ CA", "*CA*"), ("Không có lịch", "–")]
    for k, (lab, crit) in enumerate(labels):
        r = tr + k
        ws.merge_cells(f"A{r}:D{r}")
        put(ws, f"A{r}", lab, f(11, True), Alignment(horizontal="right", vertical="center"), C_SUB, BOX)
        for c in DAYCOLS:
            put(ws, f"{c}{r}", f'=COUNTIF({c}${DS0}:{c}${DS1},"{crit}")', f(11, True), CENTER, C_SUB, BOX)
    for col in "LMNOPQ":
        put(ws, f"{col}{tr}", f"=SUM({col}{DS0}:{col}{DS1})", f(11, True), CENTER, C_SUB, BOX)
    ws.merge_cells(f"A{tr + 5}:Q{tr + 5}")
    put(ws, f"A{tr + 5}", "Ký hiệu:  S = Ca sáng   |   Đ = Ca đêm   |   CA = Nghỉ ca / nghỉ phép   |   – = không có trong lịch   |   (BX) / (KHO) = ngày đó làm ở tổ khác",
        f(10, i=True), LEFT)
    rng = f"E{DS0}:K{DS1}"
    cf = [
        (f'(ISNUMBER(FIND("S",E{DS0}))+ISNUMBER(FIND("Đ",E{DS0}))+ISNUMBER(FIND("CA",E{DS0})))>1', "FFC000"),
        (f'E{DS0}="–"', "FFFF99"),
        (f'ISNUMBER(FIND("CA",E{DS0}))', "FCE4D6"),
        (f'ISNUMBER(FIND("(",E{DS0}))', "DDEBF7"),
    ]
    for formula, col in cf:
        ws.conditional_formatting.add(rng, FormulaRule(formula=[formula],
            fill=PatternFill("solid", fgColor=col, bgColor=col), stopIfTrue=True))
    ws.freeze_panes = "E5"
    ws.print_area = f"A1:Q{tr + 5}"
    ws.print_title_rows = "3:4"
    ws.page_setup.paperSize = 9; ws.page_setup.orientation = "landscape"
    ws.page_setup.fitToWidth = 1; ws.page_setup.fitToHeight = 0
    ws.sheet_properties.pageSetUpPr.fitToPage = True
    ws.page_margins.left = ws.page_margins.right = 0.3
    ws.page_margins.top = ws.page_margins.bottom = 0.4
    ws.print_options.horizontalCentered = True
    ws.oddFooter.center.text = f"Tổng hợp tuần {VERSION} - Trang &P/&N"
    ws.sheet_view.showGridLines = False


def khoa(ws):
    ws.protection.sheet = True
    ws.protection.objects = True
    ws.protection.scenarios = True
    ws.protection.formatColumns = False


def fix_merged_borders(ws):
    """O gop: ke vien cho moi o con (Excel ve vien theo tung o)."""
    for m in ws.merged_cells.ranges:
        tl = ws.cell(m.min_row, m.min_col)
        b = tl.border
        if not (b.left.style or b.right.style or b.top.style or b.bottom.style):
            continue
        for r in range(m.min_row, m.max_row + 1):
            for c in range(m.min_col, m.max_col + 1):
                cell = ws.cell(r, c)
                try:
                    cell.border = Border(left=b.left if c == m.min_col else Side(), right=b.right if c == m.max_col else Side(),
                                         top=b.top if r == m.min_row else Side(), bottom=b.bottom if r == m.max_row else Side())
                except AttributeError:
                    pass


def sheet_in(ws):
    """BANG IN PHIEU: chon to x ngay bang nut, kiem tra truoc khi in."""
    T = q(SH_T); K = q(SH_K)
    DARK = PatternFill("solid", fgColor="0F2A44")
    ws.sheet_view.showGridLines = False
    ws.sheet_view.zoomScale = 100
    for k, w in {"A": 2, "B": 31, "J": 19, "K": 2}.items():
        ws.column_dimensions[k].width = w
    for c in DAYCOLS[:0] or "CDEFGHI":
        ws.column_dimensions[c].width = 13.5
    ws.merge_cells("B1:J1")
    put(ws, "B1", "IN PHIẾU BÁO LAO ĐỘNG", f(24, True, "FFFFFF"), CENTER, DARK)
    ws.row_dimensions[1].height = 42
    for c in "BCDEFGHIJ":
        ws[f"{c}1"].fill = DARK
    ws.merge_cells("B2:J2")
    put(ws, "B2", f'="TỔ TƯƠI SỐNG  •  TUẦN "&TEXT(DAY({K}!$E$4),"00")&"/"&TEXT(MONTH({K}!$E$4),"00")&"  →  "&TEXT(DAY({K}!$E$4+6),"00")&"/"&TEXT(MONTH({K}!$E$4+6),"00")&"/"&YEAR({K}!$E$4+6)',
        f(15, True, "FFFFFF"), CENTER, PatternFill("solid", fgColor="1F4E78"))
    for c in "BCDEFGHIJ":
        ws[f"{c}2"].fill = PatternFill("solid", fgColor="1F4E78")
    ws.row_dimensions[2].height = 26
    ws.row_dimensions[3].height = 10
    # che do in
    put(ws, "B4", "CHẾ ĐỘ IN  »", f(14, True, "1F4E78"), Alignment(horizontal="right", vertical="center"))
    ws.merge_cells("C4:D4")
    yel = PatternFill("solid", fgColor="FFE699")
    put(ws, "C4", "XEM TRƯỚC", f(15, True, "C00000"), CENTER, yel, BOX)
    ws["D4"].fill = yel; ws["D4"].border = BOX
    ws["C4"].protection = openpyxl.styles.Protection(locked=False)
    dv = DataValidation(type="list", formula1='"XEM TRƯỚC,IN NGAY"', allow_blank=False)
    ws.add_data_validation(dv); dv.add("C4:D4")
    ws.merge_cells("E4:J4")
    put(ws, "E4", "« bấm ô vàng để chọn:  XEM TRƯỚC = coi trên màn hình (không tốn giấy)   |   IN NGAY = in ra máy in",
        f(11, i=True, color="595959"), LEFT)
    ws.row_dimensions[4].height = 30
    ws.row_dimensions[5].height = 10
    # luoi nut
    put(ws, "B6", "TỔ  \\  NGÀY", f(12, True, "FFFFFF"), CENTER, C_HEAD, BOX)
    for d, c in enumerate("CDEFGHI"):
        put(ws, f"{c}6", f'={THU.format(d=f"{K}!$E$4+{d}")}&CHAR(10)&TEXT(DAY({K}!$E$4+{d}),"00")&"/"&TEXT(MONTH({K}!$E$4+{d}),"00")',
            f(12, True, "FFFFFF"), CENTER, C_HEAD, BOX)
    put(ws, "J6", "CẢ TUẦN\n(7 trang / tổ)", f(12, True, "FFFFFF"), CENTER, PatternFill("solid", fgColor="7F6000"), BOX)
    ws.row_dimensions[6].height = 36
    rows = [("KHO", "DDEBF7"), ("BỐC XẾP", "FCE4D6"), ("CẢ 2 TỔ", "E2EFDA")]
    for i, (lab, col) in enumerate(rows):
        r = 7 + i
        put(ws, f"B{r}", lab, f(16, True, "1F4E78"), CENTER, PatternFill("solid", fgColor=col), BOX)
        for c in "CDEFGHIJ":
            ws[f"{c}{r}"].border = BOX
            ws[f"{c}{r}"].fill = PatternFill("solid", fgColor="F2F2F2")
        ws.row_dimensions[r].height = 46
    ws.conditional_formatting.add("C6:I6", FormulaRule(formula=[f'{K}!$E$4+COLUMN(C6)-3=TODAY()'],
        fill=PatternFill("solid", fgColor="C00000", bgColor="C00000"), font=Font(bold=True, color="FFFFFF")))
    ws.row_dimensions[10].height = 14
    # kiem tra truoc khi in
    ws.merge_cells("B11:J11")
    put(ws, "B11", "KIỂM TRA TRƯỚC KHI IN  (số 0 = tốt, khác 0 = cần xem lại)", f(13, True, "FFFFFF"), LEFT, PatternFill("solid", fgColor="375623"))
    for c in "CDEFGHIJ":
        ws[f"{c}11"].fill = PatternFill("solid", fgColor="375623")
    ws.row_dimensions[11].height = 24
    put(ws, "B12", "Nội dung", f(11, True), CENTER, C_SUB, BOX)
    for d, c in enumerate("CDEFGHI"):
        put(ws, f"{c}12", f"=C6" if False else f'=TEXT(DAY({K}!$E$4+{d}),"00")&"/"&TEXT(MONTH({K}!$E$4+{d}),"00")', f(11, True), CENTER, C_SUB, BOX)
    put(ws, "J12", "CẢ TUẦN", f(11, True), CENTER, C_SUB, BOX)
    k0, k1, _ = LAYOUT[SH_K]; b0, b1, _ = LAYOUT[SH_B]
    DSR = f"{q(SH_DS)}!$C${DS0}:$C${DS1}"
    checks = [
        ("Người THIẾU TÊN trong lịch", lambda base, dc: f'COUNTIFS({T}!$A${DS0}:$A${DS1},"?*",{T}!${CL(base + 8)}${DS0}:${CL(base + 8)}${DS1},0)', True),
        ("Ô tên gõ SAI (tô đỏ)", lambda base, dc: f'SUMPRODUCT(({K}!{dc}{k0}:{dc}{k1}<>"")*(COUNTIF({DSR},{K}!{dc}{k0}:{dc}{k1})=0))+SUMPRODUCT(({q(SH_B)}!{dc}{b0}:{dc}{b1}<>"")*(COUNTIF({DSR},{q(SH_B)}!{dc}{b0}:{dc}{b1})=0))', True),
        ("Người bị xếp 2 chỗ", lambda base, dc: f'COUNTIF({T}!${CL(base + 8)}${DS0}:${CL(base + 8)}${DS1},">1")', True),
        ("Người làm tổ khác (chuyển tổ)", lambda base, dc: f'SUM({T}!${CL(base + 9)}${DS0}:${CL(base + 9)}${DS1})', False),
        ("Số người trên phiếu KHO", lambda base, dc: f'COUNTIF({T}!${CL(base + 2)}${DS0}:${CL(base + 2)}${DS1},"KHO")', False),
        ("Số người trên phiếu BỐC XẾP", lambda base, dc: f'COUNTIF({T}!${CL(base + 2)}${DS0}:${CL(base + 2)}${DS1},"BX")', False),
    ]
    for i, (lab, fn, warn) in enumerate(checks):
        r = 13 + i
        put(ws, f"B{r}", lab, f(11, True), LEFT, border=BOX)
        for d, c in enumerate("CDEFGHI"):
            put(ws, f"{c}{r}", "=" + fn(3 + d * BW, DAYCOLS[d]), f(12, True), CENTER, border=BOX)
        put(ws, f"J{r}", f"=SUM(C{r}:I{r})" if warn or i == 3 else "", f(12, True), CENTER, C_SUB, BOX)
        ws.row_dimensions[r].height = 22
        if warn:
            ws.conditional_formatting.add(f"C{r}:J{r}", FormulaRule(formula=[f"C{r}>0"],
                fill=PatternFill("solid", fgColor="FF7C80", bgColor="FF7C80"), font=Font(bold=True, color="FFFFFF")))
            ws.conditional_formatting.add(f"C{r}:J{r}", FormulaRule(formula=[f'C{r}=0'],
                fill=PatternFill("solid", fgColor="C6EFCE", bgColor="C6EFCE"), font=Font(color="006100")))
        elif i == 3:
            ws.conditional_formatting.add(f"C{r}:J{r}", FormulaRule(formula=[f"C{r}>0"],
                fill=PatternFill("solid", fgColor="DDEBF7", bgColor="DDEBF7"), font=Font(bold=True, color="1F4E78")))
    ws.merge_cells("B19:J19")
    put(ws, "B19", "Xem chi tiết từng người ở sheet TONG HOP TUAN (dòng vàng = thiếu tên, (BX)/(KHO) = chuyển tổ). Trước khi in, máy sẽ báo nếu có người thiếu tên.",
        f(10, i=True, color="595959"), LEFT)
    ws.row_dimensions[20].height = 12
    ws.merge_cells("B21:J21")
    put(ws, "B21", "QUẢN LÝ", f(13, True, "FFFFFF"), LEFT, PatternFill("solid", fgColor="7F7F7F"))
    for c in "CDEFGHIJ":
        ws[f"{c}21"].fill = PatternFill("solid", fgColor="7F7F7F")
    ws.row_dimensions[21].height = 24
    ws.row_dimensions[22].height = 50
    ws.print_area = "B1:J19"
    ws.page_setup.orientation = "landscape"; ws.page_setup.paperSize = 9
    ws.page_setup.fitToWidth = 1; ws.page_setup.fitToHeight = 1
    ws.sheet_properties.pageSetUpPr.fitToPage = True


def nut_bam(wb):
    """Vi tri cac nut (px). Nut khong in."""
    from xlsm_tool import cell_xy, col_px
    BL, RD, GR, OR, GY, DK = "1F4E78", "C00000", "375623", "C55A11", "595959", "7F6000"
    btn = {}
    # BANG IN: luoi 3 to x 8
    ws = wb[SH_IN]; lst = []
    row_col = {7: BL, 8: OR, 9: GR}
    code = {7: "K", 8: "B", 9: "C"}
    for r in (7, 8, 9):
        for j, c in enumerate("CDEFGHIJ"):
            x, y = cell_xy(ws, c, r)
            w = col_px(ws.column_dimensions[c].width)
            h = int(round(ws.row_dimensions[r].height * 96 / 72))
            last = (c == "J")
            lst.append(dict(x=x + 5, y=y + 5, w=w - 10, h=h - 10, text="IN CẢ TUẦN" if last else "IN",
                            macro=f"In_{code[r]}{'T' if last else j + 1}", color=DK if last else row_col[r], size=14 if last else 16))
    x, y = cell_xy(ws, "B", 22)
    for t, m, c, w in [("+  THÊM NHÂN SỰ", "ThemNhanSu", GR, 190), ("–  XÓA NHÂN SỰ", "XoaNhanSu", OR, 190),
                       ("IN TỔNG HỢP TUẦN", "InTongHop", BL, 190), ("TUẦN MỚI  »", "TuanMoi", RD, 190)]:
        lst.append(dict(x=x + 4, y=y + 8, w=w, h=50, text=t, macro=m, color=c, size=13)); x += w + 14
    btn[SH_IN] = lst
    # LICH KHO / LICH BOC XEP: hang 2
    for sh, specs, size, wscale in ((SH_K, [("IN PHIẾU  »", "VeBangIn", BL, 260), ("TUẦN MỚI", "TuanMoi", RD, 200)], 20, 1),
                                     (SH_B, [("IN PHIẾU  »", "VeBangIn", BL, 150)], 11, 1)):
        ws = wb[sh]; x, y = cell_xy(ws, "B" if sh == SH_K else "A", 2)
        h = int(round((ws.row_dimensions[2].height or 15) * 96 / 72)) - 6
        lst = []; xx = x + 4
        for t, m, c, w in specs:
            lst.append(dict(x=xx, y=y + 3, w=w, h=h, text=t, macro=m, color=c, size=size)); xx += w + 10
        btn[sh] = lst
    # PHIEU + TONG HOP
    for sh, col in ((SH_PK, "H"), (SH_PB, "H"), (SH_TH, "S")):
        ws = wb[sh]; x, y = cell_xy(ws, col, 1)
        specs = [("«  VỀ BẢNG IN PHIẾU", "VeBangIn", BL)]
        if sh == SH_TH:
            specs.append(("IN TỔNG HỢP TUẦN", "InTongHop", GR))
        lst = []; yy = y + 6
        for t, m, c in specs:
            lst.append(dict(x=x + 6, y=yy, w=170, h=40, text=t, macro=m, color=c, size=12)); yy += 50
        btn[sh] = lst
    # DANH SACH
    ws = wb[SH_DS]; x, y = cell_xy(ws, "G", 4)
    btn[SH_DS] = [dict(x=x + 6, y=y, w=190, h=42, text="+  THÊM NHÂN SỰ", macro="ThemNhanSu", color=GR, size=13),
                  dict(x=x + 6, y=y + 52, w=190, h=42, text="–  XÓA NHÂN SỰ", macro="XoaNhanSu", color=OR, size=13),
                  dict(x=x + 6, y=y + 104, w=190, h=42, text="«  VỀ BẢNG IN PHIẾU", macro="VeBangIn", color=BL, size=12)]
    return btn


def build_bas(src_path, dst_path):
    """Doi chu co dau trong chuoi "..." sang \\uXXXX (VBA chi nhan ASCII) + sinh 24 macro nut in."""
    import re as _re
    src = open(src_path, encoding="utf-8").read()
    wr = []
    for code, ti in (("K", 1), ("B", 2), ("C", 3)):
        for n in range(1, 8):
            wr.append(f"Public Sub In_{code}{n}()\n    InPhieu {ti}, {n}\nEnd Sub")
        wr.append(f"Public Sub In_{code}T()\n    InPhieu {ti}, 0\nEnd Sub")
    src = src.replace("'@@WRAPPERS", "\n".join(wr))

    def esc(m):
        t = m.group(0)
        out = []
        for ch in t:
            if ord(ch) < 128:
                out.append(ch)
            else:
                for u in _re.findall("....", ch.encode("utf-16-be").hex().upper()):
                    out.append("\\u" + u)
        return "".join(out)
    src = _re.sub(r'"[^"\n]*"', esc, src)
    src.encode("ascii")
    open(dst_path, "w", encoding="ascii", newline="\n").write(src)
    return dst_path


def main(old_kho, old_bx, lich_kho, lich_bx, out):
    import os, tempfile
    from xlsm_tool import make_xlsm
    here = os.path.dirname(os.path.abspath(__file__))
    wbk = openpyxl.load_workbook(lich_kho)
    src_k = wbk[TEMPLATE_SHEET]
    src_b = openpyxl.load_workbook(lich_bx)[TEMPLATE_SHEET]
    wb = openpyxl.Workbook()
    wb.loaded_theme = wbk.loaded_theme   # giu mau theo file goc
    wi = wb.active; wi.title = SH_IN
    wk = wb.create_sheet(SH_K); wbx = wb.create_sheet(SH_B); wsd = wb.create_sheet(SH_DS)
    pk = wb.create_sheet(SH_PK); pb = wb.create_sheet(SH_PB); th = wb.create_sheet(SH_TH)
    hd = wb.create_sheet("HUONG DAN"); tt = wb.create_sheet(SH_T)
    lam_lich(src_k, wk, SH_K, "KHO"); lam_lich(src_b, wbx, SH_B, "BỐC XẾP")
    ds = lam_ds_data(old_kho, old_bx, doc_lich(wk, SH_K), doc_lich(wbx, SH_B))
    sheet_hd(hd); sheet_ds(wsd, ds); sheet_tt(tt); sheet_in(wi)
    sheet_phieu(pk, "KHO", "Kho"); sheet_phieu(pb, "BX", "Nhóm BX"); sheet_th(th)
    for w in (pk, pb):
        w.column_dimensions["H"].width = 26
    th.column_dimensions["S"].width = 26
    wsd.column_dimensions["F"].width = 3; wsd.column_dimensions["G"].width = 30
    for w in (wi, wsd, pk, pb, th, hd):
        fix_merged_borders(w)
    # khoa toan bo (khong mat khau), chi mo o nhap lieu
    from openpyxl.styles import Protection
    MO = Protection(locked=False)
    wi["C4"].protection = MO
    wk["E4"].protection = MO
    for ws_, (r0, r1, _) in ((wk, LAYOUT[SH_K]), (wbx, LAYOUT[SH_B])):
        for r in range(r0, r1 + 1):
            for c in DAYCOLS:
                ws_[f"{c}{r}"].protection = MO
    for r in range(DS0, DS1 + 1):
        for c in "BCDE":
            wsd[f"{c}{r}"].protection = MO
    for w in (wi, wk, wbx, wsd, pk, pb, th, hd, tt):
        khoa(w)
    for w, col in ((wi, "C00000"), (hd, "7F7F7F"), (wsd, "70AD47"), (wk, "FFC000"), (wbx, "FFC000"),
                   (pk, "1F4E78"), (pb, "1F4E78"), (th, "375623")):
        w.sheet_properties.tabColor = col
    wb.active = 0
    for w in wb.worksheets:
        w.sheet_view.tabSelected = (w is wi)
    wb.calculation.fullCalcOnLoad = True
    tmpd = tempfile.mkdtemp()
    tmpx = os.path.join(tmpd, "tam.xlsx")
    wb.save(tmpx)
    bas = build_bas(os.path.join(here, "BaoCao_src.bas"), os.path.join(here, "BaoCao.bas"))
    vba = os.path.join(tmpd, "vbaProject.bin")
    import subprocess
    subprocess.run([sys.executable, os.path.join(here, "lo_vba.py"), bas, vba], check=True)
    make_xlsm(tmpx, vba, nut_bam(wb), wb, out)
    print("OK", out, "nguoi:", len(ds))
    for p in ds:
        print("  ", p)


if __name__ == "__main__":
    main(*sys.argv[1:6])
