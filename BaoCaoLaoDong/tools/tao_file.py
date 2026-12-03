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

VERSION = "v1.2"
TEMPLATE_SHEET = "30.11"
FONT = "Times New Roman"
DS0, DS1 = 5, 64                      # danh sach 60 nguoi
DAYCOLS = [CL(5 + d) for d in range(7)]   # E..K
CACOL = "L"
NROW, BLK = 30, 40
SH_DS, SH_K, SH_B = "DANH SACH", "LICH KHO", "LICH BOC XEP"
SH_PK, SH_PB, SH_T = "PHIEU KHO", "PHIEU BOC XEP", "TINH TOAN"
SH_TH = "TONG HOP TUAN"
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
        "1. DANH SACH: nhập 1 lần. Cột TÊN GỌI không được trùng (tô đỏ nếu trùng). Tổ chính: KHO hoặc BX.",
        "2. LICH KHO: gõ ngày THỨ HAI vào ô vàng E4. Các ngày sau tự nhảy. LICH BOC XEP tự lấy cùng ngày.",
        "3. Gõ / chọn tên vào lịch như form cũ. MỖI Ô CHỈ 1 TÊN, không ghi chú trong ô.",
        "4. Cột L (CA, không in): Sáng / Đêm / Nghỉ cho từng dòng. Thêm dòng việc mới thì chọn CA cho dòng đó.",
        "5. PHIEU KHO và PHIEU BOC XEP tự ra 7 phiếu cho 7 ngày. TONG HOP TUAN: mỗi người x 7 ngày.",
        "6. Người chuyển tổ: ngày nào tên nằm trong lịch tổ nào thì tự lên phiếu tổ đó.",
        "7. Người không có trong lịch ngày đó: vẫn hiện ở phiếu tổ chính, dòng tô VÀNG để kiểm.",
        "",
        "CÁC NÚT BẤM (mở file phải bấm 'Enable Content' / 'Bật nội dung' thì nút mới chạy):",
        "   - IN CẢ TUẦN: in 14 phiếu (7 Kho + 7 Bốc Xếp). Có chọn XEM TRƯỚC.",
        "   - IN 1 NGÀY: gõ số ngày (2 = Thứ 2 ... 8 = Chủ nhật), chọn tổ 1 / 2 / 3.",
        "   - IN LỊCH: in 2 tờ lịch. IN TỔNG HỢP: in bảng tổng hợp tuần.",
        "   - TUẦN MỚI: tự lưu bản sao tuần cũ vào thư mục SaoLuu (cạnh file), rồi đổi sang tuần sau.",
        "     YES = xóa hết tên tuần cũ, NO = giữ tên tuần cũ để sửa.",
        "   - Nút không hiện khi in.",
        "",
        "MÀU BÁO LỖI ở 2 sheet LICH:",
        "   - ĐỎ: tên không khớp DANH SACH (gõ sai, dư khoảng trắng, 2 tên 1 ô...). Phiếu KHÔNG tính ô này.",
        "   - CAM: 1 người bị xếp 2 chỗ trở lên trong cùng 1 ngày (tính cả 2 tổ).",
        "   - Cột CA đỏ: dòng có tên nhưng chưa chọn Sáng / Đêm / Nghỉ.",
        "",
        "Sheet PHIEU và TONG HOP TUAN được KHÓA (không mật khẩu) để tránh bấm nhầm.",
        "Muốn mở khóa: Review (Xem lại) > Unprotect Sheet (Bỏ bảo vệ trang tính).",
    ]
    for i, t in enumerate(lines):
        put(ws, f"B{4 + i}", t, f(13, t.startswith("MÀU") or t.startswith("CÁC NÚT")), LEFT)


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
    heads = ["nKho", "nBX", "Tổ", "Sáng", "Đêm", "Nghỉ", "idxKHO", "idxBX"]
    k0, k1, _ = LAYOUT[SH_K]; b0, b1, _ = LAYOUT[SH_B]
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
            K = f"{q(SH_K)}!${dc}${k0}:${dc}${k1}"; KE = f"{q(SH_K)}!${CACOL}${k0}:${CACOL}${k1}"
            B = f"{q(SH_B)}!${dc}${b0}:${dc}${b1}"; BE = f"{q(SH_B)}!${CACOL}${b0}:${CACOL}${b1}"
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
    for k, w in {"A": 7, "B": 34, "C": 13, "D": 13, "E": 13, "F": 18, "G": 4}.items():
        ws.column_dimensions[k].width = w
    ws.column_dimensions["G"].hidden = True
    T = q(SH_T)
    for d in range(7):
        s = 1 + d * BLK
        base = 3 + d * 8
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
            base = 3 + d * 8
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


def nut_bam(wb):
    """Vi tri cac nut (px). Nut khong in."""
    from xlsm_tool import cell_xy
    BL, RD, GR, OR = "1F4E78", "C00000", "375623", "BF8F00"
    btn = {}
    # LICH KHO: hang 2, tu cot B
    ws = wb[SH_K]; x, y = cell_xy(ws, "B", 2)
    h = int(round((ws.row_dimensions[2].height or 15) * 96 / 72)) - 4
    specs = [("IN CẢ TUẦN", "InCaTuan", BL, 220), ("IN 1 NGÀY", "In1Ngay", BL, 190),
             ("IN LỊCH", "InLich", GR, 140), ("TUẦN MỚI", "TuanMoi", RD, 170)]
    lst = []; xx = x + 4
    for t, m, c, w in specs:
        lst.append(dict(x=xx, y=y + 3, w=w, h=h - 2, text=t, macro=m, color=c, size=20)); xx += w + 8
    btn[SH_K] = lst
    # LICH BOC XEP: hang 2, cot B-D (chu nho)
    ws = wb[SH_B]; x, y = cell_xy(ws, "A", 2)
    h = int(round((ws.row_dimensions[2].height or 15) * 96 / 72)) - 4
    lst = []; xx = x + 4
    for t, m, c, w in [("IN CẢ TUẦN", "InCaTuan", BL, 100), ("IN 1 NGÀY", "In1Ngay", BL, 90), ("IN LỊCH", "InLich", GR, 75)]:
        lst.append(dict(x=xx, y=y + 2, w=w, h=h, text=t, macro=m, color=c, size=10)); xx += w + 5
    btn[SH_B] = lst
    # PHIEU + TONG HOP: cot ben phai, xep doc
    for sh, col in ((SH_PK, "H"), (SH_PB, "H"), (SH_TH, "S")):
        ws = wb[sh]; x, y = cell_xy(ws, col, 1)
        specs = [("IN CẢ TUẦN", "InCaTuan", BL), ("IN 1 NGÀY", "In1Ngay", BL),
                 ("IN TỔNG HỢP", "InTongHop", GR), ("IN LỊCH", "InLich", GR), ("TUẦN MỚI", "TuanMoi", RD)]
        lst = []; yy = y + 6
        for t, m, c in specs:
            lst.append(dict(x=x + 6, y=yy, w=150, h=34, text=t, macro=m, color=c, size=12)); yy += 42
        btn[sh] = lst
    return btn


def main(old_kho, old_bx, lich_kho, lich_bx, out):
    import os, tempfile
    from xlsm_tool import make_xlsm
    here = os.path.dirname(os.path.abspath(__file__))
    wbk = openpyxl.load_workbook(lich_kho)
    src_k = wbk[TEMPLATE_SHEET]
    src_b = openpyxl.load_workbook(lich_bx)[TEMPLATE_SHEET]
    wb = openpyxl.Workbook()
    wb.loaded_theme = wbk.loaded_theme   # giu mau theo file goc
    hd = wb.active; hd.title = "HUONG DAN"
    wsd = wb.create_sheet(SH_DS); wk = wb.create_sheet(SH_K); wbx = wb.create_sheet(SH_B)
    pk = wb.create_sheet(SH_PK); pb = wb.create_sheet(SH_PB); th = wb.create_sheet(SH_TH)
    tt = wb.create_sheet(SH_T)
    lam_lich(src_k, wk, SH_K, "KHO"); lam_lich(src_b, wbx, SH_B, "BỐC XẾP")
    ds = lam_ds_data(old_kho, old_bx, doc_lich(wk, SH_K), doc_lich(wbx, SH_B))
    sheet_hd(hd); sheet_ds(wsd, ds); sheet_tt(tt)
    sheet_phieu(pk, "KHO", "Kho"); sheet_phieu(pb, "BX", "Nhóm BX"); sheet_th(th)
    for w in (pk, pb):
        w.column_dimensions["H"].width = 24
    th.column_dimensions["S"].width = 24
    for w in (pk, pb, th):
        khoa(w)
    for w, col in ((hd, "7F7F7F"), (wsd, "70AD47"), (wk, "FFC000"), (wbx, "FFC000"), (pk, "1F4E78"), (pb, "1F4E78"), (th, "375623")):
        w.sheet_properties.tabColor = col
    wb.active = 2
    for w in wb.worksheets:
        w.sheet_view.tabSelected = (w is wk)
    wb.calculation.fullCalcOnLoad = True
    tmpd = tempfile.mkdtemp()
    tmpx = os.path.join(tmpd, "tam.xlsx")
    wb.save(tmpx)
    vba = os.path.join(tmpd, "vbaProject.bin")
    import subprocess
    subprocess.run([sys.executable, os.path.join(here, "lo_vba.py"), os.path.join(here, "BaoCao.bas"), vba], check=True)
    make_xlsm(tmpx, vba, nut_bam(wb), wb, out)
    print("OK", out, "nguoi:", len(ds))
    for p in ds:
        print("  ", p)


if __name__ == "__main__":
    main(*sys.argv[1:6])
