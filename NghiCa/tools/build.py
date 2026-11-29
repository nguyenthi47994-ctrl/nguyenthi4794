# -*- coding: utf-8 -*-
"""Tạo sheet 'Lịch nghỉ ca' dạng bảng chấm công từ file nghỉ ca cũ (giữ macro)."""
import sys, datetime
import openpyxl
from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
from openpyxl.formatting.rule import FormulaRule
from openpyxl.worksheet.datavalidation import DataValidation
from openpyxl.utils import get_column_letter as L
from openpyxl.comments import Comment
from openpyxl.workbook.properties import CalcProperties

SRC, DST = sys.argv[1], sys.argv[2]
wb = openpyxl.load_workbook(SRC, keep_vba=True)
wbv = openpyxl.load_workbook(SRC, data_only=True)
kho, bx = wb["Kho"], wb["Bốc Xếp"]

# ---------------- Danh sách người ----------------
def people(ws, r1, r2):
    out = []
    for r in range(r1, r2 + 1):
        n, v = ws.cell(r, 14).value, ws.cell(r, 15).value
        if v:
            out.append([str(n).strip(), str(v).strip()])
    return out

kho_p = people(kho, 3, 21)
bx_p = people(bx, 3, 14)
kiem_full = [p for p in bx_p if p[1] == "Kiểm"][0][0]
kho_p.append([kiem_full, "Kiểm"])          # Kiểm: đầu tháng làm Kho

# ---------------- Bố cục ----------------
FONT = "Arial"
C_STT, C_TEN, C_VT = 1, 2, 3
D0 = 4                                     # cột ngày đầu (Tuần cũ)
NW = 7                                     # Tuần cũ + 6 tuần
DL = D0 + NW * 7 - 1                       # cột ngày cuối (AZ)
S0 = DL + 1                                # BA: số ca Tuần cũ
C_TONG, C_DM, C_CON, C_GC = S0 + 7, S0 + 8, S0 + 9, S0 + 10
LASTC = C_GC
R_TITLE, R_WEEK, R_THU, R_NGAY = 1, 4, 5, 6
R_GKHO = 7
R_K1 = 8
R_K2 = R_K1 + len(kho_p) - 1
R_GBX = R_K2 + 1
R_B1 = R_GBX + 1
R_B2 = R_B1 + len(bx_p) - 1
R_SUMK = R_B2 + 2
R_SUMB, R_SUMT, R_NOTE = R_SUMK + 1, R_SUMK + 2, R_SUMK + 3
R_TD = R_NOTE + 2                          # tiêu đề theo dõi cắt nghỉ
R_TDH = R_TD + 1
R_TD1 = R_TDH + 1
R_TD6 = R_TD1 + 5
R_HD = R_TD6 + 2                           # hướng dẫn

def wcol(w, d=0):                          # w: 0 = Tuần cũ, 1..6
    return D0 + w * 7 + d

ws = wb.create_sheet("Lịch nghỉ ca", 0)
ws.sheet_view.showGridLines = False
ws.sheet_view.zoomScale = 85

# Màu
XANH_DAM = "1F3864"
NEN_TD = "DCE6F1"     # tiêu đề cột
NEN_KHO = "BDD7EE"
NEN_BX = "F8CBAD"
NEN_CU = "EDEDED"     # tuần cũ
NEN_CN = "FFF8E1"     # chủ nhật
NEN_NHAP = "FFF2CC"   # ô nhập
VIEN = "BFBFBF"

def fill(c): return PatternFill("solid", start_color=c, end_color=c)
thin = Side(style="thin", color=VIEN)
med = Side(style="medium", color="404040")
CENTER = Alignment(horizontal="center", vertical="center", wrap_text=True)
LEFT = Alignment(horizontal="left", vertical="center", wrap_text=True)

def put(r, c, v=None, bold=False, size=10, color="000000", bg=None, al=CENTER, fmt=None, italic=False):
    cell = ws.cell(r, c)
    if v is not None:
        cell.value = v
    cell.font = Font(name=FONT, size=size, bold=bold, color=color, italic=italic)
    cell.alignment = al
    if bg: cell.fill = fill(bg)
    if fmt: cell.number_format = fmt
    return cell

def merge(r1, c1, r2, c2, v=None, **kw):
    put(r1, c1, v, **kw)
    if (r1, c1) != (r2, c2):
        ws.merge_cells(start_row=r1, start_column=c1, end_row=r2, end_column=c2)
    if kw.get("bg"):
        for r in range(r1, r2 + 1):
            for c in range(c1, c2 + 1):
                ws.cell(r, c).fill = fill(kw["bg"])

# ---- Độ rộng cột ----
ws.column_dimensions[L(C_STT)].width = 5
ws.column_dimensions[L(C_TEN)].width = 24
ws.column_dimensions[L(C_VT)].width = 9
for c in range(D0, DL + 1):
    ws.column_dimensions[L(c)].width = 3.9
for c in range(S0, S0 + 7):
    ws.column_dimensions[L(c)].width = 6.6
ws.column_dimensions[L(C_TONG)].width = 8
ws.column_dimensions[L(C_DM)].width = 7.5
ws.column_dimensions[L(C_CON)].width = 11
ws.column_dimensions[L(C_GC)].width = 40

# ---- Dòng 1: tiêu đề ----
merge(R_TITLE, 1, R_TITLE, LASTC,
      '="LỊCH NGHỈ CA THÁNG "&$C$2&"/"&$C$3&"  -  KHO & BỐC XẾP"',
      bold=True, size=16, color=XANH_DAM)
ws.row_dimensions[R_TITLE].height = 30

# ---- Dòng 2-3: ô nhập + chú thích ----
put(2, C_TEN, "Tháng:", bold=True, al=Alignment(horizontal="right", vertical="center"))
put(2, C_VT, wbv["Kho"]["Y1"].value or 11, bold=True, size=11, color="C00000", bg=NEN_NHAP)
put(3, C_TEN, "Năm:", bold=True, al=Alignment(horizontal="right", vertical="center"))
put(3, C_VT, 2026, bold=True, size=11, color="C00000", bg=NEN_NHAP)
merge(2, wcol(0), 2, wcol(0, 6), "Số ca nghỉ tháng:", bold=True, al=Alignment(horizontal="right", vertical="center"))
merge(2, wcol(1), 2, wcol(1, 1), wbv["Kho"]["Y2"].value or 4, bold=True, size=11, color="C00000", bg=NEN_NHAP)
merge(3, wcol(0), 3, wcol(0, 6), "Hôm nay:", bold=True, al=Alignment(horizontal="right", vertical="center"))
merge(3, wcol(1), 3, wcol(1, 2), "=TODAY()", bold=True, fmt="dd/mm/yyyy")
for r in (2, 3):
    for c in (C_VT, wcol(1), wcol(1, 1)):
        ws.cell(r, c).border = Border(left=thin, right=thin, top=thin, bottom=thin)
for c in (wcol(1), wcol(1, 1)):
    ws.cell(2, c).border = Border(top=thin, bottom=thin, left=thin if c == wcol(1) else None, right=thin if c == wcol(1, 1) else None)

legend = [
    (2, wcol(2), "x", "C6EFCE", "006100", "Nghỉ ca"),
    (2, wcol(3, 4), "-", "D9D9D9", "7F7F7F", "Tuần đó không làm ở tổ này"),
    (2, wcol(5, 1), "", "FFC7CE", "9C0006", "2 tuần liền chưa nghỉ"),
    (3, wcol(2), "", "FFEB9C", "9C5700", "Tuần này chưa nghỉ"),
    (3, wcol(3, 4), "", "F4B183", "000000", "Cột hôm nay"),
    (3, wcol(5, 1), "", NEN_CU, "000000", "Tuần cũ: chỉ xem, không tính"),
]
for r, c, sym, bg, fc, txt in legend:
    put(r, c, sym, bold=True, color=fc, bg=bg).border = Border(left=thin, right=thin, top=thin, bottom=thin)
    merge(r, c + 1, r, c + 9, txt, size=9, al=LEFT)
ws.row_dimensions[2].height = 18
ws.row_dimensions[3].height = 18

# ---- Dòng 4-6: tiêu đề bảng ----
merge(R_WEEK, C_STT, R_NGAY, C_STT, "STT", bold=True, bg=NEN_TD)
merge(R_WEEK, C_TEN, R_NGAY, C_TEN, "Họ và tên", bold=True, bg=NEN_TD)
merge(R_WEEK, C_VT, R_NGAY, C_VT, "Viết tắt", bold=True, bg=NEN_TD)
THU = ["T2", "T3", "T4", "T5", "T6", "T7", "CN"]
for w in range(NW):
    c1, c7 = wcol(w), wcol(w, 6)
    ten = "TUẦN CŨ" if w == 0 else f"TUẦN {w}"
    merge(R_WEEK, c1, R_WEEK, c7,
          f'="{ten} ("&TEXT({L(c1)}{R_NGAY},"dd/mm")&" - "&TEXT({L(c7)}{R_NGAY},"dd/mm")&")"',
          bold=True, size=9, bg=NEN_CU if w == 0 else NEN_TD)
    for d in range(7):
        c = wcol(w, d)
        put(R_THU, c, THU[d], bold=True, size=9, bg=NEN_CU if w == 0 else ("FFE699" if d == 6 else NEN_TD))
        if w == 1 and d == 0:
            f = f"=DATE($C$3,$C$2,1)-WEEKDAY(DATE($C$3,$C$2,1),3)"
        elif w == 0 and d == 0:
            f = f"={L(wcol(1))}{R_NGAY}-7"
        else:
            f = f"={L(c - 1)}{R_NGAY}+1"
        put(R_NGAY, c, f, bold=True, size=9, fmt="dd", bg=NEN_CU if w == 0 else ("FFE699" if d == 6 else NEN_TD))
merge(R_WEEK, S0, R_WEEK, S0 + 6, "SỐ CA NGHỈ THEO TUẦN", bold=True, size=9, bg=NEN_TD)
for w in range(NW):
    merge(R_THU, S0 + w, R_NGAY, S0 + w, "Tuần cũ" if w == 0 else f"Tuần {w}",
          bold=True, size=9, bg=NEN_CU if w == 0 else NEN_TD)
merge(R_WEEK, C_TONG, R_NGAY, C_TONG, "Tổng ca nghỉ", bold=True, size=9, bg=NEN_TD)
merge(R_WEEK, C_DM, R_NGAY, C_DM, "Số ca tháng", bold=True, size=9, bg=NEN_TD)
merge(R_WEEK, C_CON, R_NGAY, C_CON, "Còn lại\n(-) Phép, (+) Nợ", bold=True, size=9, bg=NEN_TD)
merge(R_WEEK, C_GC, R_NGAY, C_GC, "Ghi chú", bold=True, size=9, bg=NEN_TD)
ws.row_dimensions[R_WEEK].height = 22
ws.row_dimensions[R_THU].height = 16
ws.row_dimensions[R_NGAY].height = 16

# ---- Nhóm + người ----
def group_row(r, text, bg):
    merge(r, C_STT, r, C_VT, text, bold=True, size=10, color=XANH_DAM, bg=bg, al=LEFT)
    for c in range(D0, LASTC + 1):
        ws.cell(r, c).fill = fill(bg)
    ws.row_dimensions[r].height = 18

group_row(R_GKHO, f"  KHO", NEN_KHO)
group_row(R_GBX, f"  BỐC XẾP", NEN_BX)

ALL_R = f"$C${R_K1}:$C${R_B2}"
DAYS_R = f"${L(wcol(1))}${R_K1}:${L(DL)}${R_B2}"     # Tuần 1..6 (không tính tuần cũ)

def person_rows(plist, r1):
    for i, (ten, vt) in enumerate(plist):
        r = r1 + i
        put(r, C_STT, i + 1)
        put(r, C_TEN, ten, al=LEFT)
        put(r, C_VT, vt, bold=True)
        for w in range(NW):
            for d in range(7):
                c = wcol(w, d)
                put(r, c, None, bold=True, size=10, bg=NEN_CU if w == 0 else (NEN_CN if d == 6 else None))
            rg = f"{L(wcol(w))}{r}:{L(wcol(w, 6))}{r}"
            cnt = f'(COUNTA({rg})-COUNTIF({rg},"-"))'
            put(r, S0 + w, f'=IF(COUNTIF({rg},"-")=7,"–",IF({cnt}=0,"",{cnt}))',
                bold=True, bg=NEN_CU if w == 0 else None)
        put(r, C_TONG, f'=SUMPRODUCT(({ALL_R}=$C{r})*({DAYS_R}<>"")*({DAYS_R}<>"-"))', bold=True, bg="F2F2F2")
        put(r, C_DM, f"=${L(wcol(1))}$2")
        put(r, C_CON, f"={L(C_DM)}{r}-{L(C_TONG)}{r}", bold=True)
        put(r, C_GC, None, size=9, al=LEFT)
        ws.row_dimensions[r].height = 17

person_rows(kho_p, R_K1)
person_rows(bx_p, R_B1)

# ---- Dòng đếm theo ngày ----
def sum_row(r, label, f, bg, bold=True, size=10):
    merge(r, C_STT, r, C_VT, label, bold=True, bg=bg, al=Alignment(horizontal="right", vertical="center"))
    for w in range(NW):
        for d in range(7):
            c = wcol(w, d)
            put(r, c, f(L(c)), bold=bold, size=9, bg=bg, fmt='0;-0;""')
        put(r, S0 + w, f"=SUM({L(wcol(w))}{r}:{L(wcol(w, 6))}{r})", bold=True, bg=bg, fmt='0;-0;""')
    put(r, C_TONG, f"=SUM({L(S0 + 1)}{r}:{L(S0 + 6)}{r})", bold=True, bg=bg, fmt='0;-0;""')
    for c in (C_DM, C_CON, C_GC):
        put(r, c, None, bg=bg)
    ws.row_dimensions[r].height = 18

sum_row(R_SUMK, "Kho nghỉ:", lambda c: f'=COUNTA({c}{R_K1}:{c}{R_K2})-COUNTIF({c}{R_K1}:{c}{R_K2},"-")', "DEEAF6")
sum_row(R_SUMB, "Bốc Xếp nghỉ:", lambda c: f'=COUNTA({c}{R_B1}:{c}{R_B2})-COUNTIF({c}{R_B1}:{c}{R_B2},"-")', "FBE5D6")
sum_row(R_SUMT, "TỔNG NGHỈ TRONG NGÀY:", lambda c: f"={c}{R_SUMK}+{c}{R_SUMB}", "FFE699")
merge(R_NOTE, C_STT, R_NOTE, C_VT, "Ghi chú ngày:", bold=True, al=Alignment(horizontal="right", vertical="center"))
for c in range(D0, DL + 1):
    put(R_NOTE, c, None, size=8, color="C00000",
        al=Alignment(horizontal="center", vertical="bottom", text_rotation=90, wrap_text=True))
ws.row_dimensions[R_NOTE].height = 95
ws.row_dimensions[R_B2 + 1].height = 6

# ---- Khối theo dõi cắt nghỉ ----
merge(R_TD, C_STT, R_TD, LASTC, "THEO DÕI CẮT NGHỈ  (danh sách tự cập nhật theo bảng trên)",
      bold=True, size=12, color=XANH_DAM, al=LEFT)
ws.row_dimensions[R_TD].height = 24
blocks = [(wcol(0), wcol(1, 6), "KHO - Tuần trước chưa nghỉ", NEN_KHO),
          (wcol(2), wcol(3, 6), "KHO - Tuần này chưa nghỉ", NEN_KHO),
          (wcol(4), wcol(5, 6), "BỐC XẾP - Tuần trước chưa nghỉ", NEN_BX),
          (wcol(6), S0 + 6, "BỐC XẾP - Tuần này chưa nghỉ", NEN_BX)]
merge(R_TDH, C_STT, R_TDH, C_VT, "Tuần", bold=True, bg=NEN_TD)
for c1, c2, t, bg in blocks:
    merge(R_TDH, c1, R_TDH, c2, t, bold=True, bg=bg)
ws.row_dimensions[R_TDH].height = 20
for w in range(1, 7):
    r = R_TD1 + w - 1
    merge(r, C_STT, r, C_VT, f"={L(wcol(w))}{R_WEEK}", bold=True, size=9)
    pk, tk = f"{L(S0 + w - 1)}{R_K1}:{L(S0 + w - 1)}{R_K2}", f"{L(S0 + w)}{R_K1}:{L(S0 + w)}{R_K2}"
    pb, tb = f"{L(S0 + w - 1)}{R_B1}:{L(S0 + w - 1)}{R_B2}", f"{L(S0 + w)}{R_B1}:{L(S0 + w)}{R_B2}"
    nk, nb = f"$C${R_K1}:$C${R_K2}", f"$C${R_B1}:$C${R_B2}"
    fs = [f"=ChuaNghiCa({pk},{tk},{nk})", f"=ChuaXepNghi({tk},{nk})",
          f"=ChuaNghiCa({pb},{tb},{nb})", f"=ChuaXepNghi({tb},{nb})"]
    for (c1, c2, t, bg), f in zip(blocks, fs):
        merge(r, c1, r, c2, f, size=9, al=LEFT)
    ws.row_dimensions[r].height = 40

# ---- Hướng dẫn ----
hd = ["CÁCH DÙNG:",
      "1. Đầu tháng: sửa ô Tháng, Năm, Số ca nghỉ tháng (ô nền vàng). Ngày các tuần tự đổi.",
      "2. Ai nghỉ ngày nào: gõ x vào ô của người đó, ngày đó. Xóa x nếu hủy nghỉ.",
      "3. Tuần nào người đó không làm ở tổ này (ví dụ chuyển tổ): gõ dấu - vào các ô của tuần đó.",
      "4. Ghi chú cho 1 người 1 ngày: chuột phải vào ô > New Note (hoặc Insert Comment). Ghi chú chung: cột Ghi chú hoặc dòng Ghi chú ngày.",
      "5. Khối Theo dõi cắt nghỉ cần BẬT MACRO (Enable Content) mới hiện danh sách tên."]
for i, t in enumerate(hd):
    merge(R_HD + i, C_STT, R_HD + i, LASTC, t, bold=(i == 0), size=9,
          color="404040", al=Alignment(horizontal="left", vertical="center"))

# ---- Viền ----
def box(r1, c1, r2, c2):
    for r in range(r1, r2 + 1):
        for c in range(c1, c2 + 1):
            ws.cell(r, c).border = Border(left=thin, right=thin, top=thin, bottom=thin)

box(R_WEEK, C_STT, R_SUMT, LASTC)
box(R_NOTE, C_STT, R_NOTE, DL)
box(R_TDH, C_STT, R_TD6, S0 + 6)
# đường đậm phân tuần + khung ngoài
VCOLS = [wcol(w) for w in range(NW)] + [S0, C_TONG, C_GC + 1]
def thick_left(c, r1, r2):
    for r in range(r1, r2 + 1):
        cell = ws.cell(r, c)
        b = cell.border
        cell.border = Border(left=med, right=b.right, top=b.top, bottom=b.bottom)
for c in VCOLS:
    if c <= LASTC:
        thick_left(c, R_WEEK, R_SUMT)
    else:
        for r in range(R_WEEK, R_SUMT + 1):
            cell = ws.cell(r, LASTC); b = cell.border
            cell.border = Border(left=b.left, right=med, top=b.top, bottom=b.bottom)
for c in [wcol(w) for w in range(NW)]:
    thick_left(c, R_NOTE, R_NOTE)
cell = ws.cell(R_NOTE, DL); b = cell.border
cell.border = Border(left=b.left, right=med, top=b.top, bottom=b.bottom)
def hline(r, c1, c2, top=True):
    for c in range(c1, c2 + 1):
        cell = ws.cell(r, c); b = cell.border
        cell.border = Border(left=b.left, right=b.right, top=med if top else b.top, bottom=b.bottom if top else med)
hline(R_WEEK, C_STT, LASTC)
hline(R_GKHO, C_STT, LASTC)
hline(R_GBX, C_STT, LASTC)
hline(R_SUMK, C_STT, LASTC)
hline(R_SUMT, C_STT, LASTC)
hline(R_SUMT, C_STT, LASTC, top=False)
hline(R_NOTE, C_STT, DL, top=False)

# ---- Ô nhập: kiểm tra dữ liệu ----
dv = DataValidation(type="list", formula1='"x,-"', allow_blank=True, showErrorMessage=True,
                    errorTitle="Nhập sai", error="Chỉ gõ x (nghỉ ca) hoặc - (không làm ở tổ này). Ghi chú thì dùng Note.")
dv.add(f"{L(D0)}{R_K1}:{L(DL)}{R_K2}")
dv.add(f"{L(D0)}{R_B1}:{L(DL)}{R_B2}")
ws.add_data_validation(dv)

# ---- Tô màu tự động ----
def dxf(bg=None, fc=None, bold=None):
    return dict(fill=fill(bg) if bg else None, font=Font(color=fc, bold=bold) if (fc or bold) else None)

for r1, r2 in ((R_K1, R_K2), (R_B1, R_B2)):
    rng = f"{L(D0)}{r1}:{L(DL)}{r2}"
    tl = f"{L(D0)}{r1}"
    ws.conditional_formatting.add(rng, FormulaRule(formula=[f'{tl}="-"'], stopIfTrue=True, **dxf("D9D9D9", "7F7F7F")))
    ws.conditional_formatting.add(rng, FormulaRule(formula=[f'{tl}<>""'], stopIfTrue=True, **dxf("C6EFCE", "006100", True)))
    ws.conditional_formatting.add(rng, FormulaRule(formula=[f'{L(D0)}${R_NGAY}=TODAY()'], **dxf("FBE2D5")))
    # số ca theo tuần: đỏ = 2 tuần liền chưa nghỉ, vàng = tuần này chưa nghỉ (chỉ khi tuần đã bắt đầu)
    srng = f"{L(S0 + 1)}{r1}:{L(S0 + 6)}{r2}"
    a, p = f"{L(S0 + 1)}{r1}", f"{L(S0)}{r1}"
    start = f"INDEX(${L(D0)}${R_NGAY}:${L(DL)}${R_NGAY},1,(COLUMN({a})-COLUMN(${L(S0)}{r1}))*7+1)"
    ws.conditional_formatting.add(srng, FormulaRule(formula=[f'AND({a}="",{p}="",{start}<=TODAY())'], stopIfTrue=True, **dxf("FFC7CE", "9C0006")))
    ws.conditional_formatting.add(srng, FormulaRule(formula=[f'AND({a}="",{start}<=TODAY())'], **dxf("FFEB9C", "9C5700")))
    # còn lại
    cr = f"{L(C_CON)}{r1}:{L(C_CON)}{r2}"
    c0 = f"{L(C_CON)}{r1}"
    ws.conditional_formatting.add(cr, FormulaRule(formula=[f"{c0}<0"], stopIfTrue=True, **dxf("FFC7CE", "9C0006", True)))
    ws.conditional_formatting.add(cr, FormulaRule(formula=[f"{c0}>0"], **dxf("E2EFDA", "375623", True)))
    tr = f"{L(C_TONG)}{r1}:{L(C_TONG)}{r2}"
    ws.conditional_formatting.add(tr, FormulaRule(formula=[f"{L(C_TONG)}{r1}>{L(C_DM)}{r1}"], **dxf(None, "C00000", True)))

# đầu cột ngày: hôm nay = cam; ngày ngoài tháng = chữ xám
hrng = f"{L(wcol(1))}{R_THU}:{L(DL)}{R_NGAY}"
ws.conditional_formatting.add(f"{L(D0)}{R_THU}:{L(DL)}{R_NGAY}",
    FormulaRule(formula=[f"{L(D0)}${R_NGAY}=TODAY()"], stopIfTrue=True, **dxf("F4B183", "000000", True)))
ws.conditional_formatting.add(hrng,
    FormulaRule(formula=[f"MONTH({L(wcol(1))}${R_NGAY})<>$C$2"], **dxf(None, "A6A6A6")))

# ---- Chuyển dữ liệu cũ ----
OLD = {  # tuần -> dòng đầu khối 7 dòng (cột D..J)
    "Kho": [5, 16, 27, 38, 49, 60, 71],
    "Bốc Xếp": [5, 17, 29, 40, 52, 64, 76],
}
row_of = {}
for i, (_, vt) in enumerate(kho_p): row_of[("Kho", vt)] = R_K1 + i
for i, (_, vt) in enumerate(bx_p): row_of[("Bốc Xếp", vt)] = R_B1 + i
log = []
for sh, starts in OLD.items():
    src = wb[sh]
    for w, r0 in enumerate(starts):
        for rr in range(r0, r0 + 7):
            for d in range(7):
                v = src.cell(rr, 4 + d).value
                if v is None or str(v).strip() == "" or str(v).startswith("="):
                    continue
                vt = str(v).strip()
                key = (sh, vt)
                if key not in row_of:
                    log.append(f"KHONG KHOP: {sh} {src.cell(rr, 4 + d).coordinate} '{v}'")
                    continue
                cell = ws.cell(row_of[key], wcol(w, d))
                if cell.value == "x":
                    log.append(f"TRUNG: {sh} {src.cell(rr, 4 + d).coordinate} '{v}'")
                cell.value = "x"

# Kiểm: Kho tuần cũ..2, Bốc Xếp tuần 3..6 (dấu - cho tuần không làm ở tổ)
rk, rb = row_of[("Kho", "Kiểm")], row_of[("Bốc Xếp", "Kiểm")]
for w in range(NW):
    for d in range(7):
        if w >= 3: ws.cell(rk, wcol(w, d)).value = "-"
        else: ws.cell(rb, wcol(w, d)).value = "-"
for r in (rk, rb):
    ws.cell(r, C_GC).value = "Đầu tháng làm Kho, cuối tháng làm Bốc Xếp"

# Ghi chú cũ
def find_col(day, mon):
    base = datetime.date(2026, 10, 19)
    return D0 + (datetime.date(2026, mon, day) - base).days
ws.cell(R_NOTE, find_col(17, 11)).value = "Phúc 3 17 sớm 18 trễ"
ws.cell(R_NOTE, find_col(28, 11)).value = "28 29 KIỂM KÊ"
ws.cell(row_of[("Bốc Xếp", "Hào")], C_GC).value = "Tuần 2: hào full; Tuần 3: Hào Full"

# ---- Cố định, in ấn ----
ws.freeze_panes = ws.cell(R_K1 - 1, D0)
ws.page_setup.orientation = "landscape"
ws.page_setup.paperSize = ws.PAPERSIZE_A4
ws.page_setup.fitToWidth = 1
ws.page_setup.fitToHeight = 0
ws.sheet_properties.pageSetUpPr.fitToPage = True
ws.print_options.horizontalCentered = True
ws.page_margins.left = ws.page_margins.right = 0.3
ws.page_margins.top = ws.page_margins.bottom = 0.5
ws.print_area = f"A1:{L(LASTC)}{R_TD6}"
ws.print_title_rows = f"{R_WEEK}:{R_NGAY}"
ws.oddFooter.center.text = "Trang &P/&N"
ws.oddFooter.center.size = 9

wb.active = 0
for s in wb.worksheets:
    s.sheet_view.tabSelected = (s.title == ws.title)
wb.calculation = CalcProperties(fullCalcOnLoad=True)
wb.save(DST)
print("\n".join(log) or "Khong co canh bao chuyen du lieu")
print("Kho rows", R_K1, R_K2, "BX rows", R_B1, R_B2, "sum rows", R_SUMK, R_SUMT, "TD", R_TD1, R_TD6, "lastcol", L(LASTC))
