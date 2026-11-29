# -*- coding: utf-8 -*-
"""v1.7: Phân công nghỉ ca theo tuần (kiểu A) + Lịch tháng tự tính + Danh sách nhân viên.
Nhập liệu ở sheet 'Phân công tuần' (gõ/chọn tên dưới mỗi ngày).
Sheet 'Lịch nghỉ ca' tự tính từ đó (khóa, chỉ xem). Giữ nguyên macro và 2 sheet cũ.
"""
import sys, datetime
import openpyxl
from openpyxl.styles import Font, PatternFill, Alignment, Border, Side, Protection
from openpyxl.formatting.rule import FormulaRule
from openpyxl.worksheet.datavalidation import DataValidation
from openpyxl.worksheet.pagebreak import Break, RowBreak
from openpyxl.utils import get_column_letter as L
from openpyxl.workbook.defined_name import DefinedName
from openpyxl.workbook.properties import CalcProperties

SRC, DST = sys.argv[1], sys.argv[2]
TODAY = datetime.date(*map(int, sys.argv[3].split("-"))) if len(sys.argv) > 3 else datetime.date.today()

# ================= CẤU HÌNH =================
FONT = "Arial"
THANG, NAM, SO_CA = 11, 2026, 4
KHO_SLOT, BX_SLOT = 10, 6          # số ô tên mỗi ngày
KHO_ROWS, BX_ROWS = 30, 20         # số dòng nhân viên (có dòng trống dự phòng)
NW = 7                             # Tuần cũ + 6 tuần
MATKHAU = "040794"                 # mật khẩu khóa công thức
S_PCT, S_LICH, S_DS = "Phân công tuần", "Lịch nghỉ ca", "Danh sách"
Q_PCT, Q_LICH, Q_DS = f"'{S_PCT}'", f"'{S_LICH}'", f"'{S_DS}'"

XANH_DAM = "1F3864"; NEN_TD = "DCE6F1"; NEN_KHO = "DDEBF7"; NEN_BX = "FCE4D6"
NEN_KHO_DAM = "BDD7EE"; NEN_BX_DAM = "F8CBAD"; NEN_CU = "EDEDED"; NEN_CN = "FFF8E1"
NEN_NHAP = "FFF2CC"; VIEN = "BFBFBF"
CHU_KHO = "1F4E79"; CHU_BX = "843C0C"
NEN_DO = "FFE1E1"; NEN_VANG = "FFF4CC"

wb = openpyxl.load_workbook(SRC, keep_vba=True)
kho_old, bx_old = wb["Kho"], wb["Bốc Xếp"]

def fill(c): return PatternFill("solid", start_color=c, end_color=c)
thin = Side(style="thin", color=VIEN)
med = Side(style="medium", color="404040")
BOX = Border(left=thin, right=thin, top=thin, bottom=thin)
CEN = Alignment(horizontal="center", vertical="center", wrap_text=True)
LEFT = Alignment(horizontal="left", vertical="center", wrap_text=True)
LEFT_TOP = Alignment(horizontal="left", vertical="top", wrap_text=True)
RIGHT = Alignment(horizontal="right", vertical="center")
SLOT_AL = Alignment(horizontal="center", vertical="center", shrink_to_fit=True)

def make_put(ws):
    def put(r, c, v=None, bold=False, size=11, color="000000", bg=None, al=CEN, fmt=None, italic=False, border=None):
        cell = ws.cell(r, c)
        if v is not None:
            cell.value = v
        cell.font = Font(name=FONT, size=size, bold=bold, color=color, italic=italic)
        cell.alignment = al
        if bg: cell.fill = fill(bg)
        if fmt: cell.number_format = fmt
        if border: cell.border = border
        return cell
    def merge(r1, c1, r2, c2, v=None, **kw):
        put(r1, c1, v, **kw)
        for r in range(r1, r2 + 1):
            for c in range(c1, c2 + 1):
                if kw.get("bg"): ws.cell(r, c).fill = fill(kw["bg"])
                if kw.get("border"): ws.cell(r, c).border = kw["border"]
        if (r1, c1) != (r2, c2):
            ws.merge_cells(start_row=r1, start_column=c1, end_row=r2, end_column=c2)
    return put, merge

def outline(ws, r1, c1, r2, c2, side=med):
    for r in range(r1, r2 + 1):
        for c in range(c1, c2 + 1):
            cell = ws.cell(r, c); b = cell.border
            cell.border = Border(left=side if c == c1 else b.left, right=side if c == c2 else b.right,
                                 top=side if r == r1 else b.top, bottom=side if r == r2 else b.bottom)

def dxf(bg=None, fc=None, bold=None):
    return dict(fill=fill(bg) if bg else None, font=Font(color=fc, bold=bold) if (fc or bold) else None)

# ================= DANH SÁCH NGƯỜI (từ file cũ) =================
def people(ws, r1, r2):
    out = []
    for r in range(r1, r2 + 1):
        n, v = ws.cell(r, 14).value, ws.cell(r, 15).value
        if v: out.append([str(n).strip(), str(v).strip()])
    return out
kho_p = people(kho_old, 3, 21)
bx_p = people(bx_old, 3, 14)
kho_p.append([[p for p in bx_p if p[1] == "Kiểm"][0][0], "Kiểm"])
assert len(kho_p) <= KHO_ROWS and len(bx_p) <= BX_ROWS
# Kiểm: Kho tuần cũ..2, Bốc Xếp tuần 3..6
TUAN = {("Kho", "Kiểm"): (0, 2), ("Bốc Xếp", "Kiểm"): (3, None)}
GHICHU = {("Kho", "Kiểm"): "Đầu tháng làm Kho, cuối tháng làm Bốc Xếp",
          ("Bốc Xếp", "Kiểm"): "Đầu tháng làm Kho, cuối tháng làm Bốc Xếp",
          ("Bốc Xếp", "Hào"): "Tuần 2: hào full; Tuần 3: Hào Full"}

# ================= SHEET DANH SÁCH =================
ds = wb.create_sheet(S_DS, 0)
put, merge = make_put(ds)
ds.sheet_view.showGridLines = False
for col, w in zip("ABCDEF", (6, 30, 12, 10, 10, 46)):
    ds.column_dimensions[col].width = w
merge(1, 1, 1, 6, "DANH SÁCH NHÂN VIÊN", bold=True, size=16, color=XANH_DAM)
ds.row_dimensions[1].height = 30
merge(2, 1, 2, 6, "Từ tuần / Đến tuần: để trống = làm cả tháng (Tuần cũ = 0, Tuần 1 = 1 ... Tuần 6 = 6). "
      "Đến tuần chỉ điền khi nghỉ việc / chuyển tổ: sang tháng mới người đó tự bỏ khỏi danh sách.",
      size=10, italic=True, color="595959", al=LEFT)
ds.row_dimensions[2].height = 30
ds.row_dimensions[3].height = 34
put(3, 6, "Xóa: bấm vào dòng người cần xóa, rồi bấm nút XÓA NHÂN SỰ.", size=10, italic=True, color="595959", al=LEFT)
for c, t in enumerate(["STT", "Họ và tên", "Viết tắt", "Từ tuần", "Đến tuần", "Ghi chú"], 1):
    put(4, c, t, bold=True, bg=NEN_TD, border=BOX)
ds.row_dimensions[4].height = 22
DS_GK = 5; DS_K1 = 6; DS_K2 = DS_K1 + KHO_ROWS - 1
DS_GB = DS_K2 + 1; DS_B1 = DS_GB + 1; DS_B2 = DS_B1 + BX_ROWS - 1
merge(DS_GK, 1, DS_GK, 6, "  KHO", bold=True, color=XANH_DAM, bg=NEN_KHO_DAM, al=LEFT, border=BOX)
merge(DS_GB, 1, DS_GB, 6, "  BỐC XẾP", bold=True, color=XANH_DAM, bg=NEN_BX_DAM, al=LEFT, border=BOX)
def ds_rows(plist, r1, nrows, team):
    for i in range(nrows):
        r = r1 + i
        ten, vt = plist[i] if i < len(plist) else (None, None)
        put(r, 1, f'=IF(C{r}="","",ROW()-{r1 - 1})', border=BOX)
        put(r, 2, ten, al=LEFT, bg=NEN_NHAP, border=BOX).protection = Protection(locked=False)
        put(r, 3, vt, bold=True, bg=NEN_NHAP, border=BOX).protection = Protection(locked=False)
        tu, den = TUAN.get((team, vt), (None, None))
        put(r, 4, tu, bg=NEN_NHAP, border=BOX).protection = Protection(locked=False)
        put(r, 5, den, bg=NEN_NHAP, border=BOX).protection = Protection(locked=False)
        put(r, 6, GHICHU.get((team, vt)), size=10, al=LEFT, bg=NEN_NHAP, border=BOX).protection = Protection(locked=False)
        ds.row_dimensions[r].height = 19
ds_rows(kho_p, DS_K1, KHO_ROWS, "Kho")
ds_rows(bx_p, DS_B1, BX_ROWS, "Bốc Xếp")
outline(ds, 4, 1, DS_B2, 6)
dvw = DataValidation(type="whole", operator="between", formula1="0", formula2="6", allow_blank=True,
                     showErrorMessage=True, errorTitle="Nhập sai", error="Chỉ nhập số tuần từ 0 đến 6.")
dvw.add(f"D{DS_K1}:E{DS_K2}"); dvw.add(f"D{DS_B1}:E{DS_B2}")
ds.add_data_validation(dvw)
for r1, r2 in ((DS_K1, DS_K2), (DS_B1, DS_B2)):
    ds.conditional_formatting.add(f"C{r1}:C{r2}", FormulaRule(
        formula=[f'AND(C{r1}<>"",COUNTIF($C${r1}:$C${r2},C{r1})>1)'], **dxf("FFC7CE", "9C0006", True)))
ds.freeze_panes = "A5"
ds.page_setup.orientation = "portrait"; ds.page_setup.paperSize = ds.PAPERSIZE_A4
ds.page_setup.fitToWidth = 1; ds.page_setup.fitToHeight = 0
ds.sheet_properties.pageSetUpPr.fitToPage = True
ds.print_options.horizontalCentered = True
ds.print_title_rows = "4:4"
wb.defined_names["ds_kho"] = DefinedName("ds_kho",
    attr_text=f"OFFSET({Q_DS}!$C${DS_K1},0,0,MAX(1,COUNTA({Q_DS}!$C${DS_K1}:$C${DS_K2})),1)")
wb.defined_names["ds_bx"] = DefinedName("ds_bx",
    attr_text=f"OFFSET({Q_DS}!$C${DS_B1},0,0,MAX(1,COUNTA({Q_DS}!$C${DS_B1}:$C${DS_B2})),1)")

# ================= SHEET PHÂN CÔNG TUẦN =================
pc = wb.create_sheet(S_PCT, 0)
put, merge = make_put(pc)
pc.sheet_view.showGridLines = False
pc.sheet_view.zoomScale = 90
FS = 14                                  # cỡ chữ chính
CA, CB, CD0 = 1, 2, 3                    # cột tổ, cột danh sách cần cắt, cột Thứ 2
CDL = CD0 + 6
pc.column_dimensions["A"].width = 6
pc.column_dimensions["B"].width = 46
pc.column_dimensions["J"].width = 2      # khoảng cách trước ảnh tổng hợp
for c in range(CD0, CDL + 1):
    pc.column_dimensions[L(c)].width = 14.5

TOP = 6                                   # dòng đầu khối tuần 0
BLOCK = 4 + KHO_SLOT + BX_SLOT + 4        # header, thứ, ngày + ô tên + 3 dòng đếm + ghi chú + cách
def r0(w): return TOP + w * BLOCK
def rk1(w): return r0(w) + 3
def rk2(w): return rk1(w) + KHO_SLOT - 1
def rb1(w): return rk2(w) + 1
def rb2(w): return rb1(w) + BX_SLOT - 1
def rsk(w): return rb2(w) + 1
def rsb(w): return rsk(w) + 1
def rst(w): return rsk(w) + 2
def rnote(w): return rsk(w) + 3
def rdate(w): return r0(w) + 2
NEXT_MON = "(TODAY()-WEEKDAY(TODAY(),3)+7)"
MON_W0 = f"($C${rdate(0)})"

# --- đầu trang ---
merge(1, 1, 1, CDL, f'="PHÂN CÔNG NGHỈ CA THÁNG "&$C$2&"/"&$E$2&"  -  KHO & BỐC XẾP"',
      bold=True, size=20, color=XANH_DAM)
pc.row_dimensions[1].height = 36
put(2, CB, "Tháng:", bold=True, size=FS, al=RIGHT)
put(2, CD0, THANG, bold=True, size=FS, color="C00000", bg=NEN_NHAP, border=BOX).protection = Protection(locked=False)
put(2, CD0 + 1, "Năm:", bold=True, size=FS, al=RIGHT)
put(2, CD0 + 2, NAM, bold=True, size=FS, color="C00000", bg=NEN_NHAP, border=BOX).protection = Protection(locked=False)
merge(2, CD0 + 3, 2, CD0 + 4, "Số ca tháng:", bold=True, size=FS, al=RIGHT)
put(2, CD0 + 5, SO_CA, bold=True, size=FS, color="C00000", bg=NEN_NHAP, border=BOX).protection = Protection(locked=False)
pc.row_dimensions[2].height = 26
link_next = (f'=IF(AND({NEXT_MON}>={MON_W0},{NEXT_MON}<={MON_W0}+42),'
             f'HYPERLINK("#{Q_PCT}!A"&({TOP}+({NEXT_MON}-{MON_W0})/7*{BLOCK}),'
             f'"»  Tuần kế ("&TEXT({NEXT_MON},"dd/mm")&" - "&TEXT({NEXT_MON}+6,"dd/mm")&")"),'
             f'"Tuần kế ("&TEXT({NEXT_MON},"dd/mm")&") không nằm trong tháng này")')
merge(3, CB, 3, CB, link_next, bold=True, size=12, color="0563C1", al=LEFT)   # C3:E3: nút ĐẾN TUẦN KẾ
THIS_MON = "(TODAY()-WEEKDAY(TODAY(),3))"
link_this = (f'=IF(AND({THIS_MON}>={MON_W0},{THIS_MON}<={MON_W0}+42),'
             f'HYPERLINK("#{Q_PCT}!A"&({TOP}+({THIS_MON}-{MON_W0})/7*{BLOCK}),"» Tuần này"),"")')
merge(3, CD0 + 3, 3, CD0 + 3, link_this, size=12, color="0563C1", al=LEFT)
pc.row_dimensions[3].height = 30
merge(4, CD0 + 6, 4, CDL, '=HYPERLINK("#\'Tổng hợp\'!A1","»  XEM TỔNG HỢP")', bold=True, size=12, color="0563C1", al=LEFT)
merge(4, CA, 4, CD0 + 5, "Cách dùng: bấm vào ô trống dưới ngày → bấm mũi tên ▼ chọn tên (hoặc gõ tên viết tắt). "
      "Hủy nghỉ: chọn ô rồi bấm Delete. Tên tô đỏ = bị ghi 2 lần trong cùng 1 ngày.",
      size=10, italic=True, color="595959", al=LEFT)
pc.row_dimensions[4].height = 30
pc.row_dimensions[5].height = 8

THU = ["Thứ 2", "Thứ 3", "Thứ 4", "Thứ 5", "Thứ 6", "Thứ 7", "Chủ Nhật"]
dv_k = DataValidation(type="list", formula1="ds_kho", allow_blank=True, showErrorMessage=True,
                      errorTitle="Sai tên", error="Tên này không có trong danh sách KHO (sheet Danh sách).")
dv_b = DataValidation(type="list", formula1="ds_bx", allow_blank=True, showErrorMessage=True,
                      errorTitle="Sai tên", error="Tên này không có trong danh sách BỐC XẾP (sheet Danh sách).")
pc.add_data_validation(dv_k); pc.add_data_validation(dv_b)

# Lịch tháng: vị trí (để danh sách cần cắt tham chiếu)
L_D0 = 4; L_DL = L_D0 + NW * 7 - 1; L_TEN = L_DL + 1; L_S0 = L_DL + 2
L_K1 = 8; L_K2 = L_K1 + KHO_ROWS - 1; L_GB = L_K2 + 1; L_B1 = L_GB + 1; L_B2 = L_B1 + BX_ROWS - 1

for w in range(NW):
    h = r0(w)
    ten = "TUẦN CŨ" if w == 0 else f"TUẦN {w}"
    d1, d7 = f"$C${rdate(w)}", f"$I${rdate(w)}"
    merge(h, CA, h, CDL,
          f'="{ten}   ("&TEXT({d1},"dd/mm/yyyy")&"  -  "&TEXT({d7},"dd/mm/yyyy")&")"'
          f'&IF({d1}={NEXT_MON},"      ►  TUẦN KẾ",IF(AND(TODAY()>={d1},TODAY()<={d7}),"      ►  TUẦN NÀY",""))'
          + ('&"      (chỉ để xem, không tính vào tháng)"' if w == 0 else ""),
          bold=True, size=16, color="FFFFFF", bg="7F7F7F" if w == 0 else XANH_DAM, al=LEFT)
    pc.row_dimensions[h].height = 32
    merge(h + 1, CA, h + 2, CB, "CẦN CẮT NGHỈ", bold=True, size=FS, bg=NEN_TD, border=BOX)
    for d in range(7):
        c = CD0 + d
        bgd = "FFE699" if d == 6 else NEN_TD
        put(h + 1, c, THU[d], bold=True, size=FS - 1, bg=bgd, border=BOX)
        if w == 1 and d == 0:
            f = "=DATE($E$2,$C$2,1)-WEEKDAY(DATE($E$2,$C$2,1),3)"
        elif w == 0 and d == 0:
            f = f"=C{rdate(1)}-7"
        elif d == 0:
            f = f"=I{rdate(w - 1)}+1"
        else:
            f = f"={L(c - 1)}{rdate(w)}+1"
        put(h + 2, c, f, bold=True, size=FS - 1, bg=bgd, fmt="dd/mm", border=BOX)
    pc.row_dimensions[h + 1].height = 22
    pc.row_dimensions[h + 2].height = 22
    # tổ (cột A)
    merge(rk1(w), CA, rk2(w), CA, "KHO", bold=True, size=FS, color=CHU_KHO, bg=NEN_KHO_DAM, border=BOX,
          al=Alignment(horizontal="center", vertical="center", text_rotation=90))
    merge(rb1(w), CA, rb2(w), CA, "BỐC XẾP", bold=True, size=FS - 1, color=CHU_BX, bg=NEN_BX_DAM, border=BOX,
          al=Alignment(horizontal="center", vertical="center", text_rotation=90))
    # danh sách cần cắt (cột B)
    def lst(prev_c, this_c, r1, r2, names):
        return (f'="TUẦN TRƯỚC CHƯA NGHỈ:"&CHAR(10)&ChuaNghiCa({Q_LICH}!{prev_c}{r1}:{prev_c}{r2},'
                f'{Q_LICH}!{this_c}{r1}:{this_c}{r2},{Q_LICH}!$C${r1}:$C${r2})',
                f'="TUẦN NÀY CHƯA NGHỈ:"&CHAR(10)&ChuaXepNghi({Q_LICH}!{this_c}{r1}:{this_c}{r2},{Q_LICH}!$C${r1}:$C${r2})')
    kmid = rk1(w) + KHO_SLOT // 2 - 1
    bmid = rb1(w) + BX_SLOT // 2 - 1
    if w == 0:
        merge(rk1(w), CB, rk2(w), CB, "Tuần cũ: ghi lại ai đã nghỉ ở tuần cuối tháng trước, "
              "để Tuần 1 biết ai tuần trước chưa nghỉ.", size=11, italic=True, color="595959",
              bg=NEN_CU, al=LEFT, border=BOX)
        merge(rb1(w), CB, rb2(w), CB, None, bg=NEN_CU, border=BOX)
    else:
        pcol, tcol = L(L_S0 + w - 1), L(L_S0 + w)
        a, b = lst(pcol, tcol, L_K1, L_K2, None)
        merge(rk1(w), CB, kmid, CB, a, size=13, color="9C0006", bg=NEN_DO, al=LEFT_TOP, border=BOX)
        merge(kmid + 1, CB, rk2(w), CB, b, size=13, color="7F6000", bg=NEN_VANG, al=LEFT_TOP, border=BOX)
        a, b = lst(pcol, tcol, L_B1, L_B2, None)
        merge(rb1(w), CB, bmid, CB, a, size=13, color="9C0006", bg=NEN_DO, al=LEFT_TOP, border=BOX)
        merge(bmid + 1, CB, rb2(w), CB, b, size=13, color="7F6000", bg=NEN_VANG, al=LEFT_TOP, border=BOX)
    # ô tên
    for d in range(7):
        c = CD0 + d
        for r in range(rk1(w), rk2(w) + 1):
            put(r, c, None, bold=True, size=FS, color=CHU_KHO, bg=NEN_CU if w == 0 else (NEN_CN if d == 6 else None), border=BOX, al=SLOT_AL).protection = Protection(locked=False)
        for r in range(rb1(w), rb2(w) + 1):
            put(r, c, None, bold=True, size=FS, color=CHU_BX, bg=NEN_CU if w == 0 else (NEN_CN if d == 6 else None), border=BOX, al=SLOT_AL).protection = Protection(locked=False)
    for r in range(rk1(w), rb2(w) + 1):
        pc.row_dimensions[r].height = 21
    dv_k.add(f"{L(CD0)}{rk1(w)}:{L(CDL)}{rk2(w)}")
    dv_b.add(f"{L(CD0)}{rb1(w)}:{L(CDL)}{rb2(w)}")
    # đếm
    for r, lab, bg, fml in ((rsk(w), "Kho nghỉ", NEN_KHO, lambda c: f"=COUNTA({c}{rk1(w)}:{c}{rk2(w)})"),
                            (rsb(w), "Bốc Xếp nghỉ", NEN_BX, lambda c: f"=COUNTA({c}{rb1(w)}:{c}{rb2(w)})"),
                            (rst(w), "TỔNG NGHỈ TRONG NGÀY", "FFE699", lambda c: f"={c}{rsk(w)}+{c}{rsb(w)}")):
        merge(r, CA, r, CB, lab, bold=True, size=FS, bg=bg, al=RIGHT, border=BOX)
        for d in range(7):
            c = L(CD0 + d)
            put(r, CD0 + d, fml(c), bold=True, size=FS, bg=bg, border=BOX, fmt='0;-0;"-"')
        pc.row_dimensions[r].height = 22
    merge(rnote(w), CA, rnote(w), CB, "Ghi chú ngày", bold=True, size=FS - 2, al=RIGHT, border=BOX)
    for d in range(7):
        put(rnote(w), CD0 + d, None, size=10, color="C00000", al=CEN, border=BOX).protection = Protection(locked=False)
    pc.row_dimensions[rnote(w)].height = 40
    pc.row_dimensions[rnote(w) + 1].height = 14
    # khung đậm
    outline(pc, h, CA, rnote(w), CDL)
    outline(pc, h + 1, CD0, rnote(w), CDL)
    outline(pc, rk1(w), CA, rk2(w), CDL)
    outline(pc, rb1(w), CA, rb2(w), CDL)
    outline(pc, rsk(w), CA, rst(w), CDL)
    # tô màu tự động
    pc.conditional_formatting.add(f"{L(CD0)}{rk1(w)}:{L(CDL)}{rb2(w)}", FormulaRule(
        formula=[f'AND({L(CD0)}{rk1(w)}<>"",COUNTIF({L(CD0)}${rk1(w)}:{L(CD0)}${rb2(w)},{L(CD0)}{rk1(w)})>1)'],
        stopIfTrue=True, **dxf("FF5B5B", "FFFFFF", True)))
    pc.conditional_formatting.add(f"{L(CD0)}{h + 1}:{L(CDL)}{h + 2}", FormulaRule(
        formula=[f"{L(CD0)}${rdate(w)}=TODAY()"], stopIfTrue=True, **dxf("F4B183", "000000", True)))
    pc.conditional_formatting.add(f"{L(CD0)}{h + 2}:{L(CDL)}{h + 2}", FormulaRule(
        formula=[f"MONTH({L(CD0)}{rdate(w)})<>$C$2"], **dxf(None, "A6A6A6")))
    pc.conditional_formatting.add(f"A{h}:{L(CDL)}{h}", FormulaRule(
        formula=[f"$C${rdate(w)}={NEXT_MON}"], **dxf("C55A11", "FFFFFF", True)))
    if w >= 1:
        pc.row_breaks.append(Break(id=rnote(w) + 1))

LAST_PC = rnote(NW - 1)
pc.freeze_panes = "A6"
# mở file là thấy tuần kế
nm = TODAY - datetime.timedelta(days=TODAY.weekday()) + datetime.timedelta(days=7)
first = datetime.date(NAM, THANG, 1); w1 = first - datetime.timedelta(days=first.weekday())
k = (nm - (w1 - datetime.timedelta(days=7))).days // 7
k = min(max(k, 0), NW - 1)
pc.sheet_view.pane.topLeftCell = f"A{r0(k)}"
pc.sheet_view.selection[-1].activeCell = f"C{rk1(k)}"
pc.sheet_view.selection[-1].sqref = f"C{rk1(k)}"
pc.page_setup.orientation = "landscape"
pc.page_setup.paperSize = pc.PAPERSIZE_A4
pc.page_setup.scale = 76                  # mỗi tuần vừa 1 trang A4 ngang
pc.print_options.horizontalCentered = True
pc.page_margins.top = pc.page_margins.bottom = 0.4
pc.page_margins.left = pc.page_margins.right = 0.4
pc.print_area = f"A1:{L(CDL)}{LAST_PC}"
pc.oddFooter.center.text = "Trang &P/&N"

# ================= SHEET LỊCH NGHỈ CA (tháng, tự tính) =================
ws = wb.create_sheet(S_LICH, 1)
put, merge = make_put(ws)
ws.sheet_view.showGridLines = False
ws.sheet_view.zoomScale = 85
D0, DL, S0 = L_D0, L_DL, L_S0
C_TONG, C_DM, C_CON, C_GC = S0 + 7, S0 + 8, S0 + 9, S0 + 10
LASTC = C_GC
R_WEEK, R_THU, R_NGAY = 4, 5, 6
R_SUMK = L_B2 + 2; R_SUMB, R_SUMT, R_NOTE = R_SUMK + 1, R_SUMK + 2, R_SUMK + 3
def wcol(w, d=0): return D0 + w * 7 + d

ws.column_dimensions["A"].width = 5; ws.column_dimensions["B"].width = 24; ws.column_dimensions["C"].width = 9
for c in range(D0, DL + 1): ws.column_dimensions[L(c)].width = 3.9
ws.column_dimensions[L(L_TEN)].width = 9
for c in range(S0, S0 + 7): ws.column_dimensions[L(c)].width = 7.6
ws.column_dimensions[L(C_TONG)].width = 8; ws.column_dimensions[L(C_DM)].width = 7.5
ws.column_dimensions[L(C_CON)].width = 11; ws.column_dimensions[L(C_GC)].width = 40

merge(1, 1, 1, LASTC, f'="LỊCH NGHỈ CA THÁNG "&{Q_PCT}!$C$2&"/"&{Q_PCT}!$E$2&"  -  KHO & BỐC XẾP  (tự tính từ sheet Phân công tuần, không gõ vào đây)"',
      bold=True, size=16, color=XANH_DAM)
ws.row_dimensions[1].height = 30
legend = [(2, wcol(0), "x", "C6EFCE", "006100", "Nghỉ ca"),
          (2, wcol(1, 4), "-", "D9D9D9", "7F7F7F", "Tuần đó không làm ở tổ này"),
          (2, wcol(3, 1), "", "FFC7CE", "9C0006", "2 tuần liền chưa nghỉ"),
          (3, wcol(0), "", "FFEB9C", "9C5700", "Tuần này chưa nghỉ"),
          (3, wcol(1, 4), "", "F4B183", "000000", "Cột hôm nay"),
          (3, wcol(3, 1), "", NEN_CU, "000000", "Tuần cũ: chỉ xem, không tính")]
for r, c, sym, bg, fc, txt in legend:
    put(r, c, sym, bold=True, color=fc, bg=bg, border=BOX)
    merge(r, c + 1, r, c + 9, txt, size=9, al=LEFT)
merge(R_WEEK, 1, R_NGAY, 1, "STT", bold=True, bg=NEN_TD)
merge(R_WEEK, 2, R_NGAY, 2, "Họ và tên", bold=True, bg=NEN_TD)
merge(R_WEEK, 3, R_NGAY, 3, "Viết tắt", bold=True, bg=NEN_TD)
THU2 = ["T2", "T3", "T4", "T5", "T6", "T7", "CN"]
for w in range(NW):
    c1, c7 = wcol(w), wcol(w, 6)
    ten = "TUẦN CŨ" if w == 0 else f"TUẦN {w}"
    merge(R_WEEK, c1, R_WEEK, c7, f'="{ten} ("&TEXT({L(c1)}{R_NGAY},"dd/mm")&" - "&TEXT({L(c7)}{R_NGAY},"dd/mm")&")"',
          bold=True, size=9, bg=NEN_CU if w == 0 else NEN_TD)
    for d in range(7):
        c = wcol(w, d)
        bgd = NEN_CU if w == 0 else ("FFE699" if d == 6 else NEN_TD)
        put(R_THU, c, THU2[d], bold=True, size=9, bg=bgd)
        put(R_NGAY, c, f"={Q_PCT}!{L(CD0 + d)}{rdate(w)}", bold=True, size=9, fmt="dd", bg=bgd)
merge(R_WEEK, L_TEN, R_NGAY, L_TEN, "Tên", bold=True, size=9, bg=NEN_TD)
merge(R_WEEK, S0, R_WEEK, S0 + 6, "SỐ CA NGHỈ THEO TUẦN", bold=True, size=9, bg=NEN_TD)
for w in range(NW):
    merge(R_THU, S0 + w, R_NGAY, S0 + w, "Tuần cũ" if w == 0 else f"Tuần {w}", bold=True, size=9, bg=NEN_CU if w == 0 else NEN_TD)
merge(R_WEEK, C_TONG, R_NGAY, C_TONG, "Tổng ca nghỉ", bold=True, size=9, bg=NEN_TD)
merge(R_WEEK, C_DM, R_NGAY, C_DM, "Số ca tháng", bold=True, size=9, bg=NEN_TD)
merge(R_WEEK, C_CON, R_NGAY, C_CON, "Còn lại\n(-) Phép, (+) Nợ", bold=True, size=9, bg=NEN_TD)
merge(R_WEEK, C_GC, R_NGAY, C_GC, "Ghi chú", bold=True, size=9, bg=NEN_TD)
ws.row_dimensions[R_WEEK].height = 22

def group_row(r, text, bg):
    merge(r, 1, r, 3, text, bold=True, color=XANH_DAM, bg=bg, al=LEFT)
    for c in range(D0, LASTC + 1): ws.cell(r, c).fill = fill(bg)
    ws.row_dimensions[r].height = 18
group_row(7, "  KHO", NEN_KHO_DAM)
group_row(L_GB, "  BỐC XẾP", NEN_BX_DAM)
ALL_R = f"$C${L_K1}:$C${L_B2}"
DAYS_R = f"${L(wcol(1))}${L_K1}:${L(DL)}${L_B2}"

def lich_rows(r1, nrows, ds1, slot_rows):
    for i in range(nrows):
        r, dr = r1 + i, ds1 + i
        put(r, 1, f'=IF($C{r}="","",{i + 1})')
        put(r, 2, f'=IF({Q_DS}!$B{dr}="","",{Q_DS}!$B{dr})', al=LEFT)
        put(r, 3, f'=IF({Q_DS}!$C{dr}="","",{Q_DS}!$C{dr})', bold=True)
        tu, den = f"{Q_DS}!$D{dr}", f"{Q_DS}!$E{dr}"
        for w in range(NW):
            ra, rb = slot_rows(w)
            out = f'OR(AND({tu}<>"",{w}<{tu}),AND({den}<>"",{w}>{den}))'
            for d in range(7):
                c = wcol(w, d)
                pcol = L(CD0 + d)
                put(r, c, f'=IF($C{r}="","",IF(COUNTIF({Q_PCT}!${pcol}${ra}:${pcol}${rb},$C{r})>0,"x",IF({out},"-","")))',
                    bold=True, bg=NEN_CU if w == 0 else (NEN_CN if d == 6 else None))
            rg = f"{L(wcol(w))}{r}:{L(wcol(w, 6))}{r}"
            put(r, S0 + w, f'=IF($C{r}="","",IF(COUNTIF({rg},"-")=7,"–",IF(COUNTIF({rg},"x")=0,"",COUNTIF({rg},"x"))))',
                bold=True, bg=NEN_CU if w == 0 else None)
        put(r, L_TEN, f'=IF($C{r}="","",$C{r})', bold=True, bg="F2F2F2")
        put(r, C_TONG, f'=IF($C{r}="","",SUMPRODUCT(({ALL_R}=$C{r})*({DAYS_R}="x")))', bold=True, bg="F2F2F2")
        put(r, C_DM, f'=IF($C{r}="","",{Q_PCT}!$H$2)')
        put(r, C_CON, f'=IF($C{r}="","",{L(C_DM)}{r}-{L(C_TONG)}{r})', bold=True)
        put(r, C_GC, f'=IF({Q_DS}!$F{dr}="","",{Q_DS}!$F{dr})', size=9, al=LEFT)
        ws.row_dimensions[r].height = 17
lich_rows(L_K1, KHO_ROWS, DS_K1, lambda w: (rk1(w), rk2(w)))
lich_rows(L_B1, BX_ROWS, DS_B1, lambda w: (rb1(w), rb2(w)))

def sum_row(r, label, f, bg):
    merge(r, 1, r, 3, label, bold=True, bg=bg, al=RIGHT)
    for w in range(NW):
        for d in range(7):
            c = wcol(w, d)
            put(r, c, f(L(c)), bold=True, size=9, bg=bg, fmt='0;-0;""')
        put(r, S0 + w, f"=SUM({L(wcol(w))}{r}:{L(wcol(w, 6))}{r})", bold=True, bg=bg, fmt='0;-0;""')
    put(r, C_TONG, f"=SUM({L(S0 + 1)}{r}:{L(S0 + 6)}{r})", bold=True, bg=bg, fmt='0;-0;""')
    for c in (C_DM, C_CON, C_GC, L_TEN): put(r, c, None, bg=bg)
    ws.row_dimensions[r].height = 18
sum_row(R_SUMK, "Kho nghỉ:", lambda c: f'=COUNTIF({c}{L_K1}:{c}{L_K2},"x")', "DEEAF6")
sum_row(R_SUMB, "Bốc Xếp nghỉ:", lambda c: f'=COUNTIF({c}{L_B1}:{c}{L_B2},"x")', "FBE5D6")
sum_row(R_SUMT, "TỔNG NGHỈ TRONG NGÀY:", lambda c: f"={c}{R_SUMK}+{c}{R_SUMB}", "FFE699")
merge(R_NOTE, 1, R_NOTE, 3, "Ghi chú ngày:", bold=True, al=RIGHT)
for w in range(NW):
    for d in range(7):
        src = f"{Q_PCT}!{L(CD0 + d)}{rnote(w)}"
        put(R_NOTE, wcol(w, d), f'=IF({src}="","",{src})', size=8, color="C00000",
            al=Alignment(horizontal="center", vertical="bottom", text_rotation=90, wrap_text=True))
ws.row_dimensions[R_NOTE].height = 95
ws.row_dimensions[L_B2 + 1].height = 6

for r in range(R_WEEK, R_SUMT + 1):
    for c in range(1, LASTC + 1): ws.cell(r, c).border = BOX
for c in range(D0, DL + 1): ws.cell(R_NOTE, c).border = BOX
for c in range(1, 4): ws.cell(R_NOTE, c).border = BOX
for c in [wcol(w) for w in range(NW)] + [L_TEN, S0, C_TONG]:
    outline(ws, R_WEEK, c, R_SUMT, c) if False else None
    for r in range(R_WEEK, R_NOTE + 1 if c <= DL else R_SUMT + 1):
        cell = ws.cell(r, c); b = cell.border
        cell.border = Border(left=med, right=b.right, top=b.top, bottom=b.bottom)
outline(ws, R_WEEK, 1, R_SUMT, LASTC)
outline(ws, R_SUMK, 1, R_SUMT, LASTC)
outline(ws, 7, 1, L_K2, LASTC)
outline(ws, R_NOTE, 1, R_NOTE, DL)

for r1, r2 in ((L_K1, L_K2), (L_B1, L_B2)):
    rng = f"{L(D0)}{r1}:{L(DL)}{r2}"; tl = f"{L(D0)}{r1}"
    ws.conditional_formatting.add(rng, FormulaRule(formula=[f'{tl}="-"'], stopIfTrue=True, **dxf("D9D9D9", "7F7F7F")))
    ws.conditional_formatting.add(rng, FormulaRule(formula=[f'{tl}="x"'], stopIfTrue=True, **dxf("C6EFCE", "006100", True)))
    ws.conditional_formatting.add(rng, FormulaRule(formula=[f'AND($C{r1}<>"",{L(D0)}${R_NGAY}=TODAY())'], **dxf("FBE2D5")))
    srng = f"{L(S0 + 1)}{r1}:{L(S0 + 6)}{r2}"
    a, p = f"{L(S0 + 1)}{r1}", f"{L(S0)}{r1}"
    start = f"INDEX(${L(D0)}${R_NGAY}:${L(DL)}${R_NGAY},1,(COLUMN({a})-COLUMN(${L(S0)}{r1}))*7+1)"
    ws.conditional_formatting.add(srng, FormulaRule(formula=[f'AND($C{r1}<>"",{a}="",{p}="",{start}<=TODAY())'], stopIfTrue=True, **dxf("FFC7CE", "9C0006")))
    ws.conditional_formatting.add(srng, FormulaRule(formula=[f'AND($C{r1}<>"",{a}="",{start}<=TODAY())'], **dxf("FFEB9C", "9C5700")))
    c0 = f"{L(C_CON)}{r1}"; cr = f"{c0}:{L(C_CON)}{r2}"
    ws.conditional_formatting.add(cr, FormulaRule(formula=[f'AND({c0}<>"",{c0}<0)'], stopIfTrue=True, **dxf("FFC7CE", "9C0006", True)))
    ws.conditional_formatting.add(cr, FormulaRule(formula=[f'AND({c0}<>"",{c0}>0)'], **dxf("E2EFDA", "375623", True)))
    t0 = f"{L(C_TONG)}{r1}"
    ws.conditional_formatting.add(f"{t0}:{L(C_TONG)}{r2}", FormulaRule(formula=[f'AND({t0}<>"",{t0}>{L(C_DM)}{r1})'], **dxf(None, "C00000", True)))
ws.conditional_formatting.add(f"{L(D0)}{R_THU}:{L(DL)}{R_NGAY}",
    FormulaRule(formula=[f"{L(D0)}${R_NGAY}=TODAY()"], stopIfTrue=True, **dxf("F4B183", "000000", True)))
ws.conditional_formatting.add(f"{L(wcol(1))}{R_THU}:{L(DL)}{R_NGAY}",
    FormulaRule(formula=[f"MONTH({L(wcol(1))}${R_NGAY})<>{Q_PCT}!$C$2"], **dxf(None, "A6A6A6")))
ws.freeze_panes = ws.cell(7, D0)
ws.page_setup.orientation = "landscape"; ws.page_setup.paperSize = ws.PAPERSIZE_A4
ws.page_setup.fitToWidth = 1; ws.page_setup.fitToHeight = 0
ws.sheet_properties.pageSetUpPr.fitToPage = True
ws.print_options.horizontalCentered = True
ws.page_margins.left = ws.page_margins.right = 0.3
ws.print_area = f"A1:{L(LASTC)}{R_NOTE}"
ws.print_title_rows = f"{R_WEEK}:{R_NGAY}"
ws.oddFooter.center.text = "Trang &P/&N"
ws.protection.set_password(MATKHAU)               # khóa toàn bộ, chỉ xem
ws.protection.sheet = True
ws.protection.objects = True
ws.protection.formatColumns = False
ws.protection.formatRows = False

# ================= SHEET TỔNG HỢP (chữ to, Kho và Bốc Xếp cạnh nhau) =================
S_TH = "Tổng hợp"; Q_TH = f"'{S_TH}'"
th = wb.create_sheet(S_TH, 1)
put, merge = make_put(th)
th.sheet_view.showGridLines = False
th.sheet_view.zoomScale = 100
TFS = 14
TH_R1 = 7                                   # dòng người đầu tiên
TH_N = max(KHO_ROWS, BX_ROWS)
TH_RT = TH_R1 + TH_N                        # dòng tổng
TH_CK, TH_CB = 2, 14                        # cột Tên của Kho / Bốc Xếp (B, N)
th.column_dimensions["A"].width = 2
th.column_dimensions["M"].width = 3
for c0 in (TH_CK, TH_CB):
    th.column_dimensions[L(c0)].width = 12
    for i in range(1, 8): th.column_dimensions[L(c0 + i)].width = 7.4
    th.column_dimensions[L(c0 + 8)].width = 8.5
    th.column_dimensions[L(c0 + 9)].width = 7.4
    th.column_dimensions[L(c0 + 10)].width = 10.5
LASTTH = TH_CB + 10
merge(1, 1, 1, LASTTH, f'="TỔNG HỢP CA NGHỈ THÁNG "&{Q_PCT}!$C$2&"/"&{Q_PCT}!$E$2&"  -  KHO & BỐC XẾP"',
      bold=True, size=20, color=XANH_DAM)
th.row_dimensions[1].height = 34
merge(2, TH_CK, 2, TH_CK + 4, f'=HYPERLINK("#{Q_PCT}!A1","«  Về sheet Phân công tuần")', bold=True, size=12, color="0563C1", al=LEFT)
merge(2, TH_CK + 5, 2, LASTTH, "Đỏ = 2 tuần liền chưa nghỉ   |   Vàng = tuần này chưa nghỉ   |   Cột cam = tuần kế (đang cắt lịch)   |   – = không làm ở tổ này",
      size=10, italic=True, color="595959", al=Alignment(horizontal="right", vertical="center"))
th.row_dimensions[2].height = 22
th.row_dimensions[3].height = 6
ten_tuan = ["Tuần cũ"] + [f"Tuần {w}" for w in range(1, 7)]
for c0, team, bgd, chu, r_l1, n_rows in ((TH_CK, "KHO", NEN_KHO_DAM, CHU_KHO, L_K1, KHO_ROWS),
                                         (TH_CB, "BỐC XẾP", NEN_BX_DAM, CHU_BX, L_B1, BX_ROWS)):
    merge(4, c0, 4, c0 + 10, team, bold=True, size=16, color=chu, bg=bgd, border=BOX)
    th.row_dimensions[4].height = 28
    merge(5, c0, 6, c0, "Tên", bold=True, size=TFS - 2, bg=NEN_TD, border=BOX)
    for w in range(NW):
        c = c0 + 1 + w
        put(5, c, ten_tuan[w], bold=True, size=TFS - 3, bg=NEN_CU if w == 0 else NEN_TD, border=BOX)
        put(6, c, f"={Q_PCT}!$C${rdate(w)}", bold=True, size=TFS - 4, fmt="dd/mm", bg=NEN_CU if w == 0 else NEN_TD, border=BOX)
    merge(5, c0 + 8, 6, c0 + 8, "Tổng ca nghỉ", bold=True, size=TFS - 4, bg=NEN_TD, border=BOX)
    merge(5, c0 + 9, 6, c0 + 9, "Số ca tháng", bold=True, size=TFS - 4, bg=NEN_TD, border=BOX)
    merge(5, c0 + 10, 6, c0 + 10, "Còn lại\n(-) Phép (+) Nợ", bold=True, size=TFS - 5, bg=NEN_TD, border=BOX)
    for i in range(TH_N):
        r = TH_R1 + i
        if i < n_rows:
            lr = r_l1 + i
            put(r, c0, f"={Q_LICH}!$C{lr}", bold=True, size=TFS, color=chu, al=LEFT, border=BOX)
            for w in range(NW):
                put(r, c0 + 1 + w, f"={Q_LICH}!{L(L_S0 + w)}{lr}", bold=True, size=TFS, bg=NEN_CU if w == 0 else None, border=BOX)
            put(r, c0 + 8, f"={Q_LICH}!{L(C_TONG)}{lr}", bold=True, size=TFS, bg="F2F2F2", border=BOX)
            put(r, c0 + 9, f"={Q_LICH}!{L(C_DM)}{lr}", size=TFS, border=BOX)
            put(r, c0 + 10, f"={Q_LICH}!{L(C_CON)}{lr}", bold=True, size=TFS, border=BOX)
        else:
            for c in range(c0, c0 + 11): put(r, c, None)
    rl = TH_R1 + n_rows - 1
    merge(TH_RT, c0, TH_RT, c0, "Tổng", bold=True, size=TFS, bg="FFE699", border=BOX)
    for kk in range(1, 9):
        c = c0 + kk
        fml = f"=SUM({L(c0 + 2)}{TH_RT}:{L(c0 + 7)}{TH_RT})" if kk == 8 else f"=SUM({L(c)}{TH_R1}:{L(c)}{rl})"
        put(TH_RT, c, fml, bold=True, size=TFS, bg="FFE699", border=BOX, fmt='0;-0;"-"')
    put(TH_RT, c0 + 9, None, bg="FFE699", border=BOX); put(TH_RT, c0 + 10, None, bg="FFE699", border=BOX)
    outline(th, 4, c0, TH_RT, c0 + 10)
    outline(th, 5, c0, 6, c0 + 10)
    outline(th, TH_RT, c0, TH_RT, c0 + 10)
    for c in (c0 + 1, c0 + 8):
        for r in range(5, TH_RT + 1):
            cell = th.cell(r, c); b = cell.border
            cell.border = Border(left=med, right=b.right, top=b.top, bottom=b.bottom)
    # tô màu tự động
    nm = f"${L(c0)}{TH_R1}"
    srng = f"{L(c0 + 2)}{TH_R1}:{L(c0 + 7)}{TH_R1 + n_rows - 1}"
    a, p = f"{L(c0 + 2)}{TH_R1}", f"{L(c0 + 1)}{TH_R1}"
    st = f"{L(c0 + 2)}$6"
    th.conditional_formatting.add(srng, FormulaRule(formula=[f'AND({nm}<>"",{a}="",{p}="",{st}<=TODAY())'], stopIfTrue=True, **dxf("FFC7CE", "9C0006")))
    th.conditional_formatting.add(srng, FormulaRule(formula=[f'AND({nm}<>"",{a}="",{st}<=TODAY())'], stopIfTrue=True, **dxf("FFEB9C", "9C5700")))
    th.conditional_formatting.add(srng, FormulaRule(formula=[f'AND({nm}<>"",{st}={NEXT_MON})'], **dxf("FCE4D6")))
    th.conditional_formatting.add(f"{L(c0 + 1)}5:{L(c0 + 7)}6", FormulaRule(formula=[f'{L(c0 + 1)}$6={NEXT_MON}'], **dxf("F4B183", "000000", True)))
    cr = f"{L(c0 + 10)}{TH_R1}:{L(c0 + 10)}{TH_R1 + n_rows - 1}"; c1 = f"{L(c0 + 10)}{TH_R1}"
    th.conditional_formatting.add(cr, FormulaRule(formula=[f'AND({c1}<>"",{c1}<0)'], stopIfTrue=True, **dxf("FFC7CE", "9C0006", True)))
    th.conditional_formatting.add(cr, FormulaRule(formula=[f'AND({c1}<>"",{c1}>0)'], **dxf("E2EFDA", "375623", True)))
    t1 = f"{L(c0 + 8)}{TH_R1}"
    th.conditional_formatting.add(f"{t1}:{L(c0 + 8)}{TH_R1 + n_rows - 1}", FormulaRule(formula=[f'AND({t1}<>"",{t1}>{L(c0 + 9)}{TH_R1})'], **dxf(None, "C00000", True)))
for i in range(TH_N):
    th.row_dimensions[TH_R1 + i].height = 23
    if i >= len(kho_p) and i >= len(bx_p):
        th.row_dimensions[TH_R1 + i].hidden = True
th.row_dimensions[TH_RT].height = 26
th.row_dimensions[5].height = 32; th.row_dimensions[6].height = 18
th.freeze_panes = f"A{TH_R1}"
th.page_setup.orientation = "landscape"; th.page_setup.paperSize = th.PAPERSIZE_A4
th.page_setup.fitToWidth = 1; th.page_setup.fitToHeight = 1
th.sheet_properties.pageSetUpPr.fitToPage = True
th.print_options.horizontalCentered = True
th.print_area = f"A1:{L(LASTTH)}{TH_RT}"
th.protection.set_password(MATKHAU)
th.protection.sheet = True
th.protection.objects = True
th.protection.formatColumns = False
th.protection.formatRows = False
th.sheet_properties.codeName = "shTongHop"
th.sheet_properties.tabColor = "C55A11"

# ================= CHUYỂN DỮ LIỆU CŨ =================
OLD = {"Kho": [5, 16, 27, 38, 49, 60, 71], "Bốc Xếp": [5, 17, 29, 40, 52, 64, 76]}
names = {"Kho": {vt for _, vt in kho_p}, "Bốc Xếp": {vt for _, vt in bx_p}}
log = []
for sh, starts in OLD.items():
    src = wb[sh]
    for w, rs in enumerate(starts):
        for d in range(7):
            vals = []
            for rr in range(rs, rs + 7):
                v = src.cell(rr, 4 + d).value
                if v is None or str(v).strip() == "" or str(v).startswith("="): continue
                vt = str(v).strip()
                if vt not in names[sh]:
                    log.append(f"KHONG KHOP {sh} {src.cell(rr, 4 + d).coordinate} {vt}"); continue
                if vt in vals: log.append(f"TRUNG {sh} {src.cell(rr, 4 + d).coordinate} {vt}")
                vals.append(vt)
            r1, r2 = (rk1(w), rk2(w)) if sh == "Kho" else (rb1(w), rb2(w))
            if len(vals) > r2 - r1 + 1: raise SystemExit(f"Qua so o: {sh} tuan {w} ngay {d}")
            for i, vt in enumerate(vals):
                pc.cell(r1 + i, CD0 + d).value = vt
base = datetime.date(NAM, THANG, 1); base = base - datetime.timedelta(days=base.weekday())
def note_at(day, mon, txt):
    dd = (datetime.date(NAM, mon, day) - base).days + 7      # tính từ thứ 2 tuần cũ
    w, d = divmod(dd, 7)
    pc.cell(rnote(w), CD0 + d).value = txt
note_at(17, 11, "Phúc 3 17 sớm 18 trễ")
note_at(28, 11, "28 29 KIỂM KÊ")

# ================= HOÀN TẤT =================
for sh in (pc, ds):
    sh.protection.set_password(MATKHAU)
    sh.protection.sheet = True
    sh.protection.objects = False          # cho thêm Note (ghi chú)
    sh.protection.formatCells = False      # cho tô màu, gạch chữ
    sh.protection.formatColumns = False
    sh.protection.formatRows = False
pc.sheet_properties.codeName = "shPhanCong"
ws.sheet_properties.codeName = "shLich"
ds.sheet_properties.codeName = "shDanhSach"
for i in range(len(kho_p), KHO_ROWS): ws.row_dimensions[L_K1 + i].hidden = True
for i in range(len(bx_p), BX_ROWS): ws.row_dimensions[L_B1 + i].hidden = True
wb["Kho"].sheet_state = "hidden"; wb["Bốc Xếp"].sheet_state = "hidden"
order = [S_PCT, S_TH, S_LICH, S_DS, "Kho", "Bốc Xếp"]
wb._sheets = [wb[n] for n in order]
wb.active = 0
for s in wb.worksheets: s.sheet_view.tabSelected = (s.title == S_PCT)
pc.sheet_properties.tabColor = "1F3864"; ws.sheet_properties.tabColor = "70AD47"; ds.sheet_properties.tabColor = "ED7D31"
wb.calculation = CalcProperties(fullCalcOnLoad=True)
wb.save(DST)
import json
json.dump(dict(TOP=TOP, BLOCK=BLOCK, KHO_SLOT=KHO_SLOT, BX_SLOT=BX_SLOT, NW=NW, DS_K1=DS_K1, DS_K2=DS_K2,
               DS_B1=DS_B1, DS_B2=DS_B2, L_K1=L_K1, L_K2=L_K2, L_B1=L_B1, L_B2=L_B2, R_SUMK=R_SUMK,
               S0=L_S0, L_TEN=L_TEN, R_SUMT=R_SUMT, C_TONG=C_TONG, C_CON=C_CON, TH_R1=TH_R1, TH_N=TH_N, TH_CK=TH_CK, TH_CB=TH_CB, NKHO=len(kho_p), NBX=len(bx_p)),
          open(DST + ".layout.json", "w"))
print("\n".join(log) or "Chuyen du lieu: khong co canh bao")
print(f"PCT block={BLOCK}, tuan ke k={k} dong {r0(k)}, Lich K {L_K1}-{L_K2} B {L_B1}-{L_B2}, sum {R_SUMK}")
