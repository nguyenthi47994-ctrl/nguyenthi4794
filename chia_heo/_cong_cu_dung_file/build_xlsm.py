# -*- coding: utf-8 -*-
import pickle, re, datetime, sys, os, zipfile, shutil
import xlsxwriter
from xlsxwriter.utility import xl_rowcol_to_cell, xl_col_to_name

SRC = '/tmp/claude-0/-home-user-nguyenthi4794/de6ec040-d56e-5393-8eee-8707435d8626/scratchpad/x/cells.pkl'
OUT = sys.argv[1]
BIN = sys.argv[2]
VER = 'v1.5'
d = pickle.load(open(SRC, 'rb'))

# ------------------------------------------------------------------ dữ liệu gốc
def col_items(name, col):
    out = {}
    for k, (f, v, nf) in d[name].items():
        m = re.fullmatch(col + r'(\d+)', k)
        if m: out[int(m.group(1))] = f
    return out

# ------------------------------------------------------------------ workbook
wb = xlsxwriter.Workbook(OUT, {'default_date_format': 'dd/mm/yyyy', 'strings_to_numbers': False, 'strings_to_formulas': False})
wb.add_vba_project(BIN)
wb.set_vba_name('ThisWorkbook')
wb.set_calc_mode('auto')
wb.set_properties({'title': 'Chia heo - Tổ Tươi Sống', 'subject': 'File chia heo ' + VER, 'comments': 'Phiên bản ' + VER})

FONT = 'Calibri'
NAVY = '#1F3864'; BLUE = '#2F5597'; LBLUE = '#BDD7EE'; ZEBRA = '#F3F7FC'; GREY = '#EEF2F7'
BORDER = '#A6A6A6'; YEL = '#FFF2CC'; RED = '#C00000'; LRED = '#FDE9E7'; GREEN = '#375623'; LGREEN = '#E2F0D9'; AMBER = '#9C5700'; LAMBER = '#FFEB9C'
_fc = {}
def fmt(**kw):
    base = {'font_name': FONT, 'font_size': 12, 'valign': 'vcenter'}
    base.update(kw)
    key = tuple(sorted(base.items()))
    if key not in _fc: _fc[key] = wb.add_format(base)
    return _fc[key]

f_title = fmt(bold=True, font_size=16, font_color='#FFFFFF', bg_color=NAVY, align='left', indent=1)
f_title_c = fmt(bold=True, font_size=16, font_color='#FFFFFF', bg_color=NAVY, align='center')
f_band = fmt(bg_color=GREY)
f_info = fmt(bold=True, font_size=12, bg_color=GREY, align='left', indent=1)
f_date = fmt(bold=True, font_size=13, bg_color=YEL, align='center', border=1, border_color=BORDER, num_format='dd/mm/yyyy')
f_date_in = fmt(bold=True, font_size=13, bg_color=YEL, align='center', border=1, border_color=BORDER, num_format='dd/mm/yyyy', locked=False)
f_hdr = fmt(bold=True, font_size=12, bg_color=LBLUE, align='center', border=1, border_color=BORDER, text_wrap=True)
f_hdr_date = fmt(bold=True, font_size=12, bg_color=LBLUE, align='center', border=1, border_color=BORDER, num_format='dd/mm/yyyy')
f_hdr_l = fmt(bold=True, font_size=12, bg_color=LBLUE, align='left', indent=1, border=1, border_color=BORDER)
def cellf(z, **kw):
    b = dict(border=1, border_color=BORDER)
    if z: b['bg_color'] = ZEBRA
    b.update(kw); return fmt(**b)
f_code = lambda z: cellf(z, align='center', num_format='@')
f_name = lambda z: cellf(z, align='left', indent=1)
f_num = lambda z: cellf(z, align='center', bold=True, font_size=14)
f_txt_c = lambda z: cellf(z, align='center')
f_help_hdr = fmt(bold=True, font_size=10, font_color='#FFFFFF', bg_color='#7F7F7F', align='center', text_wrap=True, border=1, border_color=BORDER)
f_help_note = fmt(italic=True, font_size=9, font_color='#595959', bg_color='#F2F2F2', align='left', indent=1, text_wrap=True)

def help_fmt(z, nf='General', **kw):
    b = dict(font_size=10, font_color='#595959', align='center', border=1, border_color='#D9D9D9', num_format=nf)
    if z: b['bg_color'] = '#F7F7F7'
    b.update(kw); return fmt(**b)

# ------------------------------------------------------------------ các sheet (thứ tự hiển thị) + tên mã VBA
S = {}
order = [('KT', 'KIỂM TRA', 'Sheet8', '#7030A0'),
         ('TINH', 'PHƠI HEO TỈNH', 'Sheet7', '#5B9BD5'),
         ('TP_PHOI', 'PHƠI HEO THÀNH PHỐ', 'Sheet2', '#5B9BD5'),
         ('MT', 'Miền Tây', 'Sheet3', '#FFC000'),
         ('Q21', 'Quận 21', 'Sheet4', '#ED7D31'),
         ('TP', 'Thành Phố', 'Sheet1', '#00B050'),
         ('FAST', 'FAST', 'Sheet6', '#7F7F7F'),
         ('FORM', 'FORM', 'Sheet5', '#BFBFBF')]
for key, name, vba, color in order:
    ws = wb.add_worksheet(name)
    ws.set_vba_name(vba); ws.set_tab_color(color)
    S[key] = ws

NM = {'KT': 'KIỂM TRA', 'TINH': 'PHƠI HEO TỈNH', 'TP_PHOI': 'PHƠI HEO THÀNH PHỐ', 'MT': 'Miền Tây', 'Q21': 'Quận 21', 'TP': 'Thành Phố', 'FAST': 'FAST', 'FORM': 'FORM'}
def q(k): return "'%s'" % NM[k]

BTN_FONT_FIX = []   # (sheet index, macro) ghi nhớ

import json
BTN_MAP = {}
BTN_COLORS = {'NapDuLieuChonSheet': '#2E7D32', 'NapDuLieuCopyPasteA1': '#2E7D32',
              'XoaSachToanBoDuLieu': '#C0392B', 'XoaSachToanBoNoidungVaDinhDang': '#C0392B',
              'MoSheetKiemTra': '#2F5597', 'XemTruocIn': '#5B6B7B',
              'XuatPhieuHTMLInTrinhDuyet': '#D35400', 'InPhoiThanhPhoHTML_ChuyenNghiep': '#D35400'}
def add_button(ws, cell, macro, caption, w=240, h=30, dx=0, dy=0):
    """Nút dạng khối màu (hình chữ nhật), gán macro sau khi ghi file (xem package.py)."""
    BTN_MAP[caption] = macro
    ws.insert_textbox(cell, caption, {'width': w, 'height': h, 'x_offset': dx, 'y_offset': dy,
                                      'font': {'name': 'Calibri', 'size': 12, 'bold': True, 'color': '#FFFFFF'},
                                      'align': {'vertical': 'middle', 'horizontal': 'center'},
                                      'fill': {'color': BTN_COLORS[macro]}, 'line': {'color': '#FFFFFF', 'width': 1.0},
                                      'object_position': 3, 'description': caption})

HE_SO_KHUC_CELL = None

# ================================================================== PHƠI HEO TỈNH / THÀNH PHỐ
def build_phoi(ws, key, srcname, rows_max=1500):
    cells = d[srcname]
    ws.hide_gridlines(2)
    ws.set_default_row(20)
    ws.set_column('A:A', 16, fmt(align='center', num_format='dd/mm/yyyy'))
    ws.set_column('B:B', 50, fmt(align='left', num_format='dd/mm/yyyy'))
    ws.set_column('C:C', 17, fmt(align='center'))
    ws.set_column('D:D', 20, fmt(align='center'))
    ws.set_column('E:E', 14, fmt(align='center'))
    for k, (f, v, nf) in cells.items():
        m = re.match(r'([A-Z]+)(\d+)$', k); c = ord(m.group(1)) - 65; r = int(m.group(2)) - 1
        if f is None or f == '': continue
        if isinstance(f, datetime.datetime): ws.write_datetime(r, c, f, fmt(align='center', num_format='dd/mm/yyyy'))
        elif isinstance(f, (int, float)): ws.write_number(r, c, f)
        else: ws.write_string(r, c, str(f))
    last = rows_max
    rng = 'A1:E%d' % last
    ws.conditional_format(rng, {'type': 'formula', 'criteria': '=ROW()=1', 'format': wb.add_format({'bold': True, 'font_color': '#FFFFFF', 'bg_color': NAVY, 'border': 1, 'border_color': BORDER}), 'stop_if_true': True})
    if key == 'TINH':
        sep = '=ISNUMBER($B1)'
    else:
        sep = '=AND(ISNUMBER($A1),ROW()>1)'
    ws.conditional_format(rng, {'type': 'formula', 'criteria': sep, 'format': wb.add_format({'bold': True, 'bg_color': YEL, 'border': 1, 'border_color': BORDER}), 'stop_if_true': True})
    ws.conditional_format(rng, {'type': 'formula', 'criteria': '=OR($A1="TỔNG",$A1="TỔ ĐIỀU PHỐI SẢN XUẤT",AND($A1="",$B1="",ISNUMBER($C1)))', 'format': wb.add_format({'bold': True, 'bg_color': LGREEN, 'border': 1, 'border_color': BORDER}), 'stop_if_true': True})
    ws.conditional_format(rng, {'type': 'formula', 'criteria': '=OR(AND(ISNUMBER($C1),$C1>0),AND(ISNUMBER($D1),$D1>0))', 'format': wb.add_format({'bold': True, 'bg_color': '#FCE4D6', 'border': 1, 'border_color': BORDER}), 'stop_if_true': True})
    ws.conditional_format(rng, {'type': 'formula', 'criteria': '=COUNTA($A1:$D1)>0', 'format': wb.add_format({'border': 1, 'border_color': BORDER})})
    ws.freeze_panes(1, 0)
    ws.set_paper(9); ws.set_portrait(); ws.fit_to_pages(1, 0); ws.set_margins(0.4, 0.4, 0.6, 0.6)
    ws.repeat_rows(0); ws.center_horizontally()
    ws.set_footer('&L&9' + 'Tổ Tươi Sống - ' + NM[key] + '&C&9Trang &P / &N&R&9&D')
    ws.set_column('F:F', 3)
    add_button(ws, 'G2', 'NapDuLieuChonSheet', 'NẠP DỮ LIỆU PKD', 230, 38)
    add_button(ws, 'G5', 'XoaSachToanBoDuLieu', 'XÓA DỮ LIỆU', 230, 38)
    add_button(ws, 'G8', 'MoSheetKiemTra', 'KIỂM TRA SỐ LIỆU', 230, 38)
    ws.set_column('G:G', 32)

build_phoi(S['TINH'], 'TINH', 'PHƠI HEO TỈNH')
build_phoi(S['TP_PHOI'], 'TP_PHOI', 'PHƠI HEO THÀNH PHỐ')

# ================================================================== MIỀN TÂY
ws = S['MT']
ws.hide_gridlines(2)
for c, w in zip('ABCDEFGH', [12, 42, 17, 10, 14, 14, 10, 14]): ws.set_column(f'{c}:{c}', w)
ws.set_column('I:I', 3)
ws.set_row(0, 30); ws.set_row(1, 26); ws.set_row(2, 34)
ws.merge_range('A1:H1', 'CHIA HEO TỈNH - MIỀN TÂY', f_title_c)
ws.write('A2', 'NGÀY CHIA:', fmt(bold=True, bg_color=GREY, align='right'))
mt_date = datetime.datetime(2026, 11, 30)
ws.write_datetime('B2', mt_date, f_date_in)
ws.data_validation('B2', {'validate': 'date', 'criteria': 'between', 'minimum': datetime.date(2020, 1, 1), 'maximum': datetime.date(2100, 12, 31),
                          'error_title': 'Sai ngày', 'error_message': 'Hãy nhập ngày đúng dạng dd/mm/yyyy', 'input_title': 'Ngày chia tỉnh', 'input_message': 'Nhập ngày chia heo tỉnh. Sheet Thành Phố tự lấy ngày này + 1.'})
mt_rows = []   # danh sách (type, code, name)
MA, MB = col_items('Miền Tây', 'A'), col_items('Miền Tây', 'B')
for r in sorted(set(MA) | set(MB)):
    b = MB.get(r)
    if b == 'Tên Quầy': mt_rows.append(('H', None, None))
    elif isinstance(MA.get(r), str) and re.match(r'^(ST|DC|KH)\d+\s*$', MA[r]): mt_rows.append(('S', MA[r].strip(), (b or '').strip()))
first = 3  # dòng Excel 0-based của dòng đầu tiên sau 3 dòng đầu
hdrs = ['Tên Quầy', 'ĐÙI, RỌI KHÚC', 'Tem Đùi', 'Số Cân Đùi', 'Số Rổ (1.2 Kg)', 'Tem Rọi', 'Số Cân Rọi']
r = first; z = 0; mt_hdr_rows = []; mt_last = None
for typ, code, name in mt_rows:
    ws.set_row(r, 32 if typ == 'H' else 30)
    if typ == 'H':
        ws.write_formula(r, 0, '=$B$2', f_hdr_date)
        for i, h in enumerate(hdrs): ws.write_string(r, 1 + i, h, f_hdr)
        mt_hdr_rows.append(r); z = 0
    else:
        z += 1; zz = (z % 2 == 0)
        ws.write_string(r, 0, code, f_code(zz))
        ws.write_string(r, 1, name, cellf(zz, align='left', indent=1, bold=True))
        A = 'A%d' % (r + 1)
        ws.write_formula(r, 2, '=IF(%s="","",IFERROR(IF(N(VLOOKUP(%s,PHOIHEOTINH,3,0))>0,VLOOKUP(%s,PHOIHEOTINH,3,0),""),""))' % (A, A, A), f_num(zz))
        for c in range(3, 8): ws.write_blank(r, c, None, f_txt_c(zz))
    mt_last = r; r += 1
MT_FIRST_ROW = first + 1; MT_LAST_ROW = mt_last + 1
ws.merge_range('C2:H2', '', f_info)
ws.write_formula('C2', '="Tổng: "&SUM(C%d:C%d)&" mảnh đùi + rọi khúc  =  "&SUM(C%d:C%d)*HE_SO_KHUC&" rổ"' % (MT_FIRST_ROW, MT_LAST_ROW, MT_FIRST_ROW, MT_LAST_ROW), f_info)
ws.write_blank('A3', None, f_band)
for c in range(0, 8): ws.write_blank(2, c, None, f_band)
add_button(ws, 'A3', 'XuatPhieuHTMLInTrinhDuyet', 'IN PHIẾU DÁN HÀNG (HTML)', 270, 28, 4, 3)
add_button(ws, 'A3', 'XemTruocIn', 'XEM TRƯỚC IN (EXCEL)', 220, 28, 282, 3)
add_button(ws, 'A3', 'MoSheetKiemTra', 'KIỂM TRA SỐ LIỆU', 190, 28, 510, 3)
ws.conditional_format('C%d:C%d' % (MT_FIRST_ROW, MT_LAST_ROW), {'type': 'formula', 'criteria': '=AND(ISNUMBER(C%d),C%d>0)' % (MT_FIRST_ROW, MT_FIRST_ROW), 'format': wb.add_format({'bg_color': '#FCE4D6', 'bold': True})})
ws.freeze_panes(3, 0)
ws.set_paper(9); ws.set_landscape(); ws.fit_to_pages(1, 0); ws.set_margins(0.4, 0.4, 0.5, 0.6); ws.center_horizontally()
ws.print_area(first, 0, mt_last, 7); ws.repeat_rows(first)
ws.set_footer('&L&9Tổ Tươi Sống - Miền Tây&C&9Trang &P / &N&R&9&D')
# ngắt trang theo khối (landscape ~ 500pt cao, dòng 30-32pt)
cap = 480.0; used = 0.0; breaks = []; blocks = []
cur = []
for i, rr in enumerate(range(first, mt_last + 1)):
    cur.append(rr)
    nxt_is_hdr = (rr + 1) in mt_hdr_rows
    if nxt_is_hdr or rr == mt_last: blocks.append(cur); cur = []
for blk in blocks:
    h = sum(32 if rr in mt_hdr_rows else 30 for rr in blk)
    if used + h > cap and used > 0:
        breaks.append(blk[0]); used = 0
    used += h
ws.set_h_pagebreaks(breaks)

# ================================================================== QUẬN 21
ws = S['Q21']
ws.hide_gridlines(2)
for c, w in zip('ABCDE', [13, 42, 13, 18, 26]): ws.set_column(f'{c}:{c}', w, None, {'hidden': c == 'C'})
ws.set_row(0, 30); ws.set_row(1, 26); ws.set_row(2, 34)
ws.merge_range('A1:E1', 'QUẬN 21 - HEO NGUYÊN MẢNH', f_title_c)
ws.write('A2', 'NGÀY:', fmt(bold=True, bg_color=GREY, align='right'))
ws.write_formula('B2', '=NGAY_GIAO', fmt(bold=True, font_size=13, bg_color=YEL, align='center', border=1, border_color=BORDER, num_format='dd/mm/yyyy'))
for c in range(0, 5): ws.write_blank(2, c, None, f_band)
ws.set_row(3, 34)
for i, h in enumerate(['MÃ', 'TÊN CỬA HÀNG', 'ĐÙI, RỌI KHÚC', 'HEO NGUYÊN MẢNH', 'GHI SỐ KG']): ws.write_string(3, i, h, f_hdr)
QA, QB = col_items('Quận 21', 'A'), col_items('Quận 21', 'B')
r = 4; z = 0
for rr in sorted(QA):
    if isinstance(QA[rr], str) and re.match(r'^DC\d+', QA[rr]):
        z += 1; zz = (z % 2 == 0); A = 'A%d' % (r + 1)
        ws.set_row(r, 36)
        ws.write_string(r, 0, QA[rr].strip(), f_code(zz))
        ws.write_string(r, 1, (QB.get(rr) or '').strip(), cellf(zz, align='left', indent=1, bold=True, font_size=13))
        ws.write_formula(r, 2, '=IFERROR(IF(N(VLOOKUP(%s,PHOIHEO,3,0))>0,VLOOKUP(%s,PHOIHEO,3,0),""),"")' % (A, A), f_num(zz))
        ws.write_formula(r, 3, '=IFERROR(IF(N(VLOOKUP(%s,PHOIHEOTINH,4,0))>0,VLOOKUP(%s,PHOIHEOTINH,4,0),""),"")' % (A, A), cellf(zz, align='center', bold=True, font_size=18))
        ws.write_blank(r, 4, None, f_txt_c(zz))
        r += 1
Q_FIRST, Q_LAST = 5, r
ws.merge_range('C2:E2', '', f_info)
ws.write_formula('C2', '="Tổng nguyên mảnh: "&SUM(D%d:D%d)&" con"' % (Q_FIRST, Q_LAST), f_info)
add_button(ws, 'A3', 'XemTruocIn', 'XEM TRƯỚC IN (EXCEL)', 220, 28, 4, 3)
add_button(ws, 'A3', 'MoSheetKiemTra', 'KIỂM TRA SỐ LIỆU', 190, 28, 236, 3)
ws.conditional_format('D%d:D%d' % (Q_FIRST, Q_LAST), {'type': 'formula', 'criteria': '=AND(ISNUMBER(D%d),D%d>0)' % (Q_FIRST, Q_FIRST), 'format': wb.add_format({'bg_color': '#FCE4D6'})})
ws.freeze_panes(4, 0)
ws.set_paper(9); ws.set_portrait(); ws.fit_to_pages(1, 1); ws.set_margins(0.5, 0.5, 0.6, 0.6); ws.center_horizontally()
ws.print_area(0, 0, Q_LAST - 1, 4)
ws.set_footer('&L&9Tổ Tươi Sống - Quận 21&C&9Trang &P / &N&R&9&D')

# ================================================================== THÀNH PHỐ
ws = S['TP']
ws.hide_gridlines(2)
widths = {'A': 1.5, 'B': 14, 'C': 42, 'D': 18, 'E': 23, 'F': 25, 'G': 2, 'H': 11, 'I': 18, 'J': 10, 'K': 10}
for c, w in widths.items(): ws.set_column(f'{c}:{c}', w)
ws.set_row(0, 30); ws.set_row(1, 26); ws.set_row(2, 34)
ws.merge_range('B1:F1', 'PHƠI HEO THÀNH PHỐ - CHIA THEO TUYẾN', f_title_c)
ws.merge_range('H1:K1', 'CỘT KIỂM TRA (KHÔNG IN)', f_help_hdr)
ws.write_formula('B2', "=%s!$B$2+1" % q('MT'), f_date)
ws.merge_range('C2:F2', '', f_info)
TP_HEAD = 3   # dòng Excel 1-based của dòng dữ liệu đầu (4)
# dữ liệu tuyến
TC, TB, TD = col_items('Thành Phố', 'C'), col_items('Thành Phố', 'B'), col_items('Thành Phố', 'D')
items = []
seen_codes = set()
removed_dups = []
last_src = 571
for r0 in range(1, last_src + 1):
    if isinstance(TD.get(r0), str) and not TD[r0].startswith('=') and TD[r0].strip() == 'ĐÙI, RỌI KHÚC':
        items.append(('H', (TC.get(r0) or '').strip()))
    elif isinstance(TB.get(r0), str) and re.match(r'^(ST|DC|KH)\d+\s*$', TB[r0]):
        _code = TB[r0].strip()
        if _code in seen_codes:
            removed_dups.append((_code, r0, (TC.get(r0) or '').strip()))   # chi ghi nhan, KHONG xoa dong (giu nguyen du lieu)
        seen_codes.add(_code)
        items.append(('S', _code, (TC.get(r0) or '').strip()))
n_hdr = sum(1 for i in items if i[0] == 'H'); n_store = sum(1 for i in items if i[0] == 'S')
print('Thành Phố: tuyến', n_hdr, 'cửa hàng', n_store)
SPARE = 150
f_hdr_route = fmt(bold=True, font_size=13, bg_color=LBLUE, align='center', border=1, border_color=BORDER)
f_hdr_route_l = fmt(bold=True, font_size=13, bg_color=LBLUE, align='left', indent=1, border=1, border_color=BORDER)
f_hdr_route_d = fmt(bold=True, font_size=12, bg_color=LBLUE, align='center', border=1, border_color=BORDER, num_format='dd/mm/yyyy')
hdr_labels = ['ĐÙI, RỌI KHÚC', 'HEO NGUYÊN MẢNH', 'PHÂN LOẠI (M) / (N)']
row = 3  # 0-based -> dòng Excel 4
blocks = []; cur = None
nz = 0
def vl(code, name, col): return 'IFERROR(N(VLOOKUP($B%d,%s,%d,0)),0)' % (code, name, col)
for it in items:
    r1 = row + 1  # số dòng Excel 1-based
    if it[0] == 'H':
        ws.set_row(row, 28)
        ws.write_formula(row, 1, '=$B$2', f_hdr_route_d)
        ws.write_string(row, 2, it[1], f_hdr_route_l)
        for i, h in enumerate(hdr_labels): ws.write_string(row, 3 + i, h, f_hdr_route)
        cur = [row]; blocks.append(cur); nz = 0
    else:
        nz += 1; zz = (nz % 2 == 0)
        cur.append(row)
        ws.set_row(row, 24)
        ws.write_string(row, 1, it[1], f_code(zz))
        ws.write_string(row, 2, it[2], f_name(zz))
    row += 1
last_data_row = row  # 0-based, sau dòng cuối
# công thức cho cả dòng cửa hàng + dòng dự phòng
store_rows = []
rr = 3
for it in items:
    if it[0] == 'S': store_rows.append(rr)
    rr += 1
spare_rows = list(range(last_data_row + 1, last_data_row + 1 + SPARE))
LAST_FORMULA_ROW = spare_rows[-1] + 1   # 1-based
RNG_END = LAST_FORMULA_ROW + 20
z_of = {}
for blk in blocks:
    for i, rr in enumerate(blk[1:], 1): z_of[rr] = (i % 2 == 0)
f_dnum = lambda z: cellf(z, align='center', bold=True, font_size=14)
for rr in store_rows + spare_rows:
    r1 = rr + 1; zz = z_of.get(rr, False)
    B = '$B%d' % r1
    a = vl(r1, 'PHOIHEO', 3); t = vl(r1, 'PHOIHEOTINH', 3); a4 = vl(r1, 'PHOIHEO', 4); t4 = vl(r1, 'PHOIHEOTINH', 4)
    ws.write_formula(rr, 3, '=IF(%s="","",IF(COUNTIF($B$4:%s,%s)>1,"TRÙNG MÃ",IF(AND(%s>0,%s>0),"LỖI",IF(%s>0,%s,IF(%s>0,%s,"")))))' % (B, B, B, a, t, a, a, t, t), f_dnum(zz))
    ws.write_formula(rr, 4, '=IF(%s="","",IF(COUNTIF($B$4:%s,%s)>1,"",IF(AND(%s>0,%s>0),"LỖI",IF(%s>0,%s,IF(%s>0,%s,"")))))' % (B, B, B, a4, t4, a4, a4, t4, t4), f_dnum(zz))
    ws.write_formula(rr, 5, '=IF(%s="","",IF(N(J%d)+N(K%d)=0,"",IF(N(K%d)=0,J%d&" (M)",IF(N(J%d)=0,K%d&" (N)",J%d&" (M) + "&K%d&" (N)"))))' % (B, r1, r1, r1, r1, r1, r1, r1, r1), cellf(zz, align='center', font_size=12))
    ws.write_formula(rr, 7, '=IF(%s="","",IF(AND(ISTEXT(D%d),D%d<>""),"",IF(N(D%d)-(J%d+K%d)=0,"",N(D%d)-(J%d+K%d))))' % (B, r1, r1, r1, r1, r1, r1, r1, r1), help_fmt(zz, '+0;-0', bold=True, font_color=RED))
    ws.write_formula(rr, 8, '=IF(%s="","",IF(COUNTIF($B$4:$B$%d,%s)>1,"TRÙNG MÃ",IF(OR(D%d="LỖI",E%d="LỖI"),"LỖI 2 BẢNG PHƠI",IF(ISNUMBER(H%d),"LỆCH FAST",""))))' % (B, RNG_END, B, r1, r1, r1), help_fmt(zz, bold=True, font_color=RED))
    ws.write_formula(rr, 9, '=IF(%s="","",SUMIFS(FORM!$D:$D,FORM!$B:$B,%s,FORM!$C:$C,"(M)",FORM!$E:$E,"ĐÙI"))' % (B, B), help_fmt(zz, '0;-0;;@'))
    ws.write_formula(rr, 10, '=IF(%s="","",SUMIFS(FORM!$D:$D,FORM!$B:$B,%s,FORM!$C:$C,"(N)",FORM!$E:$E,"ĐÙI"))' % (B, B), help_fmt(zz, '0;-0;;@'))
for rr in spare_rows:
    ws.set_row(rr, 24)
# tiêu đề cột kiểm tra (dòng 3)
for i, h in enumerate(['Test\n(phơi − FAST)', 'Cảnh báo', 'SL (M)\nmảnh', 'SL (N)\nmảnh']):
    ws.write_string(2, 7 + i, h, f_help_hdr)
ws.write_formula('C2', '="Heo khúc: "&SUM(D4:D%d)&" mảnh   |   Heo nguyên: "&SUM(E4:E%d)&" con   |   Tổng rổ: "&(SUM(D4:D%d)*HE_SO_KHUC+SUM(E4:E%d)*HE_SO_NGUYEN)&" rổ"' % (RNG_END, RNG_END, RNG_END, RNG_END), f_info)
ws.merge_range('H2:K2', 'Test: số phơi trừ số FAST (0 thì để trống). J, K: số mảnh lấy từ FAST.', f_help_note)
for c in range(1, 6): ws.write_blank(2, c, None, f_band)
add_button(ws, 'B3', 'InPhoiThanhPhoHTML_ChuyenNghiep', 'IN PHƠI THÀNH PHỐ (HTML)', 270, 28, 4, 3)
add_button(ws, 'B3', 'XemTruocIn', 'XEM TRƯỚC IN (EXCEL)', 220, 28, 282, 3)
add_button(ws, 'B3', 'MoSheetKiemTra', 'KIỂM TRA SỐ LIỆU', 190, 28, 510, 3)
# định dạng có điều kiện
rngDE = 'D4:E%d' % RNG_END
ws.conditional_format(rngDE, {'type': 'formula', 'criteria': '=OR(D4="LỖI",D4="TRÙNG MÃ")', 'format': wb.add_format({'bold': True, 'font_color': '#FFFFFF', 'bg_color': RED}), 'stop_if_true': True})
ws.conditional_format(rngDE, {'type': 'formula', 'criteria': '=AND(ISNUMBER(D4),D4>0)', 'format': wb.add_format({'bg_color': '#FCE4D6', 'bold': True})})
ws.conditional_format('B4:F%d' % RNG_END, {'type': 'formula', 'criteria': '=AND($B4<>"",ISNUMBER(SEARCH("TRÙNG",$I4)))', 'format': wb.add_format({'bg_color': LAMBER})})
ws.conditional_format('I4:I%d' % RNG_END, {'type': 'formula', 'criteria': '=I4<>""', 'format': wb.add_format({'bg_color': LRED, 'font_color': RED, 'bold': True})})
# viền cho dòng dự phòng khi nhập mã
ws.conditional_format('B%d:F%d' % (spare_rows[0] + 1, RNG_END), {'type': 'formula', 'criteria': '=$B%d<>""' % (spare_rows[0] + 1), 'format': wb.add_format({'border': 1, 'border_color': BORDER})})
ws.freeze_panes(3, 0)
ws.set_paper(9); ws.set_portrait(); ws.fit_to_pages(1, 0); ws.set_margins(0.4, 0.4, 0.5, 0.6); ws.center_horizontally()
ws.print_area(3, 1, last_data_row - 1, 5)
ws.set_footer('&L&9Tổ Tươi Sống - Phơi Thành Phố&C&9Trang &P / &N&R&9&D')
# ngắt trang theo tuyến (A4 dọc ~ 780pt khả dụng ở ~91% => ~ 800pt dòng)
cap = 880.0; used = 0.0; breaks = []
for blk in blocks:
    h = 28 + 24 * (len(blk) - 1)
    if used + h > cap and used > 0:
        breaks.append(blk[0]); used = 0
    used += h
ws.set_h_pagebreaks(breaks)
TP_BREAKS = breaks

# ================================================================== FAST
ws = S['FAST']
ws.hide_gridlines(2)
FD = d['FAST']
hdr_row = 5
colw = {}
for k, (f, v, nf) in FD.items():
    m = re.match(r'([A-Z]+)(\d+)$', k)
    cname = m.group(1); r0 = int(m.group(2)) - 1
    c0 = 0
    for ch in cname: c0 = c0 * 26 + ord(ch) - 64
    c0 -= 1
    if f is None or f == '': continue
    if r0 == hdr_row:
        ws.write_string(r0, c0, str(f), fmt(bold=True, font_size=11, font_color='#FFFFFF', bg_color=NAVY, align='center', text_wrap=True, border=1, border_color=BORDER))
    elif isinstance(f, datetime.datetime):
        nf2 = 'dd/mm/yyyy hh:mm:ss' if cname in ('AP', 'AQ') else 'dd/mm/yyyy'
        ws.write_datetime(r0, c0, f, fmt(font_size=11, num_format=nf2, align='left'))
    elif isinstance(f, (int, float)):
        ws.write_number(r0, c0, f, fmt(font_size=11, num_format='#,##0.000' if cname in ('R', 'AV') else '0'))
    else:
        if r0 == 2: ws.write_string(r0, c0, str(f), fmt(bold=True, font_size=14))
        elif r0 == 3: ws.write_string(r0, c0, str(f), fmt(italic=True, font_size=11))
        else: ws.write_string(r0, c0, str(f), fmt(font_size=11))
ws.set_row(hdr_row, 32)
ws.set_row(0, 38)
fw = {'A': 12, 'B': 7, 'C': 15, 'D': 11, 'E': 34, 'F': 8, 'G': 8, 'H': 14, 'I': 8, 'J': 8, 'K': 8, 'L': 34, 'M': 20, 'N': 13, 'O': 15, 'P': 36, 'Q': 6, 'R': 12, 'S': 10, 'T': 10}
for c, w in fw.items(): ws.set_column(f'{c}:{c}', w)
ws.set_column('U:AV', 11)
FAST_LAST = 2808
ws.autofilter(hdr_row, 0, FAST_LAST - 1, 47)
ws.freeze_panes(hdr_row + 1, 0)
ws.set_paper(9); ws.set_landscape(); ws.fit_to_pages(1, 0); ws.repeat_rows(hdr_row); ws.set_margins(0.3, 0.3, 0.5, 0.5)
ws.print_area(0, 0, FAST_LAST - 1, 18)
ws.set_footer('&L&9FAST&C&9Trang &P / &N&R&9&D')
add_button(ws, 'A1', 'NapDuLieuCopyPasteA1', 'NẠP FAST', 170, 30, 4, 4)
add_button(ws, 'A1', 'XoaSachToanBoNoidungVaDinhDang', 'XÓA DỮ LIỆU FAST', 190, 30, 184, 4)
add_button(ws, 'A1', 'MoSheetKiemTra', 'KIỂM TRA SỐ LIỆU', 190, 30, 384, 4)

# ================================================================== FORM (ẩn)
ws = S['FORM']
ws.set_column('A:A', 3); ws.set_column('B:B', 20); ws.set_column('C:C', 12); ws.set_column('D:D', 14); ws.set_column('E:E', 12)
for i, h in enumerate(['Mã vị trí nhập', 'Loại (M)/(N)', 'Số mảnh', 'Mặt hàng']):
    ws.write_string(1, 1 + i, h, fmt(bold=True, bg_color=LBLUE, border=1, border_color=BORDER, align='center'))
ws.write_string(0, 1, 'Bảng rút gọn từ FAST (không sửa tay). Dòng 3 ứng với dòng 7 của FAST.', fmt(italic=True, font_size=10, font_color='#7F7F7F'))
N1 = 'Đùi heo khúc giống CN (VG) (M)'; N2 = 'Ba rọi heo khúc giống CN (VG) (M)'; N3 = 'Ba rọi heo khúc giống CN (VG) (N)'; N4 = 'Đùi heo khúc giống CN (VG) (N)'
ff = fmt(font_size=10)
for r in range(3, 4267):
    f = r + 4
    ws.write_formula(r - 1, 1, '=TRIM(FAST!H%d)' % f, ff)
    ws.write_formula(r - 1, 2, '=IF(OR(FAST!P%d="%s",FAST!P%d="%s"),"(M)",IF(OR(FAST!P%d="%s",FAST!P%d="%s"),"(N)",""))' % (f, N1, f, N2, f, N3, f, N4), ff)
    ws.write_formula(r - 1, 3, '=N(FAST!AR%d)' % f, ff)
    ws.write_formula(r - 1, 4, '=IF(C%d="","",IF(LEFT(FAST!P%d,3)="Đùi","ĐÙI","RỌI"))' % (r, f), ff)
ws.freeze_panes(2, 0)
ws.hide()
ws.protect('tots')

# ================================================================== KIỂM TRA
ws = S['KT']
ws.hide_gridlines(2)
for c, w in zip('ABCDEFGH', [2, 6, 58, 17, 17, 13, 14, 62]): ws.set_column(f'{c}:{c}', w)
ws.set_row(0, 34)
ws.merge_range('B1:H1', 'KIỂM TRA SỐ LIỆU CHIA HEO   (phiên bản ' + VER + ')', f_title)
ws.write('B2', '', fmt())
ws.set_row(1, 24)
ws.merge_range('B2:C2', '', fmt(bold=True, align='left', indent=1))
ws.write_formula('B2', '="Ngày giao: "&TEXT(NGAY_GIAO,"dd/mm/yyyy")&"        |        Ngày chia tỉnh: "&TEXT(%s!$B$2,"dd/mm/yyyy")' % q('MT'), fmt(bold=True, align='left', indent=1))
ws.set_row(3, 40)
f_big_ok = fmt(bold=True, font_size=18, align='center', border=1, border_color=BORDER)
ws.write('C4', 'Số mục đang LỆCH / CÓ LỖI:', fmt(bold=True, font_size=13, align='right'))
ws.write_formula('D4', '=COUNTIF(G8:G30,"LỆCH")+COUNTIF(G8:G30,"CÓ LỖI")', fmt(bold=True, font_size=20, align='center', border=1, border_color=BORDER))
ws.merge_range('E4:H4', '', f_big_ok)
ws.write_formula('E4', '=IF(D4=0,"✔  TẤT CẢ ĐẠT  -  có thể in","✘  CÓ "&D4&" MỤC CẦN XEM  -  kiểm tra trước khi in")', f_big_ok)
ws.conditional_format('D4:H4', {'type': 'formula', 'criteria': '=$D$4=0', 'format': wb.add_format({'bg_color': LGREEN, 'font_color': GREEN}), 'stop_if_true': True})
ws.conditional_format('D4:H4', {'type': 'formula', 'criteria': '=$D$4>0', 'format': wb.add_format({'bg_color': LRED, 'font_color': RED})})
ws.set_row(4, 22)
ws.write_formula('C5', '="Mục CHÚ Ý (chỉ tham khảo): "&COUNTIF(G8:G30,"CHÚ Ý")', fmt(italic=True, font_color=AMBER, align='right'))
ws.set_row(6, 28)
for i, h in enumerate(['STT', 'Nội dung kiểm tra', 'Số liệu A', 'Số liệu B', 'Chênh lệch', 'Kết quả', 'Ý nghĩa / cách xử lý']):
    ws.write_string(6, 1 + i, h, f_hdr)
TPq, MTq, Q21q, TINHq, TPPq = q('TP'), q('MT'), q('Q21'), q('TINH'), q('TP_PHOI')
def sumcode(sh, col, n=1500):
    return '+'.join('SUMIF(%s!$A$1:$A$%d,"%s*",%s!$%s$1:$%s$%d)' % (sh, n, p, sh, col, col, n) for p in ('ST', 'DC', 'KH'))
def missing(sh, col, n=1500):
    A = '%s!$A$1:$A$%d' % (sh, n); C = '%s!$%s$1:$%s$%d' % (sh, col, col, n)
    return ('SUMPRODUCT(ISNUMBER(%s)*(%s>0)*(((LEFT(%s,2)="ST")+(LEFT(%s,2)="DC")+(LEFT(%s,2)="KH"))>0)*((COUNTIF(%s!$B$4:$B$1000,%s)+COUNTIF(%s!$A$4:$A$300,%s)+COUNTIF(%s!$A$5:$A$60,%s))=0))'
            % (C, C, A, A, A, TPq, A, MTq, A, Q21q, A))
checks = [
    ('Đùi, rọi khúc: tổng PHƠI (Tỉnh + Thành Phố) so với tổng đã đưa vào sheet in (Miền Tây + Thành Phố)',
     '=' + sumcode(TINHq, 'C') + '+' + sumcode(TPPq, 'C'), "=SUM(%s!$C$4:$C$300)+SUM(%s!$D$4:$D$1000)" % (MTq, TPq), 'exact',
     'Lệch = có cửa hàng có số nhưng không nằm trong danh sách in, hoặc bị tính 2 lần. Xem mục 7, 9, 10 và cột Cảnh báo sheet Thành Phố.'),
    ('Heo nguyên mảnh: tổng PHƠI so với tổng sheet Thành Phố + Quận 21',
     '=' + sumcode(TINHq, 'D') + '+' + sumcode(TPPq, 'D'), "=SUM(%s!$E$4:$E$1000)+SUM(%s!$D$5:$D$60)" % (TPq, Q21q), 'exact',
     'Lệch = có mã nguyên mảnh không nằm trong danh sách Thành Phố / Quận 21.'),
    ('Phơi Thành Phố: ô TỔNG do PKD ghi so với cộng thật các cửa hàng (đùi, rọi)',
     "=SUMIF(%s!$A$1:$A$1500,\"TỔNG\",%s!$C$1:$C$1500)" % (TPPq, TPPq), '=' + sumcode(TPPq, 'C'), 'warn',
     'Lệch = bảng PKD ghi tổng sai. Chỉ tham khảo, báo PKD sửa. Số dùng để chia là số cộng thật.'),
    ('Phơi Tỉnh: ô tổng cuối bảng do PKD ghi so với cộng thật các cửa hàng (đùi, rọi)',
     "=SUM(%s!$C$1:$C$1500)-(%s)" % (TINHq, sumcode(TINHq, 'C')), '=' + sumcode(TINHq, 'C'), 'warn',
     'Lệch = bảng PKD không có ô tổng hoặc ghi tổng sai. Chỉ tham khảo.'),
    ('Số mảnh ĐÙI trong FAST so với tổng đùi, rọi khúc sheet Thành Phố',
     '=SUMIFS(FORM!$D$3:$D$4300,FORM!$E$3:$E$4300,"ĐÙI")', "=SUM(%s!$D$4:$D$1000)" % TPq, 'exact',
     'Lệch = phơi và phiếu xuất (FAST) không khớp. Xem cột Test, Cảnh báo ở sheet Thành Phố.'),
    ('Số mảnh ĐÙI so với số mảnh RỌI trong FAST (phải bằng nhau)',
     '=SUMIFS(FORM!$D$3:$D$4300,FORM!$E$3:$E$4300,"ĐÙI")', '=SUMIFS(FORM!$D$3:$D$4300,FORM!$E$3:$E$4300,"RỌI")', 'exact',
     'Lệch = có phiếu xuất thiếu đùi hoặc thiếu rọi.'),
    ('Số dòng báo LỖI ở Thành Phố (cửa hàng có số ở cả 2 bảng phơi)', "=COUNTIF(%s!$D$4:$E$1000,\"LỖI\")" % TPq, '=0', 'zero',
     'Phải bằng 0. Xóa số ở 1 trong 2 bảng phơi.'),
    ('Số dòng "Test" lệch ở Thành Phố (số phơi khác số FAST)', "=COUNT(%s!$H$4:$H$1000)" % TPq, '=0', 'zero',
     'Phải bằng 0. Xem các dòng có số đỏ ở cột Test.'),
    ('Số dòng TRÙNG MÃ cửa hàng ở Thành Phố', "=COUNTIF(%s!$I$4:$I$1000,\"TRÙNG MÃ\")" % TPq, '=0', 'zero',
     'Phải bằng 0. Cùng 1 cửa hàng nằm 2 dòng: dòng sau không tính số. Xóa dòng thừa (hỏi người phụ trách tuyến nên giữ dòng nào).'),
    ('Cửa hàng có số ĐÙI, RỌI nhưng KHÔNG có trong danh sách in', '=' + missing(TINHq, 'C') + '+' + missing(TPPq, 'C'), '=0', 'zero',
     'Phải bằng 0. Thêm cửa hàng vào dòng dự phòng cuối sheet Thành Phố (hoặc Miền Tây).'),
    ('Cửa hàng có số NGUYÊN MẢNH nhưng KHÔNG có trong danh sách in', '=' + missing(TINHq, 'D') + '+' + missing(TPPq, 'D'), '=0', 'zero',
     'Phải bằng 0. Thêm cửa hàng vào sheet Thành Phố hoặc Quận 21.'),
    ('FAST có dữ liệu vượt dòng 4270 (FORM không đọc tới)', "=COUNTA(FAST!$A$4271:$A$20000)", '=0', 'zero',
     'Phải bằng 0. Nếu có, báo người phụ trách mở rộng sheet FORM.'),
    ('Ngày trong FAST so với ngày giao (Thành Phố)', "=IFERROR(INT(FAST!$A$7),0)", '=INT(NGAY_GIAO)', 'warn',
     'Lệch = nạp nhầm FAST của ngày khác (hoặc chưa đổi ngày ở sheet Miền Tây).'),
]
r = 7
for i, (txt, fa, fb, kind, note) in enumerate(checks, 1):
    z = (i % 2 == 0); rr = r + 1
    ws.set_row(r, 36)
    ws.write_number(r, 1, i, cellf(z, align='center'))
    ws.write_string(r, 2, txt, cellf(z, align='left', indent=1, text_wrap=True, font_size=11))
    nf = 'dd/mm/yyyy' if i == len(checks) else '#,##0.###'
    ws.write_formula(r, 3, fa, cellf(z, align='center', bold=True, num_format=nf))
    ws.write_formula(r, 4, fb, cellf(z, align='center', bold=True, num_format=nf))
    ws.write_formula(r, 5, '=D%d-E%d' % (rr, rr), cellf(z, align='center', num_format='#,##0.###;-#,##0.###;0'))
    if kind == 'exact': res = '=IF(F%d=0,"ĐẠT","LỆCH")' % rr
    elif kind == 'zero': res = '=IF(D%d=0,"ĐẠT","CÓ LỖI")' % rr
    else: res = '=IF(F%d=0,"ĐẠT","CHÚ Ý")' % rr
    ws.write_formula(r, 6, res, cellf(z, align='center', bold=True))
    ws.write_string(r, 7, note, cellf(z, align='left', indent=1, text_wrap=True, font_size=10, font_color='#595959'))
    r += 1
CHK_LAST = r
assert CHK_LAST <= 30, CHK_LAST
ws.conditional_format('G8:G30', {'type': 'cell', 'criteria': '==', 'value': '"ĐẠT"', 'format': wb.add_format({'bg_color': LGREEN, 'font_color': GREEN, 'bold': True})})
ws.conditional_format('G8:G30', {'type': 'cell', 'criteria': '==', 'value': '"CHÚ Ý"', 'format': wb.add_format({'bg_color': LAMBER, 'font_color': AMBER, 'bold': True})})
ws.conditional_format('G8:G30', {'type': 'formula', 'criteria': '=OR(G8="LỆCH",G8="CÓ LỖI")', 'format': wb.add_format({'bg_color': LRED, 'font_color': RED, 'bold': True})})
# hệ số quy đổi
r0 = 23
ws.merge_range(r0, 1, r0, 7, 'HỆ SỐ QUY ĐỔI RỔ (có thể sửa ô vàng)', f_hdr_l)
ws.write_string(r0 + 1, 2, 'Đùi, rọi khúc: số rổ cho mỗi mảnh', cellf(False, align='left', indent=1))
ws.write_number(r0 + 1, 3, 2, fmt(bold=True, font_size=14, bg_color=YEL, align='center', border=1, border_color=BORDER, locked=False))
ws.write_string(r0 + 2, 2, 'Heo nguyên mảnh: số rổ cho mỗi con', cellf(False, align='left', indent=1))
ws.write_number(r0 + 2, 3, 3, fmt(bold=True, font_size=14, bg_color=YEL, align='center', border=1, border_color=BORDER, locked=False))
# quy trình
r1 = 27
ws.merge_range(r1, 1, r1, 7, 'QUY TRÌNH MỖI NGÀY', f_hdr_l)
steps = ['1.  Sheet FAST: bấm  XÓA DỮ LIỆU FAST  rồi bấm  NẠP FAST  (chọn file bảng kê xuất từ phần mềm phiếu).',
         '2.  Sheet PHƠI HEO TỈNH và PHƠI HEO THÀNH PHỐ: bấm  XÓA DỮ LIỆU  rồi  NẠP DỮ LIỆU PKD  (chọn file, nhập số thứ tự sheet cần lấy).',
         '3.  Sheet Miền Tây: sửa ô ngày vàng (B2) = ngày chia tỉnh. Sheet Thành Phố tự lấy ngày này + 1.',
         '4.  Mở lại sheet KIỂM TRA này: mục nào ĐỎ phải xử lý xong. Mục CHÚ Ý (vàng) chỉ để tham khảo.',
         '5.  In: sheet Miền Tây bấm IN PHIẾU DÁN HÀNG;  sheet Thành Phố bấm IN PHƠI THÀNH PHỐ  (trình duyệt mở ra, bấm Ctrl+P).',
         'Mỗi lần XÓA hoặc NẠP, file tự sao lưu vào thư mục _backup (giữ 30 bản mới nhất). Lỗi macro ghi vào log_loi.txt.']
for i, s in enumerate(steps):
    ws.merge_range(r1 + 1 + i, 1, r1 + 1 + i, 7, s, fmt(align='left', indent=1, font_size=11, text_wrap=True))
    ws.set_row(r1 + 1 + i, 24)
ws.set_paper(9); ws.set_portrait(); ws.fit_to_pages(1, 1); ws.set_margins(0.4, 0.4, 0.5, 0.5)
ws.activate()

# ------------------------------------------------------------------ tên vùng
wb.define_name('PHOIHEO', "='PHƠI HEO THÀNH PHỐ'!$A:$D")
wb.define_name('PHOIHEOTINH', "='PHƠI HEO TỈNH'!$A:$D")
wb.define_name('NGAY_GIAO', "='Thành Phố'!$B$2")
wb.define_name('KT_SOLOI', "='KIỂM TRA'!$D$4")
wb.define_name('HE_SO_KHUC', "='KIỂM TRA'!$D$25")
wb.define_name('HE_SO_NGUYEN', "='KIỂM TRA'!$D$26")
# ------------------------------------------------------------------ khóa các sheet (nút macro tự mở khóa khi cần)
for key in ('KT', 'TINH', 'TP_PHOI', 'MT', 'Q21', 'TP', 'FAST'):
    S[key].protect('tots', {'autofilter': True, 'format_columns': True, 'select_locked_cells': True, 'select_unlocked_cells': True})
json.dump(BTN_MAP, open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'buttons.json'), 'w', encoding='utf8'), ensure_ascii=False)
wb.close()
print('built', OUT, 'TP breaks', len(TP_BREAKS), 'MT breaks', len(breaks))
