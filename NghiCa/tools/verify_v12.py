# -*- coding: utf-8 -*-
"""So số liệu v1.2 (đã tính lại bằng LibreOffice) với file gốc. In danh sách cần cắt mô phỏng macro."""
import sys, openpyxl
GOC, LO = sys.argv[1], sys.argv[2]
o = openpyxl.load_workbook(GOC, data_only=True)
wb = openpyxl.load_workbook(LO, data_only=True)
n, pc = wb["Lịch nghỉ ca"], wb["Phân công tuần"]
print("Tieu de:", pc["A1"].value, "|", n["A1"].value)
print("Link tuan ke:", pc["B3"].value, "| tuan nay:", pc["F3"].value)
print("Header tuan 6:", pc["A150"].value, "| tuan cu:", pc["A6"].value)
old = {}
for sh, r1, r2 in (("Kho", 3, 21), ("Bốc Xếp", 3, 14)):
    ws = o[sh]
    for r in range(r1, r2 + 1):
        old[(sh, ws.cell(r, 15).value.strip())] = (ws.cell(r, 23).value, ws.cell(r, 29).value)
EXPECT = {("Kho", "Kiểm"): (2, 2), ("Bốc Xếp", "Kiểm"): (2, 2)}   # Kiểm cộng 2 tổ
bad = 0; cnt = 0
for r in list(range(8, 31)) + list(range(32, 47)):
    sh = "Kho" if r <= 30 else "Bốc Xếp"
    vt = n.cell(r, 3).value
    if vt in (None, ""): continue
    cnt += 1
    new = (n.cell(r, 60).value, n.cell(r, 62).value)
    exp = EXPECT.get((sh, vt), old.get((sh, vt)))
    if tuple(new) != tuple(exp):
        bad += 1; print("LECH", sh, vt, "moi", new, "dung", exp)
print(f"So nguoi: {cnt}, lech: {bad}")
# đếm theo ngày: Lịch tháng = Phân công tuần
dl = 0
for w in range(7):
    h = 6 + w * 24
    for d in range(7):
        a = [pc.cell(h + 19 + i, 3 + d).value for i in range(3)]
        c = 4 + w * 7 + d
        b = [n.cell(48 + i, c).value for i in range(3)]
        if [x or 0 for x in a] != [x or 0 for x in b]: dl += 1; print("LECH NGAY", w, d, a, b)
print("Dem theo ngay lech:", dl, "| Tong thang Kho/BX/Tong:", [n.cell(48 + i, 60).value for i in range(3)])
def lst(prev, this, names, two):
    kq = [nm for p, t, nm in zip(prev, this, names) if nm and t in ("", None, 0) and (not two or p in ("", None, 0))]
    return (", ".join(kq) + f" ({len(kq)} Nguoi)") if kq else "Không có ai"
col = lambda c, r1, r2: [n.cell(r, c).value for r in range(r1, r2 + 1)]
for team, r1, r2 in (("KHO", 8, 30), ("BOC XEP", 32, 46)):
    for w in range(1, 7):
        nm = col(3, r1, r2)
        print(f"{team} T{w} truoc: {lst(col(52 + w, r1, r2), col(53 + w, r1, r2), nm, True)}")
        print(f"{team} T{w} nay  : {lst(None or col(52 + w, r1, r2), col(53 + w, r1, r2), nm, False)}")
