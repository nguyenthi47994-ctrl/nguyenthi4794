"""Kiem tra macro bang LibreOffice (KHONG phai Excel that).
Chay:  python3 build.py --test   roi   python3 kiem_tra_lo.py
"""
import os
import shutil
import subprocess
import sys
import time

import uno
from com.sun.star.beans import PropertyValue

TMP = os.environ.get("BUILD_TMP", "/tmp/build_hh")
SRC = os.environ.get("KT_SRC", os.path.join(TMP, "HAO_HUT_TEST.xlsm"))
KQ = []
TK = "Thống kê tháng"


def pv(n, v):
    p = PropertyValue()
    p.Name, p.Value = n, v
    return p


def kiem(ten, dk, chi_tiet=""):
    KQ.append((ten, bool(dk), chi_tiet))
    print(("  DAT   " if dk else "  LOI   ") + ten + ("" if dk else "   <-- " + str(chi_tiet)[:300]))


def mo(desk, path):
    return desk.loadComponentFromURL("file://" + path, "_blank", 0,
                                     (pv("Hidden", True), pv("MacroExecutionMode", 4)))


def goi(d, ten, *args):
    sp = d.getScriptProvider()
    s = sp.getScript(f"vnd.sun.star.script:VBAProject.Module1.{ten}?language=Basic&location=document")
    return s.invoke(args, (), ())[0]


def C(d, sheet, addr):
    return d.Sheets.getByName(sheet).getCellRangeByName(addr)


def val(d, sheet, addr):
    c = C(d, sheet, addr)
    return c.getString() if c.getType().value == "TEXT" or (c.getType().value == "FORMULA" and c.getError() == 0 and c.getString() and not _isnum(c.getString())) else c.getValue()


def _isnum(s):
    try:
        float(s.replace(",", "."))
        return True
    except Exception:
        return False


def khoi(d, k):
    """Doc 6 cot x (hang 5..17) cua khoi k o sheet thong ke -> list so/chuoi."""
    sh = d.Sheets.getByName(TK)
    c0 = 1 + 6 * (k - 1)          # chi so cot (0-based) cua khoi
    out = []
    for r in range(4, 17):        # hang 5..17 (0-based 4..16)
        row = []
        for c in range(c0, c0 + 6):
            cell = sh.getCellByPosition(c, r)
            row.append(cell.getString() if cell.getString() == "" else round(cell.getValue(), 6))
        out.append(row)
    return out


def tinh_trang(d):
    return (d.isProtected(), d.Sheets.getByName(TK).isProtected())


def ten_sheets(d):
    return list(d.Sheets.ElementNames)


def bat_khoa(d, pwb, pwt):
    """pwb: mat khau cau truc file, pwt: mat khau cac sheet. None = bo het khoa."""
    d.unprotect("")
    for n in d.Sheets.ElementNames:
        try:
            d.Sheets.getByName(n).unprotect("")
        except Exception:
            pass
    if pwb is not None:
        d.protect(pwb)
        for n in d.Sheets.ElementNames:
            if n != "MAU":
                d.Sheets.getByName(n).protect(pwt)


def do_nhap(d, sheet, rows):
    sh = d.Sheets.getByName(sheet)
    if sh.isProtected():
        raise RuntimeError("sheet dang khoa")
    for i, (ngay, b, c, dd) in enumerate(rows):
        r = 3 + i                        # 0-based hang 4..
        sh.getCellByPosition(0, r).setValue(ngay)
        sh.getCellByPosition(1, r).setValue(b)
        sh.getCellByPosition(2, r).setValue(c)
        sh.getCellByPosition(3, r).setValue(dd)


def serial(y, m, dd):
    import datetime
    return (datetime.date(y, m, dd) - datetime.date(1899, 12, 30)).days


def chay(desk):
    # ================= A. KIEM TRA SO LIEU FILE (sau khi sua loi) =================
    print("\n=== A. So lieu sau khi sua loi ===")
    f = os.path.join(TMP, "a.xlsm")
    shutil.copy(SRC, f)
    d = mo(desk, f)
    d.calculateAll()
    kiem("A1. Co 5 sheet (MAU an)", ten_sheets(d) == ["Tuấn Hoa", "TTKD", "KIỀU ANH", TK, "MAU"], ten_sheets(d))
    kiem("A2. MAU dang an", d.Sheets.getByName("MAU").IsVisible is False)
    kiem("A3. KIEU ANH A12 la ngay that 20/10/2026", C(d, "KIỀU ANH", "A12").getValue() == serial(2026, 10, 20) and C(d, "KIỀU ANH", "A12").getType().value == "VALUE")
    kiem("A4. Thong ke Kieu Anh thang 10 = 12 manh (truoc sua la 11)", C(d, TK, "N14").getValue() == 12, C(d, TK, "N14").getValue())
    kiem("A5. Kieu Anh thang 10: dui 545.1, can 537.5", abs(C(d, TK, "O14").getValue() - 545.1) < 1e-6 and abs(C(d, TK, "P14").getValue() - 537.5) < 1e-6, (C(d, TK, "O14").getValue(), C(d, TK, "P14").getValue()))
    kiem("A6. Nam thong ke o A3 = 2026", C(d, TK, "A3").getValue() == 2026)
    kiem("A7. B2 het la o nam (trong)", C(d, TK, "B2").getString() == "")
    kiem("A8. Tuan Hoa thang 8: 106 manh, thang 11: 48 manh", C(d, TK, "B12").getValue() == 106 and C(d, TK, "B15").getValue() == 48, (C(d, TK, "B12").getValue(), C(d, TK, "B15").getValue()))
    kiem("A9. TTKD tong 8308 manh (khong doi)", C(d, TK, "H17").getValue() == 8308, C(d, TK, "H17").getValue())
    kiem("A10. Tuan Hoa dong Tong B3 = 172, C3 = 8327.1", C(d, "Tuấn Hoa", "B3").getValue() == 172 and abs(C(d, "Tuấn Hoa", "C3").getValue() - 8327.1) < 1e-6)
    err = []
    for n in ["Tuấn Hoa", "TTKD", "KIỀU ANH", TK, "MAU"]:
        sh = d.Sheets.getByName(n)
        cur = sh.createCursor()
        cur.gotoEndOfUsedArea(False)
        rng = sh.getCellRangeByPosition(0, 0, cur.RangeAddress.EndColumn, min(cur.RangeAddress.EndRow, 400))
        for r in range(rng.Rows.Count):
            for c in range(rng.Columns.Count):
                cell = rng.getCellByPosition(c, r)
                if cell.getError() != 0:
                    err.append((n, cell.AbsoluteName, cell.getError()))
    kiem("A11. Khong co o nao bao loi cong thuc (#REF!, #VALUE!...)", not err, err[:5])
    mau = d.Sheets.getByName("MAU")
    dl = mau.getCellRangeByName("A4:E320").getDataArray()
    kiem("A12. MAU trong du lieu: A4:E320 het so", all(x == "" for row in dl for x in row) and mau.getCellRangeByName("B3").getValue() == 0 and mau.getCellRangeByName("M2").getValue() == 0, (mau.getCellRangeByName("B3").getValue(), mau.getCellRangeByName("M2").getValue()))
    d.close(True)

    if os.environ.get("CHI_A"):
        return
    # ================= B. THEM / XOA KHACH =================
    for pwb, pwt, nhan in (("mk123", "mk123", "CO MAT KHAU"), (None, None, "KHONG KHOA"), ("w1", "t2", "HAI MAT KHAU KHAC NHAU")):
        mk = pwb
        suf = "" if pwb is None else ("|" + pwb if pwb == pwt else "|" + pwb + "|" + pwt)
        print(f"\n=== B. Them / xoa khach - {nhan} ===")
        f = os.path.join(TMP, "b.xlsm")
        shutil.copy(SRC, f)
        d = mo(desk, f)
        bat_khoa(d, pwb, pwt)
        d.calculateAll()
        truoc = {k: khoi(d, k) for k in (1, 2, 3)}
        kiem(f"[{nhan}] So khach luc dau = 3, ten dung", goi(d, "T_SoKhoi") == 3 and [goi(d, "T_TenKhoi", i) for i in (1, 2, 3)] == ["Tuấn Hoa", "TTKD", "KIỀU ANH"],
             [goi(d, "T_TenKhoi", i) for i in (1, 2, 3)])
        kiem(f"[{nhan}] Tinh trang khoa luc dau", tinh_trang(d) == ((True, True) if mk else (False, False)), tinh_trang(d))
        cau_hinh = lambda dap=6, hang="", cache="": goi(d, "T_Bat", dap, hang, cache)

        # --- Them: huy bang No
        cau_hinh(7, "Khách Mới|Công ty mới ( KH000001 )|1|1.9"); goi(d, "NutThemKhach")
        kiem(f"[{nhan}] Them: bam No -> khong them gi", ten_sheets(d) == ["Tuấn Hoa", "TTKD", "KIỀU ANH", TK, "MAU"] and goi(d, "T_SoKhoi") == 3, ten_sheets(d))
        kiem(f"[{nhan}] Hop xac nhan co tieu de viet hoa dung dau", "CÔNG TY MỚI ( KH000001 )" in goi(d, "T_NhatKy"), goi(d, "T_NhatKy")[:300])
        # --- ten sai
        for ten_sai, ly in (("KIỀU ANH", "Đã có sheet"), ("kiều anh", "Đã có sheet"), ("A:B", "ký tự"), ("A" * 32, "31 ký tự"), ("MAU", "Đã có sheet"), (TK, "Đã có sheet")):
            cau_hinh(6, f"{ten_sai}|||"); goi(d, "NutThemKhach")
            kiem(f"[{nhan}] Ten khong hop le '{ten_sai[:12]}' bi chan", ly in goi(d, "T_NhatKy") and goi(d, "T_SoKhoi") == 3 and len(ten_sheets(d)) == 5, goi(d, "T_NhatKy")[:200])
        # --- ty le sai
        for hang, lab in (("Khách X||abc|1.9", "chu"), ("Khách X||2|1", "min>=max"), ("Khách X||1|150", "max>100"), ("Khách X||1|", "bo trong max")):
            cau_hinh(6, hang); goi(d, "NutThemKhach")
            kiem(f"[{nhan}] Ty le sai ({lab}) -> chan, khong them", goi(d, "T_SoKhoi") == 3 and len(ten_sheets(d)) == 5, ten_sheets(d))
        # --- mat khau sai (chi khi co khoa)
        if mk:
            cau_hinh(6, "Khách Mới||1|1.9|sai1|sai2|sai3", "sai"); goi(d, "NutThemKhach")
            nk = goi(d, "T_NhatKy")
            kiem(f"[{nhan}] Mat khau sai 3 lan -> khong them, van khoa", nk.count("SAI MẬT KHẨU") == 3 and len(ten_sheets(d)) == 5 and tinh_trang(d) == (True, True), nk[:300])
            cau_hinh(6, "Khách Mới||1|1.9", "sai"); goi(d, "NutThemKhach")
            kiem(f"[{nhan}] Cache mat khau sai + hang doi het -> thoat, khong them", len(ten_sheets(d)) == 5 and tinh_trang(d) == (True, True), ten_sheets(d))

        # --- THEM that (hop le)
        hang = "Khách Mới|Công ty Mới ( KH000001 )|1|1.9" + suf
        cau_hinh(6, hang); goi(d, "NutThemKhach")
        nk = goi(d, "T_NhatKy")
        ten_moi = ["Tuấn Hoa", "TTKD", "KIỀU ANH", "Khách Mới", TK, "MAU"]
        kiem(f"[{nhan}] Them: sheet moi nam truoc Thong ke, MAU van o cuoi", ten_sheets(d) == ten_moi, ten_sheets(d))
        kiem(f"[{nhan}] Them: MAU van an, sheet moi hien", d.Sheets.getByName("MAU").IsVisible is False and d.Sheets.getByName("Khách Mới").IsVisible is True)
        kiem(f"[{nhan}] Them: bao HOAN TAT", "ĐÃ THÊM KHÁCH HÀNG: Khách Mới" in nk, nk[-300:])
        kiem(f"[{nhan}] Them: A1 viet hoa dung dau", C(d, "Khách Mới", "A1").getString() == "CÔNG TY MỚI ( KH000001 )", C(d, "Khách Mới", "A1").getString())
        kiem(f"[{nhan}] Them: J1=1, J2=1.9", C(d, "Khách Mới", "J1").getValue() == 1 and C(d, "Khách Mới", "J2").getValue() == 1.9)
        kiem(f"[{nhan}] Them: sheet moi trong du lieu", C(d, "Khách Mới", "A4").getString() == "" and C(d, "Khách Mới", "B3").getValue() == 0)
        kiem(f"[{nhan}] Them: cong thuc F4/G4 con", "C4-D4" in C(d, "Khách Mới", "F4").getFormula() and "F4/C4" in C(d, "Khách Mới", "G4").getFormula(), C(d, "Khách Mới", "F4").getFormula())
        kiem(f"[{nhan}] Them: khoa lai nhu luc dau (file, thong ke) + sheet moi", tinh_trang(d) == ((True, True) if mk else (False, False)) and d.Sheets.getByName("Khách Mới").isProtected() == bool(mk), (tinh_trang(d), d.Sheets.getByName("Khách Mới").isProtected()))
        kiem(f"[{nhan}] Them: bang thong ke co 4 khach, khoi 4 ten dung", goi(d, "T_SoKhoi") == 4 and goi(d, "T_TenKhoi", 4) == "Khách Mới", (goi(d, "T_SoKhoi"), goi(d, "T_TenKhoi", 4)))
        kiem(f"[{nhan}] Them: tieu de khoi 4 = KHÁCH MỚI, nhan khoang chap nhan", C(d, TK, "T3").getString() == "KHÁCH MỚI" and "Khách Mới" in C(d, TK, "U2").getString(), (C(d, TK, "T3").getString(), C(d, TK, "U2").getString()))
        kiem(f"[{nhan}] Them: tieu de cot khoi 4 giong khoi 3", [C(d, TK, f"{c}4").getString() for c in "TUVWXY"] == [C(d, TK, f"{c}4").getString() for c in "NOPQRS"], [C(d, TK, f"{c}4").getString() for c in "TUVWXY"])
        kiem(f"[{nhan}] Them: khoi 1-3 giu nguyen so lieu", all(khoi(d, k) == truoc[k] for k in (1, 2, 3)))
        kiem(f"[{nhan}] Them: nguong E2/F2 khoi moi lay tu sheet moi", C(d, TK, "W2").getValue() == 1 and C(d, TK, "X2").getValue() == 1.9, (C(d, TK, "W2").getValue(), C(d, TK, "X2").getValue()))
        kiem(f"[{nhan}] Them: nam A3 van la 2026", C(d, TK, "A3").getValue() == 2026)

        # --- nhap lieu giong KIEU ANH vao sheet moi -> khoi 4 phai bang khoi 3
        ka = d.Sheets.getByName("KIỀU ANH")
        rows = []
        for r in range(3, 16):
            a = ka.getCellByPosition(0, r)
            if a.getType().value == "VALUE" and a.getValue() > 0:
                rows.append((a.getValue(), ka.getCellByPosition(1, r).getValue(), ka.getCellByPosition(2, r).getValue(), ka.getCellByPosition(3, r).getValue()))
        # bo khoa tam thoi de nhap (thu cong)
        km = d.Sheets.getByName("Khách Mới")
        if mk:
            km.unprotect(pwt)
        do_nhap(d, "Khách Mới", rows)
        if mk:
            km.protect(pwt)
        d.calculateAll()
        k3, k4 = khoi(d, 3), khoi(d, 4)
        kiem(f"[{nhan}] Khoi moi (cung du lieu Kieu Anh) = khoi Kieu Anh: ca 13 dong x 6 cot", k3 == k4 and len(rows) == 12, [(a, b) for a, b in zip(k3, k4) if a != b][:2])
        kiem(f"[{nhan}] Khoi moi: thang 10 = 12 manh, dong Ca nam co so", k4[9][0] == 12 and k4[12][0] == 12, (k4[9], k4[12]))
        kiem(f"[{nhan}] Khoi moi: so ngay to do (1 ngay 14/10 ty le 1.93 > 1.9)", k4[12][5] == 1 and k3[12][5] == 1, (k4[12], k3[12]))

        # --- dinh dang khoi moi
        shtk = d.Sheets.getByName(TK)
        def style_of(a):
            return shtk.getCellRangeByName(a)
        kiem(f"[{nhan}] Khoi moi: gop o tieu de T3:Y3 va nhan U2:V2", style_of("T3").getIsMerged() and style_of("U2").getIsMerged(), (style_of("T3").getIsMerged(), style_of("U2").getIsMerged()))
        kiem(f"[{nhan}] Khoi moi: nen/phong tieu de giong khoi 3", style_of("T3").CellBackColor == style_of("N3").CellBackColor and style_of("T4").CellBackColor == style_of("N4").CellBackColor, (style_of("T3").CellBackColor, style_of("N3").CellBackColor))
        kiem(f"[{nhan}] Khoi moi: do rong cot bang khoi 3", shtk.Columns.getByIndex(19).Width == shtk.Columns.getByIndex(13).Width, (shtk.Columns.getByIndex(19).Width, shtk.Columns.getByIndex(13).Width))
        # (LibreOffice khong ho tro Range.FormatConditions cua VBA -> chi kiem tra macro bao loi nhe va van chay tiep)
        kiem(f"[{nhan}] To mau tu dong: LibreOffice khong chay duoc -> macro ghi log va bao LUU Y, khong dung giua chung", "LƯU Ý: chưa tự cài được màu đỏ" in nk, nk[-300:])
        kiem(f"[{nhan}] Khach cu: luat to do van con (R, S)", shtk.getCellRangeByName("R5").ConditionalFormat.getCount() >= 1 and shtk.getCellRangeByName("S5").ConditionalFormat.getCount() >= 1)

        # --- them khach thu 2 (de thay noi tiep cot dung)
        hang = "Khách Hai||0.5|0.9" + suf
        cau_hinh(6, hang); goi(d, "NutThemKhach")
        kiem(f"[{nhan}] Them khach thu 5: noi tiep cot AA, tieu de dung", goi(d, "T_SoKhoi") == 5 and goi(d, "T_TenKhoi", 5) == "Khách Hai" and C(d, TK, "Z3").getString() == "KHÁCH HAI" and C(d, TK, "Z3").getIsMerged(), (goi(d, "T_SoKhoi"), C(d, TK, "Z3").getString()))
        kiem(f"[{nhan}] Khach thu 5: A1 = ten ngan viet hoa (de trong tieu de), nguong 0.5/0.9", C(d, "Khách Hai", "A1").getString() == "KHÁCH HAI" and C(d, "Khách Hai", "J1").getValue() == 0.5 and C(d, "Khách Hai", "J2").getValue() == 0.9, C(d, "Khách Hai", "A1").getString())
        kiem(f"[{nhan}] Khach 4 van dung sau khi them khach 5", khoi(d, 4) == k4)

        # --- XOA
        cau_hinh(7, "2"); goi(d, "NutXoaKhach")
        kiem(f"[{nhan}] Xoa: bam No -> khong xoa", goi(d, "T_SoKhoi") == 5 and "TTKD" in ten_sheets(d), ten_sheets(d))
        nk = goi(d, "T_NhatKy")
        kiem(f"[{nhan}] Hop xoa co danh sach 1-5, ghi so ngay du lieu", "1.  Tuấn Hoa" in nk and "5.  Khách Hai" in nk and "đang có 121 ngày số liệu" in nk, nk[:400])
        for sai in ("0", "6", "abc", "1.5", "-1", ""):
            cau_hinh(6, sai); goi(d, "NutXoaKhach")
            kiem(f"[{nhan}] Xoa: go sai '{sai}' -> khong xoa", goi(d, "T_SoKhoi") == 5 and len(ten_sheets(d)) == 7, ten_sheets(d))
        truoc_x = {k: khoi(d, k) for k in (1, 2, 3, 4, 5)}
        hang = "2" + suf
        cau_hinh(6, hang); goi(d, "NutXoaKhach")
        nk = goi(d, "T_NhatKy")
        kiem(f"[{nhan}] Xoa TTKD: sheet bien mat", "TTKD" not in ten_sheets(d) and len(ten_sheets(d)) == 6, ten_sheets(d))
        kiem(f"[{nhan}] Xoa TTKD: con 4 khach, thu tu Tuan Hoa, Kieu Anh, Khach Moi, Khach Hai", goi(d, "T_SoKhoi") == 4 and [goi(d, "T_TenKhoi", i) for i in (1, 2, 3, 4)] == ["Tuấn Hoa", "KIỀU ANH", "Khách Mới", "Khách Hai"], [goi(d, "T_TenKhoi", i) for i in (1, 2, 3, 4)])
        kiem(f"[{nhan}] Xoa TTKD: khoi cua khach khac giu nguyen so lieu", khoi(d, 1) == truoc_x[1] and khoi(d, 2) == truoc_x[3] and khoi(d, 3) == truoc_x[4] and khoi(d, 4) == truoc_x[5])
        kiem(f"[{nhan}] Xoa TTKD: khoa lai nhu cu", tinh_trang(d) == ((True, True) if mk else (False, False)), tinh_trang(d))
        kiem(f"[{nhan}] Xoa TTKD: bao HOAN TAT", "ĐÃ XÓA KHÁCH HÀNG: TTKD" in nk, nk[-200:])
        # khong con #REF!
        err = []
        sh = d.Sheets.getByName(TK)
        for r in range(0, 17):
            for c in range(0, 25):
                cell = sh.getCellByPosition(c, r)
                if cell.getError() != 0 or "#REF" in cell.getFormula():
                    err.append(cell.AbsoluteName)
        kiem(f"[{nhan}] Xoa TTKD: sheet thong ke khong co #REF!", not err, err[:5])
        kiem(f"[{nhan}] Xoa TTKD: nam A3 van 2026, sheet thong ke van tinh", C(d, TK, "A3").getValue() == 2026 and C(d, TK, "A17").getString() == "Cả năm")
        # xoa khach dau (Tuan Hoa) - kiem tra nam khong mat
        hang = "1" + suf
        cau_hinh(6, hang); goi(d, "NutXoaKhach")
        kiem(f"[{nhan}] Xoa khach dau (Tuan Hoa): con 3, nam A3 van 2026, khong #REF!", goi(d, "T_SoKhoi") == 3 and C(d, TK, "A3").getValue() == 2026 and all(sh.getCellByPosition(c, r).getError() == 0 for r in range(0, 17) for c in range(0, 20)) and goi(d, "T_TenKhoi", 1) == "KIỀU ANH", (goi(d, "T_SoKhoi"), goi(d, "T_TenKhoi", 1)))
        kiem(f"[{nhan}] Xoa khach dau: Kieu Anh thang 10 van 12 manh", C(d, TK, "B14").getValue() == 12, C(d, TK, "B14").getValue())
        # xoa cho den khi con 1
        for _ in range(2):
            cau_hinh(6, "1" + suf); goi(d, "NutXoaKhach")
        kiem(f"[{nhan}] Xoa tiep: con 1 khach", goi(d, "T_SoKhoi") == 1 and len(ten_sheets(d)) == 3, ten_sheets(d))
        cau_hinh(6, "1"); goi(d, "NutXoaKhach")
        kiem(f"[{nhan}] Con 1 khach -> khong cho xoa", goi(d, "T_SoKhoi") == 1 and "Chỉ còn 1 khách hàng" in goi(d, "T_NhatKy"), goi(d, "T_NhatKy")[:200])
        kiem(f"[{nhan}] Xong het: khoa dung nhu cu", tinh_trang(d) == ((True, True) if mk else (False, False)), tinh_trang(d))
        d.close(True)

    # ================= C. Ham tien ich =================
    print("\n=== C. Tien ich ===")
    f = os.path.join(TMP, "c.xlsm")
    shutil.copy(SRC, f)
    d = mo(desk, f)
    for a, b in (("Tuấn Hoa", "TUẤN HOA"), ("kiều anh", "KIỀU ANH"), ("Đặng Thị Ngọc Ánh", "ĐẶNG THỊ NGỌC ÁNH"), ("công ty TNHH ( KH003440 )", "CÔNG TY TNHH ( KH003440 )"),
                 ("ưu ơn ĩ ũ ă ê ô ạ ặ ề ổ ữ ỹ ỵ", "ƯU ƠN Ĩ Ũ Ă Ê Ô Ạ Ặ Ề Ổ Ữ Ỹ Ỵ")):
        kiem(f"[Hoa] '{a}' -> '{b}'", goi(d, "T_Hoa", a) == b, goi(d, "T_Hoa", a))
    d.close(True)


def main():
    port = 2014
    prof = os.path.join(TMP, "lo_profile_test")
    proc = subprocess.Popen(
        ["soffice", "--headless", "--norestore", "--nologo", f"-env:UserInstallation=file://{prof}",
         f"--accept=socket,host=localhost,port={port};urp;"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    desk = None
    try:
        local = uno.getComponentContext()
        res = local.ServiceManager.createInstanceWithContext("com.sun.star.bridge.UnoUrlResolver", local)
        ctx = None
        for _ in range(60):
            try:
                ctx = res.resolve(f"uno:socket,host=localhost,port={port};urp;StarOffice.ComponentContext")
                break
            except Exception:
                time.sleep(1)
        desk = ctx.ServiceManager.createInstanceWithContext("com.sun.star.frame.Desktop", ctx)
        chay(desk)
    finally:
        try:
            desk.terminate()
        except Exception:
            pass
        time.sleep(1)
        proc.terminate()
    loi = [k for k in KQ if not k[1]]
    print(f"\nTONG: {len(KQ) - len(loi)}/{len(KQ)} dat")
    sys.exit(1 if loi else 0)


if __name__ == "__main__":
    main()
