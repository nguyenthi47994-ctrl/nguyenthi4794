"""Kiem tra macro bang LibreOffice (khong phai Excel that).
Chay sau:  python3 build.py --test   ->  python3 kiem_tra_lo.py
"""
import os
import re
import shutil
import subprocess
import sys
import time
import zipfile

import uno
from com.sun.star.beans import PropertyValue

TMP = os.environ.get("BUILD_TMP", "/tmp/build_bb")
SRC = os.path.join(TMP, "Theo_doi_Bien_ban_v1.3_TEST.xlsm")
KQ = []


def pv(n, v):
    p = PropertyValue()
    p.Name, p.Value = n, v
    return p


def bien_the(dst, bo_khoa=True):
    """Ban sao dung de thu: bo bao ve sheet (de LibreOffice tu dat mat khau thu)."""
    tmp = dst + ".dir"
    if os.path.exists(tmp):
        shutil.rmtree(tmp)
    with zipfile.ZipFile(SRC) as z:
        z.extractall(tmp)
        ten = z.namelist()
    p = os.path.join(tmp, "xl/worksheets/sheet2.xml")
    s = open(p, encoding="utf8").read()
    s = re.sub(r"<sheetProtection [^>]*/>", "", s)
    open(p, "w", encoding="utf8").write(s)
    if os.path.exists(dst):
        os.remove(dst)
    with zipfile.ZipFile(dst, "w", zipfile.ZIP_DEFLATED) as z:
        z.write(os.path.join(tmp, "[Content_Types].xml"), "[Content_Types].xml")
        for n in ten:
            if n != "[Content_Types].xml" and not n.endswith("/"):
                z.write(os.path.join(tmp, n), n)
    shutil.rmtree(tmp)


def kiem(ten, dieu_kien, chi_tiet=""):
    KQ.append((ten, bool(dieu_kien), chi_tiet))
    print(("  DAT   " if dieu_kien else "  LOI   ") + ten + ("" if dieu_kien else "   <-- " + str(chi_tiet)))


def main():
    port = 2004
    prof = os.path.join(TMP, "lo_profile_test")
    proc = subprocess.Popen(
        ["soffice", "--headless", "--norestore", "--nologo", f"-env:UserInstallation=file://{prof}",
         f"--accept=socket,host=localhost,port={port};urp;"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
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


DATA = [
    # hang: (ngay, khach, mat hang, E, F, G, H, I)
    (8, 46357, "KH A", "MH1", 1, None, None, None, None),
    (9, 46355, "KH B", "MH2", 1, None, None, 1, None),
    (10, 46356, "KH C", "MH3", 1, None, None, None, 2),
    (11, 46357, "KH D", "MH4", None, 1, None, None, None),
    (12, 46355, "KH E", "MH5", None, None, None, None, 1),
    (13, 46356, "KH F", "MH6", None, None, 1, None, None),
    (14, 46357, "KH G", "MH7", 1, None, None, None, 3),
    (16, 46355, "KH H", "MH8", None, None, None, 1, None),
]


def nap_du_lieu(sh):
    for r in range(8, 30):
        for c in range(2, 11):
            sh.getCellByPosition(c - 1, r - 1).clearContents(1 | 2 | 4 | 16)
    for (r, ngay, kh, mh, e, f, g, h, i) in DATA:
        sh.getCellByPosition(1, r - 1).setValue(ngay)
        sh.getCellByPosition(2, r - 1).setString(kh)
        sh.getCellByPosition(3, r - 1).setString(mh)
        for k, v in enumerate((e, f, g, h, i)):
            if v is not None:
                sh.getCellByPosition(4 + k, r - 1).setValue(v)


def mo(desk, duong_dan):
    return desk.loadComponentFromURL("file://" + duong_dan, "_blank", 0,
                                     (pv("Hidden", True), pv("MacroExecutionMode", 4)))


def goi(d, ten, *args):
    sp = d.getScriptProvider()
    s = sp.getScript(f"vnd.sun.star.script:VBAProject.Module1.{ten}?language=Basic&location=document")
    return s.invoke(args, (), ())[0]


def khach(d, r):
    return goi(d, "T_Dong", r).split("|")[2]


def danh_sach_khach(d, tu=8, den=20):
    return [khach(d, r) for r in range(tu, den + 1) if khach(d, r)]


def an_ds(d):
    s = goi(d, "T_An")
    return [int(x) for x in s.split(",") if x]


def chay_file_that(desk):
    """Mo dung file giao cho Thi (khoa sheet, khong mat khau) va chay 3 nut."""
    print("\n=== FILE THAT (khoa sheet, KHONG mat khau) ===")
    f = os.path.join(TMP, "file_that.xlsm")
    shutil.copy(SRC, f)
    d = mo(desk, f)
    ten = "FILE THAT"
    kiem(f"[{ten}] Sheet dang khoa luc mo", goi(d, "T_KhoaSheet") is True)
    goi(d, "T_Bat", 6, "5", "", False); goi(d, "NutLoc")
    nk = goi(d, "T_NhatKy")
    hien = [r for r in range(8, 21) if r not in an_ds(d)]
    kiem(f"[{ten}] Loc 5 (Hoan Thanh): khong hoi mat khau, chi hien dong 10,11", "MẬT KHẨU" not in nk and hien == [10, 11], (hien, nk[:100]))
    goi(d, "T_Bat", 6, "", "", False); goi(d, "NutBoLocSapXep")
    kiem(f"[{ten}] Bo loc: hien het, khong hoi mat khau", an_ds(d) == [] and "NHẬP MẬT KHẨU" not in goi(d, "T_NhatKy"))
    ds0 = danh_sach_khach(d, 8, 25)
    goi(d, "T_Bat", 6, "", "", False); goi(d, "NutXoaHoanThanh")
    ds1 = danh_sach_khach(d, 8, 25)
    nk = goi(d, "T_NhatKy")
    kiem(f"[{ten}] Xoa: hop thoai ghi 2 dong, con 8 dong", "SẼ XÓA 2 DÒNG" in nk and len(ds0) == 10 and len(ds1) == 8, (len(ds0), len(ds1), nk[:150]))
    kiem(f"[{ten}] Sau khi chay sheet van KHOA", goi(d, "T_KhoaSheet") is True)
    d.close(True)


def chay(desk):
    chay_file_that(desk)
    for mk, ten in (("abc123", "CO MAT KHAU"), (None, "KHONG KHOA")):
        print(f"\n=== Sheet {ten} ===")
        f = os.path.join(TMP, "bien_the.xlsm")
        bien_the(f)
        d = mo(desk, f)
        sh = d.Sheets.getByName("Theo dõi biên bản")
        nap_du_lieu(sh)
        if mk:
            sh.protect(mk)
        T_BAT = lambda dap_an=6, chu="", mkcache=mk or "", co=bool(mk): goi(d, "T_Bat", dap_an, chu, mkcache, co)

        # --- STT
        s15 = goi(d, "T_Dong", 15).split("|")[0]
        s16 = goi(d, "T_Dong", 16).split("|")[0]
        kiem(f"[{ten}] STT bo qua dong trong: dong 15 trong, dong 16 = 8", s15 == "" and s16 == "8", (s15, s16))

        # --- Loc
        T_BAT(chu="5"); goi(d, "NutLoc")
        hien = [r for r in range(8, 21) if r not in an_ds(d)]
        kiem(f"[{ten}] Loc 5 (Hoan Thanh): chi hien dong 10,12,14", hien == [10, 12, 14], hien)
        kiem(f"[{ten}] Loc xong sheet khoa lai dung nhu cu", goi(d, "T_KhoaSheet") == bool(mk))
        T_BAT(chu="6"); goi(d, "NutLoc")
        an = an_ds(d)
        kiem(f"[{ten}] Loc 6 (Chua hoan thanh): an dong 10,12,14", [r for r in an if r < 30] == [10, 12, 14], an[:10])
        T_BAT(chu="1"); goi(d, "NutLoc")
        hien = [r for r in range(8, 21) if r not in an_ds(d)]
        kiem(f"[{ten}] Loc 1 (Dua ky): hien 8,9,10,14", hien == [8, 9, 10, 14], hien)
        T_BAT(chu="9"); goi(d, "NutLoc")
        hien = [r for r in range(8, 21) if r not in an_ds(d)]
        kiem(f"[{ten}] Go 9 -> bao loi, giu nguyen loc cu", hien == [8, 9, 10, 14] and "GÕ SAI" in goi(d, "T_NhatKy"))
        T_BAT(chu=""); goi(d, "NutLoc")
        hien = [r for r in range(8, 21) if r not in an_ds(d)]
        kiem(f"[{ten}] Bo trong/Cancel -> khong doi gi", hien == [8, 9, 10, 14])
        T_BAT(chu="abc"); goi(d, "NutLoc")
        kiem(f"[{ten}] Go chu -> bao loi", "GÕ SAI" in goi(d, "T_NhatKy"))

        # --- Bo loc + sap xep
        T_BAT(dap_an=7); goi(d, "NutBoLocSapXep")
        hien = [r for r in range(8, 21) if r not in an_ds(d)]
        kiem(f"[{ten}] Bo loc: bam No -> khong doi gi", hien == [8, 9, 10, 14] and khach(d, 8) == "KH A")
        T_BAT(dap_an=6); goi(d, "NutBoLocSapXep")
        kiem(f"[{ten}] Bo loc: bam Yes -> hien het dong", an_ds(d) == [], an_ds(d)[:10])
        ds = danh_sach_khach(d)
        kiem(f"[{ten}] Sap xep theo ngay cu->moi, cung ngay giu thu tu", ds == ["KH B", "KH E", "KH H", "KH C", "KH F", "KH A", "KH D", "KH G"], ds)
        kiem(f"[{ten}] Dong trong dung cuoi bang", khach(d, 16) == "" and khach(d, 15) == "KH G")
        nk = goi(d, "T_NhatKy")
        kiem(f"[{ten}] Hop thoai co chu Viet dung dau", "XÁC NHẬN - BỎ LỌC & SẮP XẾP" in nk and "NGÀY" in nk, nk[:200])
        kiem(f"[{ten}] Sau bo loc sheet van khoa dung", goi(d, "T_KhoaSheet") == bool(mk))

        # --- Xoa hoan thanh
        ds_truoc = danh_sach_khach(d)
        T_BAT(dap_an=7); goi(d, "NutXoaHoanThanh")
        kiem(f"[{ten}] Xoa: bam No -> du lieu y nguyen", danh_sach_khach(d) == ds_truoc)
        nk = goi(d, "T_NhatKy")
        kiem(f"[{ten}] Hop thoai xoa ghi dung 3 dong", "SẼ XÓA 3 DÒNG" in nk and "KH C" in nk and "KH E" in nk and "KH G" in nk and "KH A" not in nk, nk[:300])
        sao_luu = os.path.join(TMP, "Sao_luu")
        if os.path.isdir(sao_luu):
            shutil.rmtree(sao_luu)
        T_BAT(dap_an=6); goi(d, "NutXoaHoanThanh")
        ds = danh_sach_khach(d)
        kiem(f"[{ten}] Xoa: con dung 5 dong, xep lien nhau theo ngay", ds == ["KH B", "KH H", "KH F", "KH A", "KH D"], ds)
        kiem(f"[{ten}] Xoa: cac dong 8-12 co du lieu, 13+ trong", all(khach(d, r) for r in range(8, 13)) and not any(khach(d, r) for r in range(13, 21)))
        files = os.listdir(sao_luu) if os.path.isdir(sao_luu) else []
        kiem(f"[{ten}] Co file sao luu trong Sao_luu", len(files) == 1 and files[0].endswith(".xlsm"), files)
        kiem(f"[{ten}] Xoa xong sheet van khoa dung", goi(d, "T_KhoaSheet") == bool(mk))
        T_BAT(dap_an=6); goi(d, "NutXoaHoanThanh")
        kiem(f"[{ten}] Xoa lan 2 -> bao khong co dong nao Hoan Thanh", "KHÔNG CÓ DÒNG NÀO HOÀN THÀNH" in goi(d, "T_NhatKy"))
        # du lieu cac cot khac con nguyen
        dong = goi(d, "T_Dong", 8).split("|")
        kiem(f"[{ten}] Dong 8 (KH B) giu nguyen so lieu: E=1,H=1", dong[4] == "1" and dong[7] == "1" and dong[8] == "", dong)

        if mk:
            # --- mat khau cache sai -> hoi lai
            T_BAT(dap_an=6, chu="abc123", mkcache="sai", co=True); goi(d, "NutBoLocSapXep")
            nk = goi(d, "T_NhatKy")
            kiem(f"[{ten}] Cache mat khau sai -> hoi mat khau, go dung chay tiep", "NHẬP MẬT KHẨU SHEET" in nk and "HOÀN TẤT" in nk and goi(d, "T_KhoaSheet"), nk[:200])
            T_BAT(dap_an=6, chu="", mkcache="sai", co=True); goi(d, "NutXoaHoanThanh")
            kiem(f"[{ten}] Khong nhap mat khau -> thoat, sheet van khoa", goi(d, "T_KhoaSheet"))
            T_BAT(dap_an=6, chu="saiot", mkcache="sai", co=True); goi(d, "NutBoLocSapXep")
            nk = goi(d, "T_NhatKy")
            kiem(f"[{ten}] Go sai 3 lan -> bao SAI MAT KHAU, sheet van khoa", nk.count("SAI MẬT KHẨU") == 3 and goi(d, "T_KhoaSheet"), nk[:300])
            # kiem tra tuy chon khoa sau khi khoa lai
            xl = os.path.join(TMP, "sau_khoa.xlsx")
            d.storeToURL("file://" + xl, (pv("FilterName", "Calc MS Excel 2007 XML"),))
            with zipfile.ZipFile(xl) as z:
                s = z.read("xl/worksheets/sheet2.xml").decode("utf8")
            m = re.search(r"<sheetProtection [^>]*/>", s)
            print("   sheetProtection sau khi khoa lai:", m.group(0)[:300] if m else None)

        # --- STT tinh lai khi xoa nguyen dong (Thi xoa dong bang tay)
        if mk:
            sh.unprotect(mk)
        sh.Rows.removeByIndex(9, 1)      # xoa dong 10
        if mk:
            sh.protect(mk)
        stt = [goi(d, "T_Dong", r).split("|")[0] for r in range(8, 14)]
        kiem(f"[{ten}] Xoa dong 10: STT tinh lai 1,2,3,4", stt == ["1", "2", "3", "4", "", ""], stt)
        kiem(f"[{ten}] Sau khi xoa 1 dong, hang cuoi bang = 1006", goi(d, "T_Cuoi") == 1006, goi(d, "T_Cuoi"))
        T_BAT(dap_an=6); goi(d, "NutBoLocSapXep")
        stt2 = [goi(d, "T_Dong", r).split("|")[0] for r in range(8, 14)]
        kiem(f"[{ten}] Bo loc + sap xep sau khi xoa dong van chay, STT lien so", "HOÀN TẤT" in goi(d, "T_NhatKy") and stt2 == ["1", "2", "3", "4", "", ""], stt2)
        d.close(True)


if __name__ == "__main__":
    main()
