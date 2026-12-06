# -*- coding: utf-8 -*-
"""Dung LibreOffice tao xl/vbaProject.bin tu file .bas
Chay: python3 lo_vba.py <file.bas> <vbaProject.bin ra>"""
MODNAME = "TangCa"
import sys, os, time, subprocess, tempfile, zipfile, uno
from com.sun.star.beans import PropertyValue
from com.sun.star.script import ModuleInfo


def P(n, v):
    p = PropertyValue(); p.Name = n; p.Value = v; return p


def main(bas, out_bin, port=2002):
    tmp = tempfile.mkdtemp()
    import openpyxl
    src = os.path.join(tmp, "t.xlsx"); dst = os.path.join(tmp, "t.xlsm")
    openpyxl.Workbook().save(src)
    lock = os.path.expanduser("~/.config/libreoffice/4/.lock")
    if os.path.exists(lock):
        os.remove(lock)
    proc = subprocess.Popen(["soffice", "--headless", "--norestore", "--nologo",
                             f"--accept=socket,host=localhost,port={port};urp;"],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        ctx = None
        for _ in range(60):
            try:
                local = uno.getComponentContext()
                res = local.ServiceManager.createInstanceWithContext("com.sun.star.bridge.UnoUrlResolver", local)
                ctx = res.resolve(f"uno:socket,host=localhost,port={port};urp;StarOffice.ComponentContext"); break
            except Exception:
                time.sleep(1)
        desk = ctx.ServiceManager.createInstanceWithContext("com.sun.star.frame.Desktop", ctx)
        doc = desk.loadComponentFromURL(uno.systemPathToFileUrl(src), "_blank", 0, (P("Hidden", True),))
        libs = doc.BasicLibraries
        if not libs.hasByName("Standard"):
            libs.createLibrary("Standard")
        libs.VBACompatibilityMode = True
        libs.ProjectName = "Standard"
        lib = libs.getByName("Standard")
        code = "Option VBASupport 1\n" + open(bas, encoding="ascii").read()
        lib.insertByName(MODNAME, code)
        mi = ModuleInfo(); mi.ModuleType = uno.getConstantByName("com.sun.star.script.ModuleType.NORMAL")
        lib.insertModuleInfo(MODNAME, mi)
        doc.storeToURL(uno.systemPathToFileUrl(dst), (P("FilterName", "Calc MS Excel 2007 VBA XML"),))
        doc.close(True)
        try:
            desk.terminate()
        except Exception:
            pass
    finally:
        try:
            proc.wait(timeout=20)
        except Exception:
            proc.kill()
    with zipfile.ZipFile(dst) as z:
        data = z.read("xl/vbaProject.bin")
    open(out_bin, "wb").write(data)
    print("vbaProject.bin:", len(data), "bytes")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
