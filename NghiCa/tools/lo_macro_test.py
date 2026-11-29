# -*- coding: utf-8 -*-
"""Mở file bằng LibreOffice (chế độ VBA), liệt kê thư viện macro, chạy thử 1 macro không hỏi đáp."""
import sys, time, subprocess, os, uno
from com.sun.star.beans import PropertyValue

path, macro = sys.argv[1], sys.argv[2]
port = 2002
p = subprocess.Popen(["soffice", "--headless", "--invisible", "--norestore",
                      f"--accept=socket,host=localhost,port={port};urp;"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
ctx = None
local = uno.getComponentContext()
resolver = local.ServiceManager.createInstanceWithContext("com.sun.star.bridge.UnoUrlResolver", local)
for i in range(60):
    try:
        ctx = resolver.resolve(f"uno:socket,host=localhost,port={port};urp;StarOffice.ComponentContext"); break
    except Exception:
        time.sleep(0.5)
smgr = ctx.ServiceManager
desktop = smgr.createInstanceWithContext("com.sun.star.frame.Desktop", ctx)
def pv(n, v):
    x = PropertyValue(); x.Name = n; x.Value = v; return x
doc = desktop.loadComponentFromURL(uno.systemPathToFileUrl(os.path.abspath(path)), "_blank", 0,
                                   (pv("Hidden", True), pv("MacroExecutionMode", 4)))
try:
    libs = doc.BasicLibraries
    print("Thu vien:", libs.ElementNames)
    for ln in libs.ElementNames:
        libs.loadLibrary(ln)
        lib = libs.getByName(ln)
        print(" ", ln, "->", lib.ElementNames)
    sp = doc.getScriptProvider()
    lib = [l for l in libs.ElementNames if "mdTienIch" in libs.getByName(l).ElementNames][0]
    url = f"vnd.sun.star.script:{lib}.{macro}?language=Basic&location=document"
    print("Chay:", url)
    try:
        r = sp.getScript(url).invoke((), (), ())
        print("KET QUA: chay xong khong loi", r[0])
    except Exception as e:
        print("LOI KHI CHAY:", str(e)[:1500])
    sel = doc.getCurrentController().getSelection()
    try:
        print("O dang chon:", sel.AbsoluteName)
    except Exception:
        pass
    if len(sys.argv) > 3:
        doc.calculateAll()
        doc.storeToURL(uno.systemPathToFileUrl(os.path.abspath(sys.argv[3])), (pv("FilterName", "Calc MS Excel 2007 XML"),))
        print("Da luu:", sys.argv[3])
finally:
    doc.close(True)
    try: desktop.terminate()
    except Exception: pass
    p.wait(timeout=30)
