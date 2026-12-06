"""Tạo vbaProject.bin bằng LibreOffice (UNO). Dùng: python3 make_vba_stub.py code_da_doi.bas vbaProject.bin"""
import sys, os, time, subprocess, zipfile, uno
from com.sun.star.beans import PropertyValue
src, outbin = sys.argv[1], sys.argv[2]
code = open(src, encoding="utf-8").read().replace("\r\n","\n").replace("\n","\r\n") if False else open(src, encoding="utf-8").read()
tmp = os.path.dirname(os.path.abspath(outbin)); stub = os.path.join(tmp, "stub.xlsm")
p = subprocess.Popen(["soffice","--headless","--norestore","--accept=socket,host=localhost,port=2002;urp;"],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
ctx=None
for _ in range(60):
    try:
        local = uno.getComponentContext()
        resolver = local.ServiceManager.createInstanceWithContext("com.sun.star.bridge.UnoUrlResolver", local)
        ctx = resolver.resolve("uno:socket,host=localhost,port=2002;urp;StarOffice.ComponentContext"); break
    except Exception: time.sleep(1)
assert ctx, "không kết nối được LibreOffice"
smgr = ctx.ServiceManager
desktop = smgr.createInstanceWithContext("com.sun.star.frame.Desktop", ctx)
def pv(n,v):
    x=PropertyValue(); x.Name=n; x.Value=v; return x
doc = desktop.loadComponentFromURL("private:factory/scalc","_blank",0,(pv("Hidden",True),))
sheets = doc.Sheets
names=["Sheet1","Sheet2","Sheet3","Sheet4","Sheet5","Sheet6","Sheet7"]
sheets.getByIndex(0).Name="Sheet1"
for i,n in enumerate(names[1:],1): sheets.insertNewByName(n,i)
bl = doc.BasicLibraries
bl.createLibrary("VBAProject")
lib = bl.getByName("VBAProject")
try: bl.VBACompatibilityMode=True
except Exception as e: print("VBACompat bl:",e)
try: lib.VBACompatibilityMode=True
except Exception as e: print("VBACompat lib:",e)
try: bl.ProjectName="VBAProject"
except Exception as e: print("ProjectName:",e)
def info(t,obj):
    mi = uno.createUnoStruct("com.sun.star.script.ModuleInfo"); mi.ModuleType=t; mi.ModuleObject=obj; return mi
lib.insertByName("ThisWorkbook","Option VBASupport 1\n" if False else "")
try: lib.insertModuleInfo("ThisWorkbook", info(4, doc))
except Exception as e: print("info TW:",e)
for i,n in enumerate(names):
    lib.insertByName(n,"")
    try: lib.insertModuleInfo(n, info(4, sheets.getByIndex(i)))
    except Exception as e: print("info",n,e)
lib.insertByName("Module1", code)
try: lib.insertModuleInfo("Module1", info(1, None))
except Exception as e: print("info M1:",e)
if os.path.exists(stub): os.remove(stub)
doc.storeToURL("file://"+stub,(pv("FilterName","Calc MS Excel 2007 VBA XML"),))
doc.close(True)
try: desktop.terminate()
except Exception: pass
p.wait(timeout=30)
z=zipfile.ZipFile(stub); print([n for n in z.namelist() if "vba" in n.lower()])
open(outbin,"wb").write(z.read("xl/vbaProject.bin")); print("ok",outbin,os.path.getsize(outbin))
