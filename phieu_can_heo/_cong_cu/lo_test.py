import uno, sys, time, subprocess, os, tempfile
from com.sun.star.beans import PropertyValue
def P(n,v):
    p=PropertyValue(); p.Name=n; p.Value=v; return p
prof=tempfile.mkdtemp()
proc=subprocess.Popen(['soffice','--headless','--norestore','-env:UserInstallation='+uno.systemPathToFileUrl(prof),'--accept=socket,host=localhost,port=2101;urp;'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
for i in range(120):
    try:
        lc=uno.getComponentContext()
        ctx=lc.ServiceManager.createInstanceWithContext("com.sun.star.bridge.UnoUrlResolver",lc).resolve("uno:socket,host=localhost,port=2101;urp;StarOffice.ComponentContext");break
    except Exception: time.sleep(0.5)
desk=ctx.ServiceManager.createInstanceWithContext("com.sun.star.frame.Desktop",ctx)
doc=desk.loadComponentFromURL(uno.systemPathToFileUrl(os.path.abspath(sys.argv[1])),"_blank",0,(P("Hidden",True),P("MacroExecutionMode",4)))
sp=doc.getScriptProvider()
for m in sys.argv[2:]:
    try:
        s=sp.getScript("vnd.sun.star.script:VBAProject.%s?language=Basic&location=document"%m)
        s.invoke((),(),()); print("OK",m)
    except Exception as e: print("LOI",m,str(e)[:400])
sh=doc.Sheets.getByIndex(0); dp=sh.DrawPage
print("so hinh:",dp.Count,[dp.getByIndex(i).Name for i in range(dp.Count)])
doc.close(True); proc.kill()
