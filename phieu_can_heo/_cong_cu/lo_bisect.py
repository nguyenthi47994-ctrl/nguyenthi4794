import uno, sys, time, subprocess, os, tempfile, re
from com.sun.star.beans import PropertyValue
def P(n,v):
    p=PropertyValue(); p.Name=n; p.Value=v; return p
prof=tempfile.mkdtemp()
proc=subprocess.Popen(['soffice','--headless','--norestore','-env:UserInstallation='+uno.systemPathToFileUrl(prof),'--accept=socket,host=localhost,port=2102;urp;'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
for i in range(120):
    try:
        lc=uno.getComponentContext()
        ctx=lc.ServiceManager.createInstanceWithContext("com.sun.star.bridge.UnoUrlResolver",lc).resolve("uno:socket,host=localhost,port=2102;urp;StarOffice.ComponentContext");break
    except Exception: time.sleep(0.5)
desk=ctx.ServiceManager.createInstanceWithContext("com.sun.star.frame.Desktop",ctx)
doc=desk.loadComponentFromURL(uno.systemPathToFileUrl(os.path.abspath(sys.argv[1])),"_blank",0,(P("Hidden",True),P("MacroExecutionMode",4)))
lib=doc.BasicLibraries.getByName("VBAProject")
src=open(sys.argv[2]).read()
# chia theo tung thu tuc
blocks=re.split(r'(?m)^(?=(?:Public |Private )?(?:Sub|Function) )',src)
head=blocks[0]
sp=doc.getScriptProvider()
k=0
def test(code):
    global k; k+=1
    name="T%d"%k
    lib.insertByName(name,"Option VBASupport 1\n"+code+"\nSub ZZ()\nEnd Sub\n")
    try:
        sp.getScript("vnd.sun.star.script:VBAProject.%s.ZZ?language=Basic&location=document"%name).invoke((),(),()); return True
    except Exception as e: return str(e).split("\n")[0][:150]+" | "+" ".join(str(e).split("\n")[1:4])[:200]
print("ctrl:",test("Sub A1()\nEnd Sub\n"));print("ctrl2:",test("Sub A1()\nEnd Sub\n"));print("head:",test(head));print("head:",test(head))
for b in blocks[1:]:
    print(test(head+b),test(head+b), b.split("\n")[0])
doc.close(True); proc.kill()
