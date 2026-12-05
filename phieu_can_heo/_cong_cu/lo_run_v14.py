"""Chay thu macro v1.3 trong LibreOffice (khoi #If doi thanh ham gia)."""
import uno, sys, time, subprocess, os, tempfile, re, datetime
from com.sun.star.beans import PropertyValue
def P(n,v):
    p=PropertyValue(); p.Name=n; p.Value=v; return p
prof=tempfile.mkdtemp()
proc=subprocess.Popen(['soffice','--headless','--norestore','-env:UserInstallation='+uno.systemPathToFileUrl(prof),'--accept=socket,host=localhost,port=2105;urp;'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
for i in range(120):
    try:
        lc=uno.getComponentContext()
        ctx=lc.ServiceManager.createInstanceWithContext("com.sun.star.bridge.UnoUrlResolver",lc).resolve("uno:socket,host=localhost,port=2105;urp;StarOffice.ComponentContext");break
    except Exception: time.sleep(0.5)
desk=ctx.ServiceManager.createInstanceWithContext("com.sun.star.frame.Desktop",ctx)
doc=desk.loadComponentFromURL(uno.systemPathToFileUrl(os.path.abspath(sys.argv[1])),"_blank",0,(P("Hidden",True),P("MacroExecutionMode",4)))
lib=doc.BasicLibraries.getByName("VBAProject")
def stub(name):
    s=lib.getByName(name)
    s=re.sub(r'(?s)#If VBA7.*?#End If\n','',s)
    s=re.sub(r"(?s)Private Function HopThongBao\(.*?End Function", "Private Function HopThongBao(ByVal NoiDung As String, ByVal TieuDe As String, ByVal Kieu As Long) As Long\n HopThongBao = 6\nEnd Function", s)
    lib.replaceByName(name,s)
for m in ("Module5","Module6","Module7"): stub(m)
s6=lib.getByName("Module6")
s6=s6.replace("If ActiveWindow.Zoom <> ZOOM_FORM Then","If False Then").replace("ZoomTruoc = ActiveWindow.Zoom","ZoomTruoc = 0")
s6=re.sub(r"(?m)^(\s*)ActiveWindow\.\S+ = \S+$", r"\1' (bo khi thu)", s6)
s6=re.sub(r'([\w\.]+\([^()]*(?:\([^()]*\)[^()]*)*\))\.Select', r'NoOp \1', s6)
s6+="\nPrivate Sub NoOp(x)\nEnd Sub\n"
lib.replaceByName("Module6",s6)
s=lib.getByName("Sheet1"); lib.replaceByName("Sheet1",re.sub(r'(?s)#If VBA7.*?#End If\n','',s)+"\nPrivate Function MessageBoxW(a,b,c,d)\n MessageBoxW=6\nEnd Function\n")
sp=doc.getScriptProvider()
def run(m,args=()):
    try:
        r=sp.getScript("vnd.sun.star.script:VBAProject.%s?language=Basic&location=document"%m).invoke(args,(),()); return "OK"
    except Exception as e: return "LOI "+str(e).split("\n")[0][:200]
s1=doc.Sheets.getByIndex(0); s2=doc.Sheets.getByIndex(1)
def hid(sh,r): return not sh.getRows().getByIndex(r-1).IsVisible
def vis(sh,a,b): return [r for r in range(a,b+1) if not hid(sh,r)]
def d(v): return (datetime.date(1899,12,30)+datetime.timedelta(days=v)).strftime("%d/%m/%Y")
ok=0; bad=0
def chk(name,cond,extra=""):
    global ok,bad
    if cond: ok+=1; print("  DAT ",name,extra)
    else: bad+=1; print("  SAI ",name,extra)

m7=lib.getByName("Module7")
m7=m7.replace("Private Function VeChuDummy","")
m7=m7.replace("StrPtr(","(").replace("Application.hWnd","0")
m7+="\nPrivate Function MessageBoxW(a,b,c,d)\n MessageBoxW=7\nEnd Function\n"
m7=m7.replace("Set vr = ActiveWindow.VisibleRange", "Set vr = ws.Range(\"A1:Y40\")")
lib.replaceByName("Module7",m7)
print("== Cau truc")
chk("2 sheet", doc.Sheets.ElementNames==('.','Giấy Nguồn'), doc.Sheets.ElementNames)
chk("sheet in an", not s2.IsVisible)
chk("sheet '.' khoa", s1.isProtected()); chk("sheet in khoa", s2.isProtected())
chk("form an luc mo", vis(s1,61,112)==[], vis(s1,61,112)[:5])
doc.calculateAll()
chk("ngay N+2 (J1=00 -> hom nay+2)", d(s1.getCellRangeByName("G63").getValue())==(datetime.date.today()+datetime.timedelta(2)).strftime("%d/%m/%Y"), d(s1.getCellRangeByName("G63").getValue()))
try:
    s1.unprotect("TOTS"); chk("mat khau cu TOTS bi tu choi", s1.isProtected())
except Exception: chk("mat khau cu TOTS bi tu choi", True)
s1.unprotect("tots"); chk("mat khau tots mo duoc", not s1.isProtected()); s1.protect("tots")

print("== Bam IN GIAY NGUON")
print("  ", run("Module6.MoGiayNguon"))
chk("hien dau form + 1 dong UT + 1 dong DP", vis(s1,61,112)==[61,62,63,64,65,66,86,87,88]+list(range(108,113)), vis(s1,61,112))

print("== Go du lieu (gia lap Enter)")
s1.unprotect("tots")
s1.getCellRangeByName("C66").setString("Trại Đồng Nai 1"); s1.getCellRangeByName("G66").setValue(120); s1.getCellRangeByName("I66").setString("Xe 2 chuyến")
s1.getCellRangeByName("C67").setString("Trại Bình Dương"); s1.getCellRangeByName("G67").setValue(85)
s1.getCellRangeByName("C88").setString("Trại Củ Chi"); s1.getCellRangeByName("G88").setValue(325); s1.getCellRangeByName("I88").setString("Gọi trước")
s1.protect("tots")
# goi FormThayDoi nhu Worksheet_Change
lib.insertByName("TT","Option VBASupport 1\nSub T1()\n Module6.FormThayDoi ThisWorkbook.Worksheets(1).Range(\"G67:H67\")\nEnd Sub\nSub T2()\n Module6.FormThayDoi ThisWorkbook.Worksheets(1).Range(\"I88:M88\")\nEnd Sub\n")
print("  ",run("TT.T1"),run("TT.T2"))
doc.calculateAll()
chk("hien them dong 68 (UT) va 89 (DP)", vis(s1,66,89)==[66,67,68,86,87,88,89], vis(s1,66,89))
chk("so que 325 KHONG bi chia 10", s1.getCellRangeByName("G88").getValue()==325)
chk("tong form = 530", s1.getCellRangeByName("G109").getValue()==530, s1.getCellRangeByName("G109").getString())

print("== Bam IN NGAY")
print("  ", run("Module6.InNgay"))
doc.calculateAll()
rows=[(r, s2.getCellRangeByName("B%d"%r).getString(), s2.getCellRangeByName("C%d"%r).getString(), s2.getCellRangeByName("D%d"%r).getString(), s2.getCellRangeByName("E%d"%r).getString()) for r in list(range(6,9))+list(range(29,31))]
for x in rows: print("    ",x)
chk("to in: UT 2 dong, DP 1 dong", rows[0][2]=="Trại Đồng Nai 1" and rows[1][2]=="Trại Bình Dương" and rows[2][2]=="" and rows[3][2]=="Trại Củ Chi" and rows[4][2]=="")
chk("to in: an dong trong", vis(s2,1,53)==[1,2,3,4,5,6,7,26,27,28,29,49,50,51,52,53], vis(s2,1,53))
chk("to in: tong 530 que", s2.getCellRangeByName("D50").getString()=="530 que", s2.getCellRangeByName("D50").getString())
chk("to in: ngay", s2.getCellRangeByName("B2").getString()==s1.getCellRangeByName("G63").getString(), s2.getCellRangeByName("B2").getString())
chk("sau in: sheet in an lai", not s2.IsVisible)
chk("sau in: form an, giu so lieu", vis(s1,61,112)==[] and s1.getCellRangeByName("C66").getString()=="Trại Đồng Nai 1")
# xuat PDF to in de xem
s2.IsVisible=True
out='/tmp/claude-0/s/386956324203/scratchpad/in_v14.pdf'
fd=P("FilterData",uno.Any("[]com.sun.star.beans.PropertyValue",tuple([P("Selection",s2)])))
doc.storeToURL(uno.systemPathToFileUrl(out),(P("FilterName","calc_pdf_Export"),fd))
s2.IsVisible=False

print("== Chi DP (UT trong)")
s1.unprotect("tots"); s1.getCellRangeByName("C66:M85").clearContents(7); s1.protect("tots")
print("  ", run("Module6.InNgay"))
chk("to in: an ca khoi UT", vis(s2,1,53)==[1,2,3,26,27,28,29,49,50,51,52,53], vis(s2,1,53))

print("== SUA NGAY: ham doc ngay")
m6=lib.getByName("Module6")+"\nPublic Function DN(s)\n Dim d As Date\n If DocNgay(s, d) Then DN = Format(d,\"dd/mm/yyyy\") Else DN = \"SAI\"\nEnd Function\n"
lib.replaceByName("Module6",m6)
f=sp.getScript("vnd.sun.star.script:VBAProject.Module6.DN?language=Basic&location=document")
for t,exp in [("09/12/2026","09/12/2026"),("9-12-26","09/12/2026"),("31/02/2026","SAI"),("abc","SAI"),("1/1/2027","01/01/2027"),("32/1/2026","SAI")]:
    r=f.invoke((t,),(),())[0]; chk("DocNgay %s"%t, r==exp, r)

print("== XOA")
s1.unprotect("tots"); s1.getCellRangeByName("C66").setString("x"); s1.protect("tots")
print("  ", run("Module6.MoGiayNguon"), run("Module6.XoaGiayNguon"))
chk("xoa sach", s1.getCellRangeByName("C66").getString()=="" and s1.getCellRangeByName("C88").getString()=="" and s1.getCellRangeByName("G88").getString()=="")
chk("sau xoa con 1 dong moi bang", vis(s1,66,107)==[66,86,87,88], vis(s1,66,107))
chk("sheet '.' van khoa", s1.isProtected())
print("  ", run("Module6.DongGiayNguon"))
chk("dong form", vis(s1,61,112)==[])
print("== Canh bao kg (Module7)")
lib.insertByName("TK","Option VBASupport 1\nFunction K1()\n K1 = Module7.HoiCanhBaoKg(ThisWorkbook.Worksheets(1).Range(\"F15\"), 61)\nEnd Function\n")
r=sp.getScript("vnd.sun.star.script:VBAProject.TK.K1?language=Basic&location=document").invoke((),(),())[0]
chk("tra ve No=7", r==7, r)
lib.insertByName("TK2","Option VBASupport 1\nFunction K2()\n On Error GoTo L\n Dim ws As Object: Set ws = ThisWorkbook.Worksheets(1)\n ws.Unprotect \"tots\"\n ws.Shapes.AddShape 5, 10, 10, 100, 50\n K2 = \"shape ok \" & ws.Shapes.Count\n ws.Shapes(ws.Shapes.Count).TextFrame2.TextRange.Text = \"x\"\n K2 = K2 & \" tf2 ok\"\n ws.Shapes(ws.Shapes.Count).Delete\n ws.Protect \"tots\"\n Exit Function\nL:\n K2 = K2 & \" LOI \" & Err.Description\n ws.Shapes(ws.Shapes.Count).Delete\n ws.Protect \"tots\"\nEnd Function\n")
print("   LO ve hinh:", sp.getScript("vnd.sun.star.script:VBAProject.TK2.K2?language=Basic&location=document").invoke((),(),())[0])
chk("sheet van khoa sau canh bao", s1.isProtected())
dp=s1.DrawPage; chk("bang canh bao da xoa", not any(dp.getByIndex(i).Name.startswith("cbKg_") for i in range(dp.Count)), [dp.getByIndex(i).Name for i in range(dp.Count)])
doc.calculateAll()
chk("ngay to = ngay dau to in", s2.getCellRangeByName("B53").getString()==s2.getCellRangeByName("B2").getString()[:5], s2.getCellRangeByName("B53").getString())
print("KET QUA: DAT %d / SAI %d"%(ok,bad))
doc.close(True); proc.kill()
