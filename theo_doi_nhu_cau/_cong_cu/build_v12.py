"""Build v1.2: XLS_PASS=matkhau python3 build_v12.py vbaProject.bin out.xlsm   (không có XLS_PASS = không khóa, dùng để test)"""
import sys, os, datetime, xlsxwriter
from xlsxwriter.utility import xl_col_to_name as CN
from data import items, d1, first
BIN, OUT = sys.argv[1], sys.argv[2]
PW = os.environ.get("XLS_PASS") or None
NAVY="#1F3864"; GREY="#F2F2F2"; YEL="#FFF2CC"; GRN="#E2EFDA"; BORD="#A6A6A6"
DM_FIRST,DM_LAST=5,64; LS_FIRST,LS_LAST=5,2004
G1,G2=7,66   # lưới form NHẬP
wb=xlsxwriter.Workbook(OUT); wb.add_vba_project(BIN); wb.set_vba_name("ThisWorkbook")
ws_n=wb.add_worksheet("NHẬP"); ws_t=wb.add_worksheet("THEO DÕI NĂM"); ws_l=wb.add_worksheet("LỊCH SỬ"); ws_d=wb.add_worksheet("DANH MỤC")
for w,n in ((ws_n,"Sheet1"),(ws_t,"Sheet2"),(ws_l,"Sheet3"),(ws_d,"Sheet4")): w.set_vba_name(n)
LSN="'LỊCH SỬ'"; DMN="'DANH MỤC'"; TDN="'THEO DÕI NĂM'"
def fmt(**k):
    k.setdefault("font_name","Calibri"); k.setdefault("font_size",12); k.setdefault("valign","vcenter"); return wb.add_format(k)
def cell(unlocked=False,**k):
    base=dict(border=1,border_color=BORD)
    if unlocked: base["locked"]=False
    base.update(k); return fmt(**base)
hdr=fmt(bold=True,font_color="white",bg_color=NAVY,align="center",text_wrap=True,border=1,border_color=BORD)
title=fmt(bold=True,font_size=20,font_color="white",bg_color=NAVY,indent=1)
sub=fmt(italic=True,font_size=11,font_color="#595959")
NUM='#,##0;-#,##0;"–"'
cf_dec=wb.add_format({"num_format":"#,##0.0#"})
def dec_rule(ws,rng,tl):
    ws.conditional_format(rng,{"type":"formula","criteria":f"=AND(ISNUMBER({tl}),{tl}<>INT({tl}))","format":cf_dec})
for w in (ws_n,ws_t,ws_l,ws_d):
    w.hide_gridlines(2); w.set_landscape(); w.set_paper(9); w.fit_to_pages(1,0)
ws_n.set_tab_color("#C00000"); ws_t.set_tab_color(NAVY); ws_l.set_tab_color("#BF8F00"); ws_d.set_tab_color("#548235")
RH=24  # chiều cao dòng dữ liệu

# ================= DANH MỤC =================
ws_d.merge_range("A1:G1","DANH MỤC MẶT HÀNG",title); ws_d.set_row(0,34)
ws_d.write("A2","Thêm mặt hàng mới ở dòng trống bên dưới (tối đa 60). Tên không được trùng nhau. Đừng đổi tên mặt hàng đã có số liệu.",sub)
for i,h in enumerate(["STT","TÊN MẶT HÀNG","MÃ VẬT TƯ","ĐVT","PHIẾU","NƠI NHẬN","GHI CHÚ"]): ws_d.write(3,i,h,hdr)
ws_d.set_row(3,28)
for r in range(DM_FIRST,DM_LAST+1):
    k=r-DM_FIRST; bg=GREY if r%2==0 else "white"
    ws_d.set_row(r-1,RH)
    ws_d.write_formula(r-1,0,f'=IF(B{r}="","",ROW()-{DM_FIRST-1})',cell(align="center",bg_color=bg),"")
    vals=items[k] if k<len(items) else ("","","","","")
    for c,v in enumerate(vals):
        ws_d.write(r-1,1+c,v if v!="" else None,cell(True,align="center" if c in(1,2) else "left",bg_color=bg))
    ws_d.write_blank(r-1,6,None,cell(True,bg_color=bg))
for c,w in enumerate([6,44,16,10,26,26,30]): ws_d.set_column(c,c,w)
ws_d.freeze_panes(4,0)
ws_d.conditional_format(f"B{DM_FIRST}:B{DM_LAST}",{"type":"formula","criteria":f'=AND(B{DM_FIRST}<>"",COUNTIF($B${DM_FIRST}:$B${DM_LAST},B{DM_FIRST})>1)',"format":wb.add_format({"bg_color":"#FF9999","bold":True,"font_color":"#9C0006"})})
ws_d.set_zoom(110)

# ================= LỊCH SỬ =================
ws_l.merge_range("A1:J1","LỊCH SỬ GỬI NHU CẦU",title); ws_l.set_row(0,34)
ws_l.write("A2","Dữ liệu gốc. Nút LƯU PHIẾU ở trang NHẬP tự ghi vào đây. Có thể sửa tay ô trắng; cột xám tự tính.",sub)
for i,h in enumerate(["STT","NGÀY GỬI","THÁNG DÙNG","NĂM DÙNG","MẶT HÀNG","ĐVT","SỐ LƯỢNG","PHIẾU","GHI CHÚ","MÃ LẦN LƯU"]): ws_l.write(3,i,h,hdr)
ws_l.set_row(3,28)
rows=[(n,first[n]) for (n,*_) in items if n in first]
for r in range(LS_FIRST,LS_LAST+1):
    k=r-LS_FIRST; has=k<len(rows)
    ws_l.set_row(r-1,RH)
    g=cell(align="center",bg_color=GREY)
    ws_l.write_formula(r-1,0,f'=IF(E{r}="","",ROW()-{LS_FIRST-1})',g,"")
    bf=cell(True,align="center",num_format="dd/mm/yyyy")
    if has: ws_l.write_datetime(r-1,1,datetime.datetime.combine(d1,datetime.time()),bf)
    else: ws_l.write_blank(r-1,1,None,bf)
    gu=cell(True,align="center",bg_color=GREY)
    ws_l.write_formula(r-1,2,f'=IF(B{r}="","",MONTH(EDATE(B{r},1)))',gu,1 if has else "")
    ws_l.write_formula(r-1,3,f'=IF(B{r}="","",YEAR(EDATE(B{r},1)))',gu,2027 if has else "")
    ws_l.write(r-1,4,rows[k][0] if has else None,cell(True,align="left"))
    ws_l.write_formula(r-1,5,f'=IF(E{r}="","",IFERROR(VLOOKUP(E{r},{DMN}!$B${DM_FIRST}:$F${DM_LAST},3,FALSE),"?"))',g,"")
    ws_l.write(r-1,6,rows[k][1] if has else None,cell(True,align="center",num_format="#,##0"))
    ws_l.write_formula(r-1,7,f'=IF(E{r}="","",IFERROR(VLOOKUP(E{r},{DMN}!$B${DM_FIRST}:$F${DM_LAST},4,FALSE),"?"))',g,"")
    note="Dùng lót tem dán heo khúc nóng" if has and rows[k][0]=="Etiquet" else None
    ws_l.write(r-1,8,note,cell(True,align="left"))
    jf=cell(True,align="center",num_format="@",bg_color=GREY,font_color="#7F7F7F",font_size=9)
    if has: ws_l.write_string(r-1,9,"20261202000000",jf)
    else: ws_l.write_blank(r-1,9,None,jf)
for c,w in enumerate([7,15,13,11,44,10,14,24,38,18]): ws_l.set_column(c,c,w)
ws_l.freeze_panes(4,0); ws_l.autofilter(3,0,LS_LAST-1,9)
dec_rule(ws_l,f"G{LS_FIRST}:G{LS_LAST}",f"G{LS_FIRST}")
ws_l.data_validation(f"E{LS_FIRST}:E{LS_LAST}",{"validate":"list","source":f"={DMN}!$B${DM_FIRST}:$B${DM_LAST}","error_title":"Sai tên","error_message":"Chọn tên mặt hàng trong danh sách (thêm mới ở trang DANH MỤC)."})
ws_l.data_validation(f"B{LS_FIRST}:B{LS_LAST}",{"validate":"date","criteria":">","value":datetime.date(2000,1,1),"error_title":"Sai ngày","error_message":"Nhập ngày dạng 02/12/2026"})
ws_l.data_validation(f"G{LS_FIRST}:G{LS_LAST}",{"validate":"decimal","criteria":">","value":0,"error_title":"Sai số","error_message":"Số lượng phải là số lớn hơn 0"})
ws_l.data_validation(f"C{LS_FIRST}:C{LS_LAST}",{"validate":"integer","criteria":"between","minimum":1,"maximum":12,"error_title":"Sai tháng","error_message":"Tháng từ 1 đến 12"})
ws_l.conditional_format(f"E{LS_FIRST}:E{LS_LAST}",{"type":"formula","criteria":f'=AND(E{LS_FIRST}<>"",COUNTIF({DMN}!$B${DM_FIRST}:$B${DM_LAST},E{LS_FIRST})=0)',"format":wb.add_format({"bg_color":"#FF9999"})})
ws_l.set_zoom(110)

# ================= THEO DÕI NĂM =================
ws_t.merge_range("A1:U1","THEO DÕI NHU CẦU GỬI LÊN – TỔ TƯƠI SỐNG",title); ws_t.set_row(0,34)
ws_t.write("A2","Số liệu tự tính từ trang LỊCH SỬ. Đổi năm ở ô vàng B3 để xem năm khác.",sub)
ws_t.set_row(2,34)
ws_t.write("A3","NĂM",fmt(bold=True,font_size=13,font_color=NAVY,align="center"))
ws_t.write("B3",2027,cell(True,bold=True,font_size=16,font_color="#C00000",bg_color=YEL,align="center",num_format="0"))
ws_t.data_validation("B3",{"validate":"integer","criteria":"between","minimum":2020,"maximum":2100,"error_message":"Nhập năm, ví dụ 2027"})
lab=fmt(bold=True,align="right"); big=fmt(bold=True,font_size=14,font_color=NAVY,align="center")
ws_t.merge_range("D3:G3","Số lần nhập trong năm:",lab)
ws_t.write_formula("H3",f"=COUNTIF({LSN}!$D${LS_FIRST}:$D${LS_LAST},$B$3)",big,23)
ws_t.merge_range("I3:L3","Ngày gửi gần nhất:",lab)
ws_t.merge_range("M3:O3","",big)
ws_t.write_formula("M3",f'=IF(COUNT({LSN}!$B${LS_FIRST}:$B${LS_LAST})=0,"",MAX({LSN}!$B${LS_FIRST}:$B${LS_LAST}))',fmt(bold=True,font_size=14,font_color=NAVY,align="center",num_format="dd/mm/yyyy"),d1.toordinal()-693594)
ws_t.insert_button("Q3",{"macro":"DiNhap","caption":"NHẬP PHIẾU MỚI","width":190,"height":34,"x_offset":4,"y_offset":0})
heads=["STT","TÊN MẶT HÀNG","ĐVT"]+list(range(1,13))+["TỔNG NĂM","SỐ THÁNG CÓ GỬI","TRUNG BÌNH / THÁNG","THÁNG CAO NHẤT","THÁNG GẦN NHẤT","SL GẦN NHẤT"]
hm=fmt(bold=True,font_color="white",bg_color=NAVY,align="center",border=1,border_color=BORD,num_format='"T"0')
for i,h in enumerate(heads): ws_t.write(4,i,h,hm if isinstance(h,int) else hdr)
ws_t.set_row(4,40)
nrows=DM_LAST-DM_FIRST+1
for r in range(6,6+nrows):
    s=r-6+DM_FIRST; bg=GREY if r%2==1 else "white"
    ws_t.set_row(r-1,RH)
    c0=lambda **k: cell(bg_color=bg,align="center",**k)
    ws_t.write_formula(r-1,0,f'=IF(B{r}="","",ROW()-5)',c0(),"")
    ws_t.write_formula(r-1,1,f'=IF({DMN}!B{s}="","",{DMN}!B{s})',cell(bg_color=bg,align="left"),"")
    ws_t.write_formula(r-1,2,f'=IF(B{r}="","",{DMN}!D{s})',c0(),"")
    for m in range(1,13):
        cl=CN(2+m)
        ws_t.write_formula(r-1,2+m,f'=IF($B{r}="","",SUMIFS({LSN}!$G${LS_FIRST}:$G${LS_LAST},{LSN}!$E${LS_FIRST}:$E${LS_LAST},$B{r},{LSN}!$D${LS_FIRST}:$D${LS_LAST},$B$3,{LSN}!$C${LS_FIRST}:$C${LS_LAST},{cl}$5))',c0(num_format=NUM),0)
    bold=dict(bold=True,font_color=NAVY)
    ws_t.write_formula(r-1,15,f'=IF($B{r}="","",SUM(D{r}:O{r}))',c0(num_format=NUM,**bold),"")
    ws_t.write_formula(r-1,16,f'=IF($B{r}="","",COUNTIF(D{r}:O{r},">0"))',c0(num_format='0;-0;"–"'),"")
    ws_t.write_formula(r-1,17,f'=IF($B{r}="","",IF(Q{r}=0,0,P{r}/Q{r}))',c0(num_format='#,##0;-#,##0;"–"',**bold),"")
    ws_t.write_formula(r-1,18,f'=IF($B{r}="","",IF(P{r}=0,"–",INDEX($D$5:$O$5,MATCH(MAX(D{r}:O{r}),D{r}:O{r},0))))',c0(num_format='"T"0'),"")
    ws_t.write_formula(r-1,19,f'=IF($B{r}="","",IF(P{r}=0,"–",LOOKUP(2,1/(D{r}:O{r}>0),$D$5:$O$5)))',c0(num_format='"T"0'),"")
    ws_t.write_formula(r-1,20,f'=IF($B{r}="","",IF(P{r}=0,"–",LOOKUP(2,1/(D{r}:O{r}>0),D{r}:O{r})))',c0(num_format=NUM),"")
last=5+nrows
rng=f"D6:O{last}"
ws_t.conditional_format(rng,{"type":"formula","criteria":'=AND(ISNUMBER(D6),D6>0,$Q6>=2,D6>$R6*1.3)',"format":wb.add_format({"bg_color":"#F8CBAD","bold":True,"font_color":"#C00000"})})
ws_t.conditional_format(rng,{"type":"formula","criteria":'=AND(ISNUMBER(D6),D6>0,$Q6>=2,D6<$R6*0.7)',"format":wb.add_format({"bg_color":"#BDD7EE","font_color":"#1F4E79"})})
ws_t.conditional_format(rng,{"type":"formula","criteria":'=AND(ISNUMBER(D6),D6>0)',"format":wb.add_format({"bg_color":GRN})})
dec_rule(ws_t,rng,"D6"); dec_rule(ws_t,f"P6:P{last}","P6"); dec_rule(ws_t,f"R6:R{last}","R6"); dec_rule(ws_t,f"U6:U{last}","U6")
ws_t.write(last+1,0,"Cách đọc:",fmt(bold=True))
for i,t in enumerate(["• Trung bình / tháng = Tổng năm ÷ số tháng có gửi (chỉ tính tháng có nhập, tháng không gửi không bị tính 0).",
 "• Màu cam = tháng gửi cao hơn trung bình trên 30%. Màu xanh dương = thấp hơn trên 30% (chỉ báo khi đã có từ 2 tháng).",
 "• Dấu – nghĩa là tháng đó không gửi mặt hàng này."]): ws_t.write(last+2+i,0,t,fmt(font_size=11,font_color="#595959"))
ws_t.set_column(0,0,7); ws_t.set_column(1,1,44); ws_t.set_column(2,2,9); ws_t.set_column(3,14,10)
for c,w in zip(range(15,21),[12,12,14,12,12,12]): ws_t.set_column(c,c,w)
ws_t.freeze_panes(5,3); ws_t.set_zoom(110); ws_t.repeat_rows(4)

# ================= NHẬP (form) =================
ws_n.merge_range("A1:H1","NHẬP PHIẾU NHU CẦU",title); ws_n.set_row(0,36)
inp=lambda **k: cell(True,**{**dict(bold=True,font_size=15,bg_color=YEL,align="center"),**k})
rl=fmt(bold=True,font_size=13,align="right")
ws_n.set_row(1,34)
ws_n.write("B2","Ngày gửi phiếu:",rl)
ws_n.merge_range("C2:D2","",inp(num_format="dd/mm/yyyy"))
ws_n.write_formula("C2","=TODAY()",inp(num_format="dd/mm/yyyy"),d1.toordinal()-693594+4)
ws_n.merge_range("E2:F2","Phiếu dùng cho:",rl)
ws_n.write_formula("G2","=MONTH(EDATE(C2,1))",inp(num_format='"Tháng "0'),1)
ws_n.write_formula("H2","=YEAR(EDATE(C2,1))",inp(num_format='"Năm "0'),2027)
ws_n.data_validation("C2",{"validate":"date","criteria":">","value":datetime.date(2000,1,1),"error_message":"Nhập ngày dạng 02/12/2026"})
ws_n.data_validation("G2",{"validate":"integer","criteria":"between","minimum":1,"maximum":12,"error_message":"Tháng từ 1 đến 12"})
ws_n.data_validation("H2",{"validate":"integer","criteria":"between","minimum":2020,"maximum":2100,"error_message":"Nhập năm, ví dụ 2027"})
ws_n.set_row(2,34)
ws_n.merge_range("A3:H3","Sẵn sàng. Điền số vào cột vàng, rồi bấm LƯU PHIẾU.",cell(True,bold=True,font_size=14,bg_color="#DDEBF7",font_color=NAVY,align="center"))
ws_n.set_row(3,54)
for cell_,mac,cap,w in (("B4","LuuPhieu","LƯU PHIẾU",270),("C4","LamMoi","LÀM MỚI FORM",190),("E4","XoaLanLuuCuoi","XÓA LẦN LƯU CUỐI",182),("G4","DiTheoDoi","XEM BẢNG THEO DÕI",190)):
    ws_n.insert_button(cell_,{"macro":mac,"caption":cap,"width":w,"height":44,"x_offset":6,"y_offset":5})
ws_n.set_row(4,24)
ws_n.merge_range("A5:C5","",fmt(bold=True,font_size=12,font_color=NAVY,align="left",indent=1))
ws_n.write_formula("A5",f'="Đã điền: "&COUNT(D{G1}:D{G2})&" mặt hàng"',fmt(bold=True,font_size=12,font_color=NAVY,align="left",indent=1),"Đã điền: 0 mặt hàng")
ws_n.merge_range("D5:H5","Cột KIỂM TRA:  ⚠ tháng này đã gửi rồi   |   ▲ cao hơn trung bình   |   ▼ thấp hơn trung bình   |   ✔ bình thường",fmt(font_size=10,font_color="#595959",align="right"))
hd=["STT","TÊN MẶT HÀNG","ĐVT","SL GỬI LẦN NÀY","TB / THÁNG","LẦN GẦN NHẤT","GHI CHÚ DÒNG","KIỂM TRA"]
for i,h in enumerate(hd): ws_n.write(5,i,h,hdr)
ws_n.write_formula(5,4,f'="TB / THÁNG "&{TDN}!B3',hdr,"TB / THÁNG 2027")
ws_n.set_row(5,40)
for r in range(G1,G2+1):
    k=r-G1; s=DM_FIRST+k; t=6+k; bg=GREY if r%2==0 else "white"
    ws_n.set_row(r-1,RH+2)
    c0=lambda **kk: cell(bg_color=bg,align="center",**kk)
    ws_n.write_formula(r-1,0,f'=IF(B{r}="","",ROW()-{G1-1})',c0(),"")
    ws_n.write_formula(r-1,1,f'=IF({DMN}!B{s}="","",{DMN}!B{s})',cell(bg_color=bg,align="left",bold=True,font_size=13,indent=1),"")
    ws_n.write_formula(r-1,2,f'=IF(B{r}="","",{DMN}!D{s})',c0(),"")
    ws_n.write_blank(r-1,3,None,cell(True,bg_color=YEL,align="center",bold=True,font_size=15,num_format="#,##0"))
    ws_n.write_formula(r-1,4,f'=IF(B{r}="","",IF(N({TDN}!R{t})=0,"–",{TDN}!R{t}))',c0(num_format="#,##0",font_color="#595959"),"")
    ws_n.write_formula(r-1,5,f'=IF(B{r}="","",{TDN}!U{t})',c0(num_format="#,##0",font_color="#595959"),"")
    ws_n.write_blank(r-1,6,None,cell(True,bg_color="white",align="left"))
    sm=f'SUMIFS({LSN}!$G${LS_FIRST}:$G${LS_LAST},{LSN}!$E${LS_FIRST}:$E${LS_LAST},$B{r},{LSN}!$D${LS_FIRST}:$D${LS_LAST},$H$2,{LSN}!$C${LS_FIRST}:$C${LS_LAST},$G$2)'
    f=(f'=IF(D{r}="","",IF(NOT(ISNUMBER(D{r})),"Phải nhập số",IF(D{r}<=0,"Phải lớn hơn 0",'
       f'IF({sm}>0,"⚠ Tháng này đã gửi "&TEXT({sm},"#,##0.##"),'
       f'IF(ISNUMBER(E{r}),IF(D{r}>E{r}*1.3,"▲ Cao hơn TB "&TEXT(D{r}/E{r}-1,"0%"),IF(D{r}<E{r}*0.7,"▼ Thấp hơn TB "&TEXT(1-D{r}/E{r},"0%"),"✔ Bình thường")),"Chưa có TB")))))')
    ws_n.write_formula(r-1,7,f,cell(bg_color=bg,align="left",bold=True,indent=1),"")
rngH=f"H{G1}:H{G2}"
for ch,bgc,fc in (("⚠","#FFE699","#7F6000"),("▲","#F8CBAD","#C00000"),("▼","#BDD7EE","#1F4E79"),("✔","#C6EFCE","#006100")):
    ws_n.conditional_format(rngH,{"type":"formula","criteria":f'=LEFT(H{G1},1)="{ch}"',"format":wb.add_format({"bg_color":bgc,"font_color":fc,"bold":True})})
ws_n.conditional_format(rngH,{"type":"formula","criteria":f'=LEFT(H{G1},4)="Phải"',"format":wb.add_format({"bg_color":"#FF9999","font_color":"#9C0006","bold":True})})
ws_n.conditional_format(f"D{G1}:D{G2}",{"type":"formula","criteria":f'=$B{G1}=""',"format":wb.add_format({"bg_color":"#D9D9D9"})})
ws_n.conditional_format(f"G{G1}:G{G2}",{"type":"formula","criteria":f'=$B{G1}=""',"format":wb.add_format({"bg_color":"#D9D9D9"})})
dec_rule(ws_n,f"D{G1}:D{G2}",f"D{G1}")
ws_n.data_validation(f"D{G1}:D{G2}",{"validate":"custom","value":f'=AND($B{G1}<>"",ISNUMBER(D{G1}),D{G1}>0)',"error_title":"Sai số","error_message":"Nhập số lớn hơn 0, và dòng phải có tên mặt hàng."})
for c,w in enumerate([6,42,11,18,15,15,30,36]): ws_n.set_column(c,c,w)
ws_n.freeze_panes(6,0); ws_n.set_zoom(125); ws_n.activate(); ws_n.set_first_sheet()
ws_n.set_selection(f"D{G1}")
ws_n.print_area(f"A1:H{G2}"); ws_n.repeat_rows(5)

# ================= KHÓA SHEET =================
if PW:
    ws_n.protect(PW,{"select_locked_cells":False,"format_columns":True})
    ws_t.protect(PW,{"format_columns":True,"format_rows":True})
    ws_l.protect(PW,{"autofilter":True,"format_columns":True,"format_rows":True})
    ws_d.protect(PW,{"format_columns":True,"format_rows":True})
wb.set_properties({"title":"Theo dõi nhu cầu v1.2","author":"Tổ Tươi Sống"})
wb.close(); print("ok",OUT,"(có khóa)" if PW else "(không khóa)")
