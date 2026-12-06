"""Build v1.5: [XLS_PASS=matkhau] [NUT=hinh|form] python3 build_v13.py vbaProject.bin out.xlsm
 - không có XLS_PASS = không khóa (bản mẫu/test). NUT=form = nút xám của Excel (dự phòng), mặc định NUT=hinh = nút màu."""
import sys, os, re, zipfile, shutil, datetime, xlsxwriter
from xlsxwriter.utility import xl_col_to_name as CN
from data import items, d1, first, loai, cong_dung
BIN, OUT = sys.argv[1], sys.argv[2]
PW = os.environ.get("XLS_PASS") or None
NUT = os.environ.get("NUT","hinh")
NAVY="#1F3864"; GREEN="#2E6B2E"; GREY="#F2F2F2"; YEL="#FFF2CC"; BORD="#A6A6A6"
DM_FIRST,DM_LAST=5,64; LS_FIRST,LS_LAST=5,2004
G1,G2=7,66
wb=xlsxwriter.Workbook(OUT); wb.add_vba_project(BIN); wb.set_vba_name("ThisWorkbook")
S={}
for key,name,code in (("n","NHẬP","Sheet1"),("v","NHẬP VPP","Sheet2"),("t","THEO DÕI NĂM","Sheet3"),("tv","THEO DÕI VPP","Sheet4"),("bd","BIỂU ĐỒ","Sheet7"),("l","LỊCH SỬ","Sheet5"),("d","DANH MỤC","Sheet6")):
    w=wb.add_worksheet(name); w.set_vba_name(code); S[key]=w
LSN="'LỊCH SỬ'"; DMN="'DANH MỤC'"
SHAPES={}   # sheet key -> [macro,...] theo thứ tự chèn
def fmt(**k):
    k.setdefault("font_name","Calibri"); k.setdefault("font_size",12); k.setdefault("valign","vcenter"); return wb.add_format(k)
def cell(unlocked=False,**k):
    base=dict(border=1,border_color=BORD)
    if unlocked: base["locked"]=False
    base.update(k); return fmt(**base)
NUM='#,##0;-#,##0;"–"'
cf_dec=wb.add_format({"num_format":"#,##0.0#"})
def dec_rule(ws,rng,tl):
    ws.conditional_format(rng,{"type":"formula","criteria":f"=AND(ISNUMBER({tl}),{tl}<>INT({tl}))","format":cf_dec})
for w in S.values():
    w.hide_gridlines(2); w.set_landscape(); w.set_paper(9); w.fit_to_pages(1,0)
for k,c in (("n","#C00000"),("v","#2E7D32"),("t",NAVY),("tv","#375623"),("bd","#7030A0"),("l","#BF8F00"),("d","#7F7F7F")): S[k].set_tab_color(c)
RH=24
WBLANK=wb.add_format({"bg_color":"#FFFFFF","border":1,"border_color":"#FFFFFF"})
COL={"xanh":("#2E7D32","#1B5E20","white"),"vang":("#FFC000","#BF9000","#3B2F00"),"do":("#C62828","#8E0000","white"),"duong":("#1565C0","#0D47A1","white"),"nhat":("#2F9E8F","#1F6F65","white")}
def nut(key,cell_,macro,caption,w,h,mau,x=6,y=5):
    ws=S[key]
    if NUT=="form":
        ws.insert_button(cell_,{"macro":macro,"caption":caption,"width":w,"height":h,"x_offset":x,"y_offset":y}); return
    f,l,tc=COL[mau]
    ws.insert_textbox(cell_,caption,{"width":w,"height":h,"x_offset":x,"y_offset":y,"fill":{"color":f},"line":{"color":l,"width":1.5},
        "font":{"bold":True,"size":13,"color":tc},"align":{"vertical":"middle","horizontal":"center"},"object_position":3})
    SHAPES.setdefault(key,[]).append(macro)

# ================= DANH MỤC =================
ws=S["d"]
tt=fmt(bold=True,font_size=20,font_color="white",bg_color="#595959",indent=1)
hdrg=fmt(bold=True,font_color="white",bg_color="#595959",align="center",text_wrap=True,border=1,border_color=BORD)
ws.merge_range("A1:I1","DANH MỤC MẶT HÀNG",tt); ws.set_row(0,34)
ws.write("A2","THÊM: bấm nút xanh rồi gõ vào dòng trống.  XÓA: bấm chọn 1 ô trên dòng vật phẩm, rồi bấm nút đỏ.  Mỗi vật phẩm phải chọn LOẠI.",fmt(italic=True,font_size=11,font_color="#595959"))
ws.set_row(2,50)
for i,h in enumerate(["STT","TÊN MẶT HÀNG","MÃ VẬT TƯ","ĐVT","PHIẾU","NƠI NHẬN","CÔNG DỤNG / GHI CHÚ","LOẠI","TRẠNG THÁI"]): ws.write(3,i,h,hdrg)
for i,h in enumerate(["NHẬP-T","NHẬP-VPP","THEODÕI-T","THEODÕI-VPP"]): ws.write(3,9+i,h,hdrg)
ws.set_row(3,28)
LOAI_T,LOAI_V="Hàng thường","VPP"
for r in range(DM_FIRST,DM_LAST+1):
    k=r-DM_FIRST; bg=GREY if r%2==0 else "white"
    ws.set_row(r-1,RH)
    ws.write_formula(r-1,0,f'=IF(B{r}="","",ROW()-{DM_FIRST-1})',cell(align="center",bg_color=bg),"")
    if k<len(items):
        n,m,u,p,nn=items[k]; vals=[n,m or None,u,p,nn,cong_dung.get(n),loai(items[k]),"Dùng"]
    else: vals=[None]*8
    for c,v in enumerate(vals):
        ws.write(r-1,1+c,v,cell(True,align="center" if c in(1,2,6,7) else "left",bg_color=bg))
    for c,(lo,act) in enumerate(((LOAI_T,True),(LOAI_V,True),(LOAI_T,False),(LOAI_V,False))):
        cond=f'$B{r}<>"",$H{r}="{lo}"'+(f',$I{r}<>"Ngưng"' if act else "")
        crit=f'$H$5:$H{r},"{lo}",$B$5:$B{r},"<>"'+(f',$I$5:$I{r},"<>Ngưng"' if act else "")
        ws.write_formula(r-1,9+c,f'=IF(AND({cond}),COUNTIFS({crit}),"")',cell(align="center",bg_color="#D9D9D9",font_color="#595959"),"")
for c,w in enumerate([6,42,15,9,22,22,44,15,13]): ws.set_column(c,c,w)
ws.set_column(9,12,None,None,{"hidden":True})
ws.freeze_panes(4,0)
ws.data_validation(f"H{DM_FIRST}:H{DM_LAST}",{"validate":"list","source":[LOAI_T,LOAI_V],"error_message":"Chọn Hàng thường hoặc VPP."})
ws.data_validation(f"I{DM_FIRST}:I{DM_LAST}",{"validate":"list","source":["Dùng","Ngưng"],"error_message":"Chọn Dùng hoặc Ngưng."})
ws.conditional_format(f"B{DM_FIRST}:B{DM_LAST}",{"type":"formula","criteria":f'=AND(B{DM_FIRST}<>"",COUNTIF($B${DM_FIRST}:$B${DM_LAST},B{DM_FIRST})>1)',"format":wb.add_format({"bg_color":"#FF9999","bold":True,"font_color":"#9C0006"})})
ws.conditional_format(f"H{DM_FIRST}:H{DM_LAST}",{"type":"formula","criteria":f'=AND($B{DM_FIRST}<>"",$H{DM_FIRST}="")',"format":wb.add_format({"bg_color":"#FF9999"})})
ws.conditional_format(f"A{DM_FIRST}:I{DM_LAST}",{"type":"formula","criteria":f'=$I{DM_FIRST}="Ngưng"',"format":wb.add_format({"font_color":"#A6A6A6","italic":True,"bg_color":"#EDEDED"})})
ws.set_zoom(110)
nut("d","B3","ThemVatPham","THÊM VẬT PHẨM",250,40,"xanh",6,5)
nut("d","C3","XoaVatPham","XÓA / NGƯNG DÙNG",260,40,"do",6,5)

# ================= LỊCH SỬ =================
ws=S["l"]
tl=fmt(bold=True,font_size=20,font_color="white",bg_color="#7F6000",indent=1)
hdrl=fmt(bold=True,font_color="white",bg_color="#7F6000",align="center",text_wrap=True,border=1,border_color=BORD)
ws.merge_range("A1:K1","LỊCH SỬ GỬI NHU CẦU (CẢ HÀNG THƯỜNG VÀ VPP)",tl); ws.set_row(0,34)
ws.write("A2","Dữ liệu gốc. Nút LƯU PHIẾU ở 2 trang NHẬP tự ghi vào đây. Có thể sửa tay ô trắng; cột xám tự tính.",fmt(italic=True,font_size=11,font_color="#595959"))
for i,h in enumerate(["STT","NGÀY GỬI","THÁNG DÙNG","NĂM DÙNG","MẶT HÀNG","ĐVT","SỐ LƯỢNG","PHIẾU","GHI CHÚ","MÃ LẦN LƯU","LOẠI"]): ws.write(3,i,h,hdrl)
ws.set_row(3,28)
rows=[(it,first[it[0]]) for it in items if it[0] in first]
for r in range(LS_FIRST,LS_LAST+1):
    k=r-LS_FIRST; has=k<len(rows)
    ws.set_row(r-1,RH)
    g=cell(align="center",bg_color=GREY)
    ws.write_formula(r-1,0,f'=IF(E{r}="","",ROW()-{LS_FIRST-1})',g,"")
    bf=cell(True,align="center",num_format="dd/mm/yyyy")
    if has: ws.write_datetime(r-1,1,datetime.datetime.combine(d1,datetime.time()),bf)
    else: ws.write_blank(r-1,1,None,bf)
    gu=cell(True,align="center",bg_color=GREY)
    ws.write_formula(r-1,2,f'=IF(B{r}="","",MONTH(EDATE(B{r},1)))',gu,1 if has else "")
    ws.write_formula(r-1,3,f'=IF(B{r}="","",YEAR(EDATE(B{r},1)))',gu,2027 if has else "")
    ws.write(r-1,4,rows[k][0][0] if has else None,cell(True,align="left"))
    ws.write_formula(r-1,5,f'=IF(E{r}="","",IFERROR(VLOOKUP(E{r},{DMN}!$B${DM_FIRST}:$F${DM_LAST},3,FALSE),"?"))',g,"")
    ws.write(r-1,6,rows[k][1] if has else None,cell(True,align="center",num_format="#,##0"))
    ws.write_formula(r-1,7,f'=IF(E{r}="","",IFERROR(VLOOKUP(E{r},{DMN}!$B${DM_FIRST}:$F${DM_LAST},4,FALSE),"?"))',g,"")
    ws.write(r-1,8,"Dùng lót tem dán heo khúc nóng" if has and rows[k][0][0]=="Etiquet" else None,cell(True,align="left"))
    jf=cell(True,align="center",num_format="@",bg_color=GREY,font_color="#7F7F7F",font_size=9)
    if has: ws.write_string(r-1,9,("V" if loai(rows[k][0])=="VPP" else "T")+"20261202000000",jf)
    else: ws.write_blank(r-1,9,None,jf)
    ws.write_formula(r-1,10,f'=IF(E{r}="","",IFERROR(INDEX({DMN}!$H${DM_FIRST}:$H${DM_LAST},MATCH(E{r},{DMN}!$B${DM_FIRST}:$B${DM_LAST},0)),"?"))',g,"")
for c,w in enumerate([7,15,13,11,44,10,14,24,38,20,14]): ws.set_column(c,c,w)
ws.freeze_panes(4,0); ws.autofilter(3,0,LS_LAST-1,10)
dec_rule(ws,f"G{LS_FIRST}:G{LS_LAST}",f"G{LS_FIRST}")
ws.data_validation(f"E{LS_FIRST}:E{LS_LAST}",{"validate":"list","source":f"={DMN}!$B${DM_FIRST}:$B${DM_LAST}","error_title":"Sai tên","error_message":"Chọn tên mặt hàng trong danh sách (thêm mới ở trang DANH MỤC)."})
ws.data_validation(f"B{LS_FIRST}:B{LS_LAST}",{"validate":"date","criteria":">","value":datetime.date(2000,1,1),"error_title":"Sai ngày","error_message":"Nhập ngày dạng 02/12/2026"})
ws.data_validation(f"G{LS_FIRST}:G{LS_LAST}",{"validate":"decimal","criteria":">","value":0,"error_title":"Sai số","error_message":"Số lượng phải là số lớn hơn 0"})
ws.data_validation(f"C{LS_FIRST}:C{LS_LAST}",{"validate":"integer","criteria":"between","minimum":1,"maximum":12,"error_title":"Sai tháng","error_message":"Tháng từ 1 đến 12"})
ws.conditional_format(f"E{LS_FIRST}:E{LS_LAST}",{"type":"formula","criteria":f'=AND(E{LS_FIRST}<>"",COUNTIF({DMN}!$B${DM_FIRST}:$B${DM_LAST},E{LS_FIRST})=0)',"format":wb.add_format({"bg_color":"#FF9999"})})
ws.set_zoom(110)

# ================= THEO DÕI (2 trang) =================
def build_td(key,name,titletxt,color,helper):
    ws=S[key]; TD=f"'{name}'"
    ttl=fmt(bold=True,font_size=20,font_color="white",bg_color=color,indent=1)
    hd=fmt(bold=True,font_color="white",bg_color=color,align="center",text_wrap=True,border=1,border_color=BORD)
    hm=fmt(bold=True,font_color="white",bg_color=color,align="center",border=1,border_color=BORD,num_format='"T"0')
    ws.merge_range("A1:U1",titletxt,ttl); ws.set_row(0,34)
    ws.write("A2","Số liệu tự tính từ trang LỊCH SỬ. Đổi năm ở ô vàng B3 để xem năm khác. Vật phẩm ngưng dùng vẫn hiện (ghi chú ngưng) để giữ số liệu cũ.",fmt(italic=True,font_size=11,font_color="#595959"))
    ws.set_row(2,34)
    ws.write("A3","NĂM",fmt(bold=True,font_size=13,font_color=color,align="center"))
    ws.write("B3",2027,cell(True,bold=True,font_size=16,font_color="#C00000",bg_color=YEL,align="center",num_format="0"))
    ws.data_validation("B3",{"validate":"integer","criteria":"between","minimum":2020,"maximum":2100,"error_message":"Nhập năm, ví dụ 2027"})
    lab=fmt(bold=True,align="right"); big=fmt(bold=True,font_size=14,font_color=color,align="center")
    ws.merge_range("D3:G3","Số dòng nhập trong năm:",lab)
    tenloai=LOAI_V if key=="tv" else LOAI_T
    ws.write_formula("H3",f'=COUNTIFS({LSN}!$D${LS_FIRST}:$D${LS_LAST},$B$3,{LSN}!$K${LS_FIRST}:$K${LS_LAST},"{tenloai}")',big,0)
    ws.merge_range("I3:L3","Ngày gửi gần nhất:",lab)
    ws.merge_range("M3:O3","",big)
    ws.write_formula("M3",f'=IF(COUNT({LSN}!$B${LS_FIRST}:$B${LS_LAST})=0,"",MAX({LSN}!$B${LS_FIRST}:$B${LS_LAST}))',fmt(bold=True,font_size=14,font_color=color,align="center",num_format="dd/mm/yyyy"),0)
    nut(key,"Q3","DiNhapVPP" if key=="tv" else "DiNhap","NHẬP PHIẾU MỚI",190,34,"xanh",4,0)
    nut(key,"S3","SangNamMoi","SANG NĂM MỚI",200,34,"vang",4,0)
    heads=["STT","TÊN MẶT HÀNG","ĐVT"]+list(range(1,13))+["TỔNG NĂM","SỐ THÁNG CÓ GỬI","TRUNG BÌNH / THÁNG","THÁNG CAO NHẤT","THÁNG GẦN NHẤT","SL GẦN NHẤT"]
    for i,h in enumerate(heads): ws.write(4,i,h,hm if isinstance(h,int) else hd)
    ws.set_row(4,40)
    nrows=DM_LAST-DM_FIRST+1
    for r in range(6,6+nrows):
        k=r-5; bg=GREY if r%2==1 else "white"
        ws.set_row(r-1,RH)
        c0=lambda **kk: cell(bg_color=bg,align="center",**kk)
        ws.write_formula(r-1,21,f'=IFERROR(MATCH({k},{DMN}!${helper}${DM_FIRST}:${helper}${DM_LAST},0),"")',c0(),"")
        ws.write_formula(r-1,22,f'=IF(V{r}="","",INDEX({DMN}!$B${DM_FIRST}:$B${DM_LAST},V{r}))',c0(),"")
        ws.write_formula(r-1,0,f'=IF(B{r}="","",ROW()-5)',c0(),"")
        ws.write_formula(r-1,1,f'=IF(V{r}="","",W{r}&IF(INDEX({DMN}!$I${DM_FIRST}:$I${DM_LAST},V{r})="Ngưng"," (ngưng)",""))',cell(bg_color=bg,align="left"),"")
        ws.write_formula(r-1,2,f'=IF(V{r}="","",INDEX({DMN}!$D${DM_FIRST}:$D${DM_LAST},V{r}))',c0(),"")
        for m in range(1,13):
            cl=CN(2+m)
            ws.write_formula(r-1,2+m,f'=IF($B{r}="","",SUMIFS({LSN}!$G${LS_FIRST}:$G${LS_LAST},{LSN}!$E${LS_FIRST}:$E${LS_LAST},$W{r},{LSN}!$D${LS_FIRST}:$D${LS_LAST},$B$3,{LSN}!$C${LS_FIRST}:$C${LS_LAST},{cl}$5))',c0(num_format=NUM),0)
        bold=dict(bold=True,font_color=color)
        ws.write_formula(r-1,15,f'=IF($B{r}="","",SUM(D{r}:O{r}))',c0(num_format=NUM,**bold),"")
        ws.write_formula(r-1,16,f'=IF($B{r}="","",COUNTIF(D{r}:O{r},">0"))',c0(num_format='0;-0;"–"'),"")
        ws.write_formula(r-1,17,f'=IF($B{r}="","",IF(Q{r}=0,0,P{r}/Q{r}))',c0(num_format=NUM,**bold),"")
        ws.write_formula(r-1,18,f'=IF($B{r}="","",IF(P{r}=0,"–",INDEX($D$5:$O$5,MATCH(MAX(D{r}:O{r}),D{r}:O{r},0))))',c0(num_format='"T"0'),"")
        ws.write_formula(r-1,19,f'=IF($B{r}="","",IF(P{r}=0,"–",LOOKUP(2,1/(D{r}:O{r}>0),$D$5:$O$5)))',c0(num_format='"T"0'),"")
        ws.write_formula(r-1,20,f'=IF($B{r}="","",IF(P{r}=0,"–",LOOKUP(2,1/(D{r}:O{r}>0),D{r}:O{r})))',c0(num_format=NUM),"")
    last=5+nrows; rng=f"D6:O{last}"
    ws.conditional_format(f"A6:U{last}",{"type":"formula","criteria":'=$B6=""',"format":WBLANK,"stop_if_true":True})
    ws.conditional_format(rng,{"type":"formula","criteria":'=AND(ISNUMBER(D6),D6>0,$Q6>=2,D6>$R6*1.3)',"format":wb.add_format({"bg_color":"#F8CBAD","bold":True,"font_color":"#C00000"})})
    ws.conditional_format(rng,{"type":"formula","criteria":'=AND(ISNUMBER(D6),D6>0,$Q6>=2,D6<$R6*0.7)',"format":wb.add_format({"bg_color":"#BDD7EE","font_color":"#1F4E79"})})
    ws.conditional_format(rng,{"type":"formula","criteria":'=AND(ISNUMBER(D6),D6>0)',"format":wb.add_format({"bg_color":"#E2EFDA"})})
    ws.conditional_format(f"B6:B{last}",{"type":"text","criteria":"containing","value":"(ngưng)","format":wb.add_format({"font_color":"#A6A6A6","italic":True})})
    dec_rule(ws,rng,"D6"); dec_rule(ws,f"P6:P{last}","P6"); dec_rule(ws,f"R6:R{last}","R6"); dec_rule(ws,f"U6:U{last}","U6")
    ws.write(last+1,0,"Cách đọc:",fmt(bold=True))
    for i,t in enumerate(["• Trung bình / tháng = Tổng năm ÷ số tháng có gửi (chỉ tính tháng có nhập, tháng không gửi không bị tính 0).",
     "• Màu cam = tháng gửi cao hơn trung bình trên 30%. Màu xanh dương = thấp hơn trên 30% (chỉ báo khi đã có từ 2 tháng).",
     "• Dấu – nghĩa là tháng đó không gửi mặt hàng này."]): ws.write(last+2+i,0,t,fmt(font_size=11,font_color="#595959"))
    ws.set_column(0,0,7); ws.set_column(1,1,46); ws.set_column(2,2,9); ws.set_column(3,14,10)
    for c,w in zip(range(15,21),[12,12,14,12,12,12]): ws.set_column(c,c,w)
    ws.set_column(21,22,None,None,{"hidden":True})
    ws.freeze_panes(5,3); ws.set_zoom(110); ws.repeat_rows(4)
    return TD
TD_T=build_td("t","THEO DÕI NĂM","THEO DÕI NHU CẦU GỬI LÊN – HÀNG THƯỜNG",NAVY,"L")
TD_V=build_td("tv","THEO DÕI VPP","THEO DÕI NHU CẦU GỬI LÊN – VĂN PHÒNG PHẨM",GREEN,"M")

# ================= 2 trang NHẬP =================
def build_nhap(key,titletxt,color,helper,TD,vpp):
    ws=S[key]
    ttl=fmt(bold=True,font_size=20,font_color="white",bg_color=color,indent=1)
    hd=fmt(bold=True,font_color="white",bg_color=color,align="center",text_wrap=True,border=1,border_color=BORD)
    ws.merge_range("A1:H1",titletxt,ttl); ws.set_row(0,36)
    inp=lambda **k: cell(True,**{**dict(bold=True,font_size=15,bg_color=YEL,align="center"),**k})
    rl=fmt(bold=True,font_size=13,align="right")
    ws.set_row(1,34)
    ws.write("B2","Ngày gửi phiếu:",rl)
    ws.merge_range("C2:D2","",inp(num_format="dd/mm/yyyy"))
    ws.write_formula("C2","=TODAY()",inp(num_format="dd/mm/yyyy"),46000)
    ws.merge_range("E2:F2","Phiếu dùng cho:",rl)
    ws.write_formula("G2","=MONTH(EDATE(C2,1))",inp(num_format='"Tháng "0'),1)
    ws.write_formula("H2","=YEAR(EDATE(C2,1))",inp(num_format='"Năm "0'),2027)
    ws.data_validation("C2",{"validate":"date","criteria":">","value":datetime.date(2000,1,1),"error_message":"Nhập ngày dạng 02/12/2026"})
    ws.data_validation("G2",{"validate":"integer","criteria":"between","minimum":1,"maximum":12,"error_message":"Tháng từ 1 đến 12"})
    ws.data_validation("H2",{"validate":"integer","criteria":"between","minimum":2020,"maximum":2100,"error_message":"Nhập năm, ví dụ 2027"})
    ws.set_row(2,34)
    ws.merge_range("A3:H3","Sẵn sàng. Điền số vào cột vàng, rồi bấm LƯU PHIẾU.",cell(True,bold=True,font_size=14,bg_color="#DDEBF7",font_color=NAVY,align="center"))
    ws.set_row(3,54)
    sfx="VPP" if vpp else ""
    nut(key,"B4","LuuPhieu"+sfx,"LƯU PHIẾU",270,44,"xanh")
    nut(key,"C4","LamMoi"+sfx,"LÀM MỚI FORM",190,44,"vang")
    nut(key,"E4","XoaLanLuuCuoi"+sfx,"XÓA LẦN LƯU CUỐI",182,44,"do")
    nut(key,"G4","DiTheoDoi"+sfx,"XEM BẢNG THEO DÕI",190,44,"duong")
    nut(key,"H4","DienGoiY"+sfx,"ĐIỀN SỐ GỢI Ý",240,44,"nhat")
    ws.set_row(4,24)
    ws.merge_range("A5:C5","",fmt(bold=True,font_size=12,font_color=color,align="left",indent=1))
    ws.write_formula("A5",f'="Đã điền: "&COUNT(D{G1}:D{G2})&" mặt hàng"',fmt(bold=True,font_size=12,font_color=color,align="left",indent=1),"Đã điền: 0 mặt hàng")
    ws.merge_range("D5:H5","TB (trước) = lấy trung bình năm trước.  KIỂM TRA:  ⚠ đã gửi tháng này  |  ▲ cao hơn TB  |  ▼ thấp hơn TB  |  ✔ bình thường",fmt(font_size=10,font_color="#595959",align="right"))
    hd_=["STT","TÊN MẶT HÀNG","ĐVT","SL GỬI LẦN NÀY","TB / THÁNG","GỢI Ý","CÔNG DỤNG" if vpp else "GHI CHÚ DÒNG","KIỂM TRA"]
    for i,h in enumerate(hd_): ws.write(5,i,h,hd)
    ws.write(5,4,"TB / THÁNG",hd)
    ws.set_row(5,40)
    for r in range(G1,G2+1):
        k=r-G1+1; bg=GREY if r%2==0 else "white"
        ws.set_row(r-1,RH+2)
        c0=lambda **kk: cell(bg_color=bg,align="center",**kk)
        ws.write_formula(r-1,8,f'=IFERROR(MATCH({k},{DMN}!${helper}${DM_FIRST}:${helper}${DM_LAST},0),"")',c0(),"")
        ws.write_formula(r-1,0,f'=IF(B{r}="","",ROW()-{G1-1})',c0(),"")
        ws.write_formula(r-1,1,f'=IF($I{r}="","",INDEX({DMN}!$B${DM_FIRST}:$B${DM_LAST},$I{r}))',cell(bg_color=bg,align="left",bold=True,font_size=13,indent=1),"")
        ws.write_formula(r-1,2,f'=IF($I{r}="","",INDEX({DMN}!$D${DM_FIRST}:$D${DM_LAST},$I{r}))',c0(),"")
        ws.write_blank(r-1,3,None,cell(True,bg_color=YEL,align="center",bold=True,font_size=15,num_format="#,##0"))
        lsG=f"{LSN}!$G${LS_FIRST}:$G${LS_LAST}"; lsE=f"{LSN}!$E${LS_FIRST}:$E${LS_LAST}"; lsD=f"{LSN}!$D${LS_FIRST}:$D${LS_LAST}"; lsC=f"{LSN}!$C${LS_FIRST}:$C${LS_LAST}"
        mon="{1,2,3,4,5,6,7,8,9,10,11,12}"
        for col,yr in ((9,"$H$2"),(10,"($H$2-1)")):
            ws.write_formula(r-1,col,f'=IF($B{r}="","",IFERROR(SUMIFS({lsG},{lsE},$B{r},{lsD},{yr})/SUMPRODUCT(--(SUMIFS({lsG},{lsE},$B{r},{lsD},{yr},{lsC},{mon})>0)),0))',c0(),"")
        ws.write_formula(r-1,4,f'=IF(B{r}="","",IF(J{r}>0,J{r},IF(K{r}>0,K{r},"–")))',c0(num_format="#,##0",font_color="#595959"),"")
        ws.write_formula(r-1,5,f'=IF(B{r}="","",IF(ISNUMBER(E{r}),ROUNDUP(E{r},0),"–"))',c0(num_format="#,##0",bold=True,font_color="#1F6F65"),"")
        if vpp: ws.write_formula(r-1,6,f'=IF($I{r}="","",INDEX({DMN}!$G$5:$G$64,$I{r})&"")',cell(bg_color=bg,align="left",font_size=11,text_wrap=True,font_color="#404040"),"")
        else: ws.write_blank(r-1,6,None,cell(True,bg_color="white",align="left"))
        sm=f'SUMIFS({LSN}!$G${LS_FIRST}:$G${LS_LAST},{LSN}!$E${LS_FIRST}:$E${LS_LAST},$B{r},{LSN}!$D${LS_FIRST}:$D${LS_LAST},$H$2,{LSN}!$C${LS_FIRST}:$C${LS_LAST},$G$2)'
        f=(f'=IF(D{r}="","",IF(NOT(ISNUMBER(D{r})),"Phải nhập số",IF(D{r}<=0,"Phải lớn hơn 0",'
           f'IF({sm}>0,"⚠ Tháng này đã gửi "&TEXT({sm},"#,##0.##"),'
           f'IF(ISNUMBER(E{r}),IF(D{r}>E{r}*1.3,"▲ Cao hơn TB "&TEXT(D{r}/E{r}-1,"0%"),IF(D{r}<E{r}*0.7,"▼ Thấp hơn TB "&TEXT(1-D{r}/E{r},"0%"),"✔ Bình thường")),"Chưa có TB")))))')
        ws.write_formula(r-1,7,f,cell(bg_color=bg,align="left",bold=True,indent=1),"")
    ws.conditional_format(f"A{G1}:H{G2}",{"type":"formula","criteria":f'=$I{G1}=""',"format":WBLANK,"stop_if_true":True})
    rngH=f"H{G1}:H{G2}"
    for ch,bgc,fc in (("⚠","#FFE699","#7F6000"),("▲","#F8CBAD","#C00000"),("▼","#BDD7EE","#1F4E79"),("✔","#C6EFCE","#006100")):
        ws.conditional_format(rngH,{"type":"formula","criteria":f'=LEFT(H{G1},1)="{ch}"',"format":wb.add_format({"bg_color":bgc,"font_color":fc,"bold":True})})
    ws.conditional_format(rngH,{"type":"formula","criteria":f'=LEFT(H{G1},4)="Phải"',"format":wb.add_format({"bg_color":"#FF9999","font_color":"#9C0006","bold":True})})
    ws.conditional_format(f"D{G1}:D{G2}",{"type":"formula","criteria":f'=$B{G1}=""',"format":wb.add_format({"bg_color":"#D9D9D9"})})
    if not vpp: ws.conditional_format(f"G{G1}:G{G2}",{"type":"formula","criteria":f'=$B{G1}=""',"format":wb.add_format({"bg_color":"#D9D9D9"})})
    dec_rule(ws,f"D{G1}:D{G2}",f"D{G1}")
    eR=f"E{G1}:E{G2}"
    for crit,nf in ((f'=AND(ISNUMBER($E{G1}),$J{G1}<=0,$E{G1}<>INT($E{G1}))','#,##0.0#" (trước)"'),(f'=AND(ISNUMBER($E{G1}),$J{G1}<=0)','#,##0" (trước)"'),(f'=AND(ISNUMBER($E{G1}),$E{G1}<>INT($E{G1}))','#,##0.0#')):
        ws.conditional_format(eR,{"type":"formula","criteria":crit,"format":wb.add_format({"num_format":nf,"italic":nf.endswith('"')}),"stop_if_true":True})
    ws.data_validation(f"D{G1}:D{G2}",{"validate":"custom","value":f'=AND($B{G1}<>"",ISNUMBER(D{G1}),D{G1}>0)',"error_title":"Sai số","error_message":"Nhập số lớn hơn 0, và dòng phải có tên mặt hàng."})
    for c,w in enumerate([6,42,11,18,15,15,40 if vpp else 30,36]): ws.set_column(c,c,w)
    ws.set_column(8,10,None,None,{"hidden":True})
    ws.freeze_panes(6,0); ws.set_zoom(125)
    ws.set_selection(f"D{G1}"); ws.print_area(f"A1:H{G2}"); ws.repeat_rows(5)
build_nhap("n","NHẬP PHIẾU NHU CẦU – HÀNG THƯỜNG",NAVY,"J",TD_T,False)
build_nhap("v","NHẬP PHIẾU VĂN PHÒNG PHẨM (VPP)",GREEN,"K",TD_V,True)
S["n"].activate(); S["n"].set_first_sheet()


# ================= BIỂU ĐỒ =================
ws=S["bd"]; BDN="'BIỂU ĐỒ'"; PUR="#7030A0"
ws.merge_range("A1:O1","BIỂU ĐỒ NHU CẦU THEO TỪNG MẶT HÀNG",fmt(bold=True,font_size=20,font_color="white",bg_color=PUR,indent=1)); ws.set_row(0,34)
ws.write("A2","Chọn NĂM và MẶT HÀNG ở 2 ô vàng. Biểu đồ và bảng số tự đổi.",fmt(italic=True,font_size=11,font_color="#595959"))
ws.set_row(2,32); ws.set_row(3,32)
lab=fmt(bold=True,font_size=13,align="right")
ws.write("A3","NĂM:",lab)
ws.write("B3",2027,cell(True,bold=True,font_size=15,font_color="#C00000",bg_color=YEL,align="center",num_format="0"))
ws.data_validation("B3",{"validate":"integer","criteria":"between","minimum":2020,"maximum":2100,"error_message":"Nhập năm, ví dụ 2027"})
ws.write("A4","MẶT HÀNG:",lab)
ws.merge_range("B4:H4","",cell(True,bold=True,font_size=14,bg_color=YEL,align="left",indent=1))
ws.write("B4",items[0][0],cell(True,bold=True,font_size=14,bg_color=YEL,align="left",indent=1))
ws.data_validation("B4",{"validate":"list","source":f"={DMN}!$B${DM_FIRST}:$B${DM_LAST}","error_title":"Sai tên","error_message":"Chọn mặt hàng trong danh sách."})
ws.merge_range("I4:J4","Đơn vị:",lab)
ws.merge_range("K4:L4","",fmt(bold=True,font_size=14,font_color=PUR,align="center"))
ws.write_formula("K4",f'=IFERROR(INDEX({DMN}!$D${DM_FIRST}:$D${DM_LAST},MATCH($B$4,{DMN}!$B${DM_FIRST}:$B${DM_LAST},0)),"")',fmt(bold=True,font_size=14,font_color=PUR,align="center"),"Bình")
nut("bd","N3","DiNhap","VỀ TRANG NHẬP",190,34,"xanh",4,0)
ws.set_row(5,28)
ws.write(5,0,"",hdr_p:=fmt(bold=True,font_color="white",bg_color=PUR,align="center",border=1,border_color=BORD))
for m in range(1,13): ws.write(5,m,f"T{m}",hdr_p)
ws.write(5,13,"TỔNG",hdr_p); ws.write(5,14,"TB / THÁNG",hdr_p)
lsG=f"{LSN}!$G${LS_FIRST}:$G${LS_LAST}"; lsE=f"{LSN}!$E${LS_FIRST}:$E${LS_LAST}"; lsD=f"{LSN}!$D${LS_FIRST}:$D${LS_LAST}"; lsC=f"{LSN}!$C${LS_FIRST}:$C${LS_LAST}"
for row,(yr,color) in ((7,("$B$3",NAVY)),(8,("($B$3-1)","#7F7F7F"))):
    ws.set_row(row-1,26)
    ws.write_formula(row-1,0,f'="Năm "&{yr}',cell(bold=True,font_color=color,align="left",indent=1),"")
    for m in range(1,13):
        ws.write_formula(row-1,m,f'=SUMIFS({lsG},{lsE},$B$4,{lsD},{yr},{lsC},{m})',cell(align="center",num_format=NUM),0)
    ws.write_formula(row-1,13,f"=SUM(B{row}:M{row})",cell(bold=True,align="center",num_format=NUM,font_color=color),0)
    ws.write_formula(row-1,14,f'=IF(COUNTIF(B{row}:M{row},">0")=0,0,N{row}/COUNTIF(B{row}:M{row},">0"))',cell(bold=True,align="center",num_format=NUM,font_color=color),0)
ws.set_row(8,26)
ws.write_formula(8,0,'="Trung bình năm "&$B$3',cell(bold=True,font_color="#ED7D31",align="left",indent=1),"")
for m in range(1,13): ws.write_formula(8,m,"=$O$7",cell(align="center",num_format=NUM,font_color="#ED7D31"),0)
ws.write_blank(8,13,None,cell())
ws.write_blank(8,14,None,cell())
ws.merge_range("A11:O11","",fmt(bold=True,font_size=14,font_color=PUR,align="left",indent=1))
ws.write_formula("A11",f'="Nhu cầu "&$B$4&" ("&$K$4&") – năm "&$B$3&"   |   "&IF($N$8=0,"năm trước chưa có số liệu",TEXT($N$7/$N$8-1,"+0%;-0%")&" so với năm trước (tổng)")',fmt(bold=True,font_size=14,font_color=PUR,align="left",indent=1),"")
ws.set_row(10,28)
dec_rule(ws,"B7:O9","B7")
ch=wb.add_chart({"type":"column"})
ch.add_series({"name":f"={BDN}!$A$7","categories":f"={BDN}!$B$6:$M$6","values":f"={BDN}!$B$7:$M$7","fill":{"color":NAVY},"gap":60,
  "data_labels":{"value":True,"num_format":"#,##0;;","font":{"bold":True,"size":10,"color":NAVY}}})
ch.add_series({"name":f"={BDN}!$A$8","categories":f"={BDN}!$B$6:$M$6","values":f"={BDN}!$B$8:$M$8","fill":{"color":"#BFBFBF"}})
ln=wb.add_chart({"type":"line"})
ln.add_series({"name":f"={BDN}!$A$9","categories":f"={BDN}!$B$6:$M$6","values":f"={BDN}!$B$9:$M$9","line":{"color":"#ED7D31","width":2.5,"dash_type":"dash"},"marker":{"type":"none"}})
ch.combine(ln)
ch.set_title({"name":f"={BDN}!$A$11","name_font":{"size":13,"bold":True,"color":PUR}})
ch.set_legend({"position":"bottom","font":{"size":11}})
ch.set_y_axis({"num_format":"#,##0","major_gridlines":{"visible":True,"line":{"color":"#D9D9D9"}},"num_font":{"size":11}})
ch.set_x_axis({"num_font":{"size":11,"bold":True}})
ch.set_size({"width":1180,"height":470}); ch.set_chartarea({"border":{"color":"#BFBFBF"}})
ws.insert_chart("A13",ch,{"object_position":3})
ws.set_column(0,0,26); ws.set_column(1,12,9); ws.set_column(13,13,11); ws.set_column(14,14,14)
ws.set_zoom(110)

# ================= KHÓA SHEET =================
if PW:
    S["n"].protect(PW,{"select_locked_cells":False,"format_columns":True})
    S["v"].protect(PW,{"select_locked_cells":False,"format_columns":True})
    for k in ("t","tv","d","bd"): S[k].protect(PW,{"format_columns":True,"format_rows":True})
    S["l"].protect(PW,{"autofilter":True,"format_columns":True,"format_rows":True})
wb.set_properties({"title":"Theo dõi nhu cầu v1.5","author":"Tổ Tươi Sống"})
wb.close()

# ================= Gắn macro vào hình nút màu =================
if NUT!="form" and SHAPES:
    tmp=OUT+".tmp"; zin=zipfile.ZipFile(OUT); zout=zipfile.ZipFile(tmp,"w",zipfile.ZIP_DEFLATED)
    order=["n","v","t","tv","bd","l","d"]
    draw={}
    for i,k in enumerate(order,1):
        rel=f"xl/worksheets/_rels/sheet{i}.xml.rels"
        if rel in zin.namelist():
            m=re.search(r'Target="\.\./drawings/(drawing\d+\.xml)"',zin.read(rel).decode())
            if m: draw["xl/drawings/"+m.group(1)]=k
    for item in zin.infolist():
        data=zin.read(item.filename)
        if item.filename in draw:
            macros=SHAPES[draw[item.filename]]; x=data.decode("utf-8"); it=iter(macros)
            x=re.sub(r'<xdr:sp macro="" textlink="">',lambda m:f'<xdr:sp macro="[0]!{next(it)}" textlink="">',x)
            x=x.replace('<xdr:cNvSpPr txBox="1"/>','<xdr:cNvSpPr/>').replace('prst="rect"','prst="roundRect"')
            assert len(re.findall(r'macro="\[0\]!',x))==len(macros),(item.filename,len(macros))
            data=x.encode("utf-8")
        zout.writestr(item,data)
    zout.close(); zin.close(); shutil.move(tmp,OUT)
print("ok",OUT,"(có khóa)" if PW else "(không khóa)","nút:",NUT)
