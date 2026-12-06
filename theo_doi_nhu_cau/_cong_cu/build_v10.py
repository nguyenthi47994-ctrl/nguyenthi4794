import sys, datetime
from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
from openpyxl.worksheet.datavalidation import DataValidation
from openpyxl.formatting.rule import FormulaRule
from openpyxl.utils import get_column_letter as L

OUT = sys.argv[1]
NAVY="1F3864"; LIGHT="DCE6F1"; GREY="F2F2F2"; YEL="FFF2CC"
thin=Side(style="thin",color="A6A6A6"); BOX=Border(left=thin,right=thin,top=thin,bottom=thin)
F=lambda **k: Font(name="Calibri",**k)
def hdr(c):
    c.font=F(bold=True,color="FFFFFF",size=11); c.fill=PatternFill("solid",fgColor=NAVY)
    c.alignment=Alignment(horizontal="center",vertical="center",wrap_text=True); c.border=BOX
def title(ws,text,sub,span):
    ws["A1"]=text; ws["A1"].font=F(bold=True,size=16,color=NAVY)
    ws["A2"]=sub; ws["A2"].font=F(italic=True,size=10,color="595959")
    ws.row_dimensions[1].height=26

DM_FIRST, DM_LAST = 5, 64        # danh mục: 60 dòng
LS_FIRST, LS_LAST = 5, 2004      # lịch sử: 2000 dòng

items = [  # (tên, mã VT, ĐVT, phiếu, nơi nhận)
 ("Bình nước uống 19 lít","","Bình","1-Nhu cầu nước","P. Hành chính"),
 ("Giấy A4","","Thùng","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Thun lớn","","Kg","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Thun nhỏ","","Kg","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Bút lông kim đỏ","","Cây","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Viết bi Thiên Long (xanh)","","Cây","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Bao tay cao su","","Hộp","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Mực đóng mộc xanh","","Bình","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Sáp đếm tiền","","Hộp","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Kim bấm số 10 (hộp lớn)","","Hộp","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Đồ gỡ kim","","Kg","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Bút lông dầu mực đỏ","","Hộp","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Etiquet","","Kg","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Nước rửa tay 180g","","Chai","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Bút lông bảng (xanh)","","Cây","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Ghim kẹp giấy","","Hộp","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Kim bấm 24/6 (hộp nhỏ)","","Hộp","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Ổ điện","","Cái","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Sổ caro 25*35 dày","","Cuốn","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Tem dán Te-food","","Cái","2-Tem dán Te-food","P.ĐHSX - Xưởng bao bì"),
 ("Vòng vận chuyển","","Cái","3-Vòng vận chuyển","P.ĐHSX"),
 ("Giấy decal nhiệt 58x40","2001146010","Cuộn","5-Tem cân Cas","P.ĐHSX"),
 ("Màng co quấn pallet","","Cuộn","6-Màng co","P.ĐHSX"),
 ("Bao đục 52 lỗ màu trắng (60x100cm)","","Kg","7-Bao đóng heo","P.ĐHSX"),
 ("Bao đục 52 lỗ màu đỏ (60x100cm)","","Kg","7-Bao đóng heo","P.ĐHSX"),
 ("Tấm PE 50x70 cấp đông","5008001135","Kg","8-Tấm PE","P.ĐHSX"),
 ("Túi PE 6x10","5008001131","Kg","9-Bao bỏ Etiquet","P.ĐHSX"),
 ("Mực in Ribbon 80mm x 300m","2001102652","Cuộn","10-Mực in heo khúc","P.ĐHSX"),
 ("Tem cân điện tử (2000 cái/cuộn)","7001008377","Cuộn","10-Mực in heo khúc","P.ĐHSX"),
 ("Bút mỡ","","Cây","11-Bút mỡ","P.ĐHSX"),
]
# phiếu gửi 02/12/2026 (xin cho T1/2027). Không nhập: màng co, bút mỡ, mực in, tem cân (xem NOTE)
d1=datetime.date(2026,12,2)
first = {
 "Bình nước uống 19 lít":15,"Giấy A4":20,"Thun lớn":2,"Thun nhỏ":2,"Bút lông kim đỏ":4,
 "Viết bi Thiên Long (xanh)":40,"Bao tay cao su":3,"Mực đóng mộc xanh":5,"Sáp đếm tiền":4,
 "Kim bấm số 10 (hộp lớn)":2,"Đồ gỡ kim":2,"Bút lông dầu mực đỏ":1,"Etiquet":20,
 "Nước rửa tay 180g":2,"Bút lông bảng (xanh)":2,"Ghim kẹp giấy":2,
 "Tem dán Te-food":12000,"Vòng vận chuyển":12000,"Giấy decal nhiệt 58x40":32,
 "Bao đục 52 lỗ màu trắng (60x100cm)":800,"Bao đục 52 lỗ màu đỏ (60x100cm)":800,
 "Tấm PE 50x70 cấp đông":50,"Túi PE 6x10":5,
}

wb=Workbook()
# ---------- THEO DÕI NĂM ----------
td=wb.active; td.title="THEO DÕI NĂM"
dm=wb.create_sheet("DANH MỤC"); ls=wb.create_sheet("LỊCH SỬ")
LSN="'LỊCH SỬ'"; DMN="'DANH MỤC'"

# ---------- DANH MỤC ----------
title(dm,"DANH MỤC MẶT HÀNG","Thêm mặt hàng mới ở dòng trống bên dưới (tối đa 60 mặt hàng). Tên không được trùng nhau.",7)
for i,h in enumerate(["STT","TÊN MẶT HÀNG","MÃ VẬT TƯ","ĐVT","PHIẾU","NƠI NHẬN","GHI CHÚ"],1):
    hdr(dm.cell(4,i,h))
dm.row_dimensions[4].height=24
for r in range(DM_FIRST,DM_LAST+1):
    k=r-DM_FIRST
    dm.cell(r,1,f'=IF(B{r}="","",ROW()-{DM_FIRST-1})')
    if k<len(items):
        n,m,u,p,nn=items[k]
        dm.cell(r,2,n); dm.cell(r,3,m or None); dm.cell(r,4,u); dm.cell(r,5,p); dm.cell(r,6,nn)
    for c in range(1,8):
        x=dm.cell(r,c); x.border=BOX; x.font=F(size=11)
        x.alignment=Alignment(horizontal="center" if c in(1,3,4) else "left",vertical="center")
        if r%2==0: x.fill=PatternFill("solid",fgColor=GREY)
for col,w in zip("ABCDEFG",[6,40,15,9,24,24,28]): dm.column_dimensions[col].width=w
dm.freeze_panes="A5"
dm.conditional_formatting.add(f"B{DM_FIRST}:B{DM_LAST}",FormulaRule(
    formula=[f'AND(B{DM_FIRST}<>"",COUNTIF($B${DM_FIRST}:$B${DM_LAST},B{DM_FIRST})>1)'],
    fill=PatternFill("solid",bgColor="FF9999"),font=Font(bold=True,color="9C0006")))

# ---------- LỊCH SỬ ----------
title(ls,"LỊCH SỬ GỬI NHU CẦU","Mỗi lần gửi = 1 dòng. Nhập cột màu trắng. Cột xám tự tính. Tháng dùng = tháng sau ngày gửi (có thể gõ đè nếu khác).",9)
heads=["STT","NGÀY GỬI","THÁNG DÙNG","NĂM DÙNG","MẶT HÀNG","ĐVT","SỐ LƯỢNG","PHIẾU","GHI CHÚ"]
for i,h in enumerate(heads,1): hdr(ls.cell(4,i,h))
ls.row_dimensions[4].height=24
dvl=DataValidation(type="list",formula1=f"={DMN}!$B${DM_FIRST}:$B${DM_LAST}",allow_blank=True,
    showErrorMessage=True,errorTitle="Sai tên",error="Chọn tên mặt hàng trong danh sách (thêm mới ở trang DANH MỤC).")
dvd=DataValidation(type="date",operator="greaterThan",formula1="36526",allow_blank=True,showErrorMessage=True,errorTitle="Sai ngày",error="Nhập ngày dạng 02/12/2026")
dvq=DataValidation(type="decimal",operator="greaterThan",formula1="0",allow_blank=True,showErrorMessage=True,errorTitle="Sai số",error="Số lượng phải là số lớn hơn 0")
dvm=DataValidation(type="whole",operator="between",formula1="1",formula2="12",allow_blank=True,showErrorMessage=True,errorTitle="Sai tháng",error="Tháng từ 1 đến 12")
for v in (dvl,dvd,dvq,dvm): ls.add_data_validation(v)
dvl.add(f"E{LS_FIRST}:E{LS_LAST}"); dvd.add(f"B{LS_FIRST}:B{LS_LAST}")
dvq.add(f"G{LS_FIRST}:G{LS_LAST}"); dvm.add(f"C{LS_FIRST}:C{LS_LAST}")
grey=PatternFill("solid",fgColor=GREY)
rows=[(n,first[n]) for (n,*_) in items if n in first]
for r in range(LS_FIRST,LS_LAST+1):
    k=r-LS_FIRST
    ls.cell(r,1,f'=IF(E{r}="","",ROW()-{LS_FIRST-1})')
    ls.cell(r,3,f'=IF(B{r}="","",MONTH(EDATE(B{r},1)))')
    ls.cell(r,4,f'=IF(B{r}="","",YEAR(EDATE(B{r},1)))')
    ls.cell(r,6,f'=IF(E{r}="","",IFERROR(VLOOKUP(E{r},{DMN}!$B${DM_FIRST}:$F${DM_LAST},3,FALSE),"?"))')
    ls.cell(r,8,f'=IF(E{r}="","",IFERROR(VLOOKUP(E{r},{DMN}!$B${DM_FIRST}:$F${DM_LAST},4,FALSE),"?"))')
    if k<len(rows):
        ls.cell(r,2,d1); ls.cell(r,5,rows[k][0]); ls.cell(r,7,rows[k][1])
        if rows[k][0]=="Etiquet": ls.cell(r,9,"Dùng lót tem dán heo khúc nóng")
    for c in range(1,10):
        x=ls.cell(r,c); x.border=BOX; x.font=F(size=11); x.alignment=Alignment(vertical="center",horizontal="left" if c in(5,9) else "center")
        if c in (1,3,4,6,8): x.fill=grey
    ls.cell(r,2).number_format="dd/mm/yyyy"; ls.cell(r,7).number_format="#,##0.##"
for col,w in zip("ABCDEFGHI",[6,13,11,10,38,9,12,22,36]): ls.column_dimensions[col].width=w
ls.freeze_panes="A5"
ls.auto_filter.ref=f"A4:I{LS_LAST}"
# mặt hàng không có trong danh mục -> đỏ
ls.conditional_formatting.add(f"E{LS_FIRST}:E{LS_LAST}",FormulaRule(
    formula=[f'AND(E{LS_FIRST}<>"",COUNTIF({DMN}!$B${DM_FIRST}:$B${DM_LAST},E{LS_FIRST})=0)'],
    fill=PatternFill("solid",bgColor="FF9999")))

# ---------- THEO DÕI NĂM ----------
title(td,"THEO DÕI NHU CẦU GỬI LÊN – TỔ TƯƠI SỐNG","Số liệu tự tính từ trang LỊCH SỬ. Đổi năm ở ô B3 để xem năm khác.",21)
td["A3"]="NĂM"; td["A3"].font=F(bold=True,size=12,color=NAVY); td["A3"].alignment=Alignment(horizontal="center")
td["B3"]=2027; td["B3"].font=F(bold=True,size=14,color="C00000"); td["B3"].fill=PatternFill("solid",fgColor=YEL)
td["B3"].border=BOX; td["B3"].alignment=Alignment(horizontal="center")
td["B3"].number_format="0"
dvy=DataValidation(type="whole",operator="between",formula1="2020",formula2="2100",showErrorMessage=True,error="Nhập năm, ví dụ 2027"); td.add_data_validation(dvy); dvy.add("B3")
td["D3"]="Số lần nhập trong năm:"; td["D3"].font=F(bold=True)
td["H3"]=f'=COUNTIF({LSN}!$D${LS_FIRST}:$D${LS_LAST},$B$3)'; td["H3"].font=F(bold=True,size=12,color=NAVY); td["H3"].alignment=Alignment(horizontal="center")
td["J3"]="Ngày gửi gần nhất:"; td["J3"].font=F(bold=True)
td["M3"]=f'=IF(COUNT({LSN}!$B${LS_FIRST}:$B${LS_LAST})=0,"",MAX({LSN}!$B${LS_FIRST}:$B${LS_LAST}))'
td.merge_cells("M3:O3"); td["M3"].number_format="dd/mm/yyyy"; td["M3"].font=F(bold=True,size=12,color=NAVY); td["M3"].alignment=Alignment(horizontal="center")
heads=["STT","TÊN MẶT HÀNG","ĐVT"]+list(range(1,13))+["TỔNG NĂM","SỐ THÁNG CÓ GỬI","TRUNG BÌNH / THÁNG","THÁNG CAO NHẤT","THÁNG GẦN NHẤT","SL GẦN NHẤT"]
for i,h in enumerate(heads,1):
    c=td.cell(5,i,h); hdr(c)
    if isinstance(h,int): c.number_format='"T"0'
td.row_dimensions[5].height=36
NUM='#,##0;-#,##0;"–"'
for r in range(6,6+(DM_LAST-DM_FIRST+1)):
    s=r-6+DM_FIRST
    td.cell(r,1,f'=IF(B{r}="","",ROW()-5)')
    td.cell(r,2,f'=IF({DMN}!B{s}="","",{DMN}!B{s})')
    td.cell(r,3,f'=IF(B{r}="","",{DMN}!D{s})')
    for m in range(1,13):
        col=3+m; cl=L(col)
        td.cell(r,col,f'=IF($B{r}="","",SUMIFS({LSN}!$G${LS_FIRST}:$G${LS_LAST},{LSN}!$E${LS_FIRST}:$E${LS_LAST},$B{r},{LSN}!$D${LS_FIRST}:$D${LS_LAST},$B$3,{LSN}!$C${LS_FIRST}:$C${LS_LAST},{cl}$5))').number_format=NUM
    td.cell(r,16,f'=IF($B{r}="","",SUM(D{r}:O{r}))').number_format=NUM
    td.cell(r,17,f'=IF($B{r}="","",COUNTIF(D{r}:O{r},">0"))').number_format='0;-0;"–"'
    td.cell(r,18,f'=IF($B{r}="","",IF(Q{r}=0,0,P{r}/Q{r}))').number_format='#,##0.0;-#,##0.0;"–"'
    td.cell(r,19,f'=IF($B{r}="","",IF(P{r}=0,"–",INDEX($D$5:$O$5,MATCH(MAX(D{r}:O{r}),D{r}:O{r},0))))').number_format='"T"0'
    td.cell(r,20,f'=IF($B{r}="","",IF(P{r}=0,"–",LOOKUP(2,1/(D{r}:O{r}>0),$D$5:$O$5)))').number_format='"T"0'
    td.cell(r,21,f'=IF($B{r}="","",IF(P{r}=0,"–",LOOKUP(2,1/(D{r}:O{r}>0),D{r}:O{r})))').number_format=NUM
    for c in range(1,22):
        x=td.cell(r,c); x.border=BOX; x.font=F(size=11)
        x.alignment=Alignment(vertical="center",horizontal="left" if c==2 else "center")
        if r%2==1: x.fill=grey
        if c in (16,18): x.font=F(size=11,bold=True,color=NAVY)
last=6+(DM_LAST-DM_FIRST)
# ẩn dòng trống: dùng lọc? giữ nguyên, tô nổi tháng cao hơn TB 30%
td.conditional_formatting.add(f"D6:O{last}",FormulaRule(
    formula=['AND(ISNUMBER(D6),D6>0,$Q6>=2,D6>$R6*1.3)'],fill=PatternFill("solid",bgColor="F8CBAD"),font=Font(bold=True,color="C00000")))
td.conditional_formatting.add(f"D6:O{last}",FormulaRule(
    formula=['AND(ISNUMBER(D6),D6>0,$Q6>=2,D6<$R6*0.7)'],fill=PatternFill("solid",bgColor="BDD7EE"),font=Font(color="1F4E79")))
td.conditional_formatting.add(f"D6:O{last}",FormulaRule(
    formula=['AND(ISNUMBER(D6),D6>0)'],fill=PatternFill("solid",bgColor="E2EFDA")))
td["A"+str(last+2)]="Cách đọc:"; td["A"+str(last+2)].font=F(bold=True)
notes=["• Trung bình / tháng = Tổng năm ÷ số tháng có gửi (chỉ tính tháng có nhập, tháng không gửi không bị tính 0).",
       "• Màu cam = tháng gửi cao hơn trung bình trên 30%. Màu xanh dương = thấp hơn trung bình trên 30% (chỉ báo khi đã có từ 2 tháng trở lên).",
       "• Ô trống / dấu – nghĩa là tháng đó không gửi mặt hàng này."]
for i,t in enumerate(notes): td.cell(last+3+i,1,t).font=F(size=10,color="595959")
td.column_dimensions["A"].width=6; td.column_dimensions["B"].width=40; td.column_dimensions["C"].width=8
for c in range(4,16): td.column_dimensions[L(c)].width=9
for c,w in zip(range(16,22),[11,11,13,11,11,11]): td.column_dimensions[L(c)].width=w
td.freeze_panes="D6"
td.sheet_view.zoomScale=90
for ws in (td,dm,ls):
    ws.sheet_view.showGridLines=False
    ws.page_setup.orientation="landscape"; ws.page_setup.paperSize=9
    ws.page_setup.fitToWidth=1; ws.page_setup.fitToHeight=0; ws.sheet_properties.pageSetUpPr.fitToPage=True
td.sheet_properties.tabColor=NAVY; dm.sheet_properties.tabColor="548235"; ls.sheet_properties.tabColor="BF8F00"
td.print_title_rows="5:5"
wb.properties.title="Theo dõi nhu cầu v1.0"; wb.properties.creator="Tổ Tươi Sống"
wb.save(OUT)
print("ok",len(items),"mặt hàng;",len(rows),"dòng lịch sử")
