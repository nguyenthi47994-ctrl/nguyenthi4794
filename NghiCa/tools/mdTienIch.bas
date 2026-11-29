Attribute VB_Name = "mdTienIch"
Option Explicit

' ===== Cong cu Phan cong nghi ca (v1.6): Tao thang moi, Them / Xoa nhan su =====
Private Const TOP_ROW As Long = {TOP}
Private Const BLOCK As Long = {BLOCK}
Private Const KHO_SLOT As Long = {KHO_SLOT}
Private Const BX_SLOT As Long = {BX_SLOT}
Private Const NW As Long = {NW}
Private Const DS_K1 As Long = {DS_K1}
Private Const DS_K2 As Long = {DS_K2}
Private Const DS_B1 As Long = {DS_B1}
Private Const DS_B2 As Long = {DS_B2}
Private Const L_K1 As Long = {L_K1}
Private Const L_K2 As Long = {L_K2}
Private Const L_B1 As Long = {L_B1}
Private Const L_B2 As Long = {L_B2}
Private Const MK As String = "040794"
Private Const L_TEN As Long = {L_TEN}
Private Const C_CON As Long = {C_CON}
Private Const R_SUMT As Long = {R_SUMT}
Private Const TEN_ANH As String = "AnhTongHop"

' Hop thoai hien du dau tieng Viet (MsgBox/InputBox goc khong hien duoc)
Private Declare PtrSafe Function MessageBoxW Lib "user32" (ByVal hWnd As LongPtr, ByVal lpText As LongPtr, ByVal lpCaption As LongPtr, ByVal uType As Long) As Long

Private Function TieuDe() As String
    TieuDe = «Phân công nghỉ ca»
End Function

Private Function HopThoai(ByVal noiDung As String, Optional ByVal kieu As Long = 0, Optional ByVal td As String = "") As Long
    If td = "" Then td = TieuDe()
    HopThoai = MessageBoxW(Application.hWnd, StrPtr(noiDung), StrPtr(td), kieu Or &H10000)
End Function

Private Function NhapChu(ByVal noiDung As String, Optional ByVal macDinh As String = "") As String
    Dim v As Variant
    v = Application.InputBox(Prompt:=noiDung, Title:=TieuDe(), Default:=macDinh, Type:=2)
    If VarType(v) = vbBoolean Then
        NhapChu = ""
    Else
        NhapChu = Trim(CStr(v))
    End If
End Function

Private Function TimSheet(wb As Workbook, maCode As String, ten As String) As Worksheet
    Dim s As Worksheet
    For Each s In wb.Worksheets
        If s.CodeName = maCode Then
            Set TimSheet = s
            Exit Function
        End If
    Next s
    For Each s In wb.Worksheets
        If s.Name = ten Then
            Set TimSheet = s
            Exit Function
        End If
    Next s
End Function

Private Function ShPC(wb As Workbook) As Worksheet
    Set ShPC = TimSheet(wb, "shPhanCong", «Phân công tuần»)
End Function

Private Function ShDS(wb As Workbook) As Worksheet
    Set ShDS = TimSheet(wb, "shDanhSach", «Danh sách»)
End Function

Private Function ShLich(wb As Workbook) As Worksheet
    Set ShLich = TimSheet(wb, "shLich", «Lịch nghỉ ca»)
End Function

Private Function RowDate(ByVal w As Long) As Long
    RowDate = TOP_ROW + w * BLOCK + 2
End Function

Private Function RowK1(ByVal w As Long) As Long
    RowK1 = TOP_ROW + w * BLOCK + 3
End Function

Private Function RowB1(ByVal w As Long) As Long
    RowB1 = RowK1(w) + KHO_SLOT
End Function

Private Function RowNote(ByVal w As Long) As Long
    RowNote = RowB1(w) + BX_SLOT + 3
End Function

Private Function DangMo(ByVal tenFile As String) As Boolean
    Dim b As Workbook
    For Each b In Workbooks
        If LCase(b.Name) = LCase(tenFile) Then DangMo = True
    Next b
End Function

Private Function LayMuc(col As Collection, ByVal khoa As String, ByRef kq As Variant) As Boolean
    On Error GoTo KhongCo
    kq = col(khoa)
    LayMuc = True
    Exit Function
KhongCo:
    LayMuc = False
End Function

Private Function LaNgay(ByVal v As Variant) As Boolean
    LaNgay = False
    If IsEmpty(v) Or IsError(v) Then Exit Function
    If Not IsNumeric(v) Then Exit Function
    If CDbl(v) < 1 Then Exit Function
    LaNgay = True
End Function

Private Function LaSoTuan(ByVal s As String) As Boolean
    LaSoTuan = False
    If s = "" Then Exit Function
    If Not IsNumeric(s) Then Exit Function
    If Val(s) < 0 Or Val(s) > 6 Then Exit Function
    If Val(s) <> Int(Val(s)) Then Exit Function
    LaSoTuan = True
End Function

' ---------- Mo file: tu den tuan ke ----------
Public Sub DenTuanKe()
    DiToiTuanKe ThisWorkbook
End Sub

Private Sub DiToiTuanKe(wb As Workbook)
    Dim pc As Worksheet, d0 As Variant, k As Long, thuHai As Date
    On Error GoTo Thoat
    Set pc = ShPC(wb)
    If pc Is Nothing Then Exit Sub
    d0 = pc.Cells(RowDate(0), 3).Value2
    If Not LaNgay(d0) Then Exit Sub
    thuHai = Date - Weekday(Date, vbMonday) + 8
    k = CLng(Int((CDbl(thuHai) - CDbl(d0)) / 7))
    If k < 0 Then k = 0
    If k > NW - 1 Then k = NW - 1
    pc.Activate
    Application.Goto pc.Range("A" & (TOP_ROW + k * BLOCK)), True
    DatAnhTongHop wb, k, True
    pc.Activate
    pc.Cells(RowK1(k), 3).Select
Thoat:
End Sub

' ---------- Anh song (camera) bang tong hop, dat ben phai tuan w ----------
' w = -1: giu vi tri, chi chinh lai kich thuoc. taoMoi = True: chua co thi tao.
Private Sub DatAnhTongHop(wb As Workbook, ByVal w As Long, ByVal taoMoi As Boolean)
    Dim pc As Worksheet, lich As Worksheet, shp As Object, src As Range
    Dim tren As Double, suKien As Boolean
    suKien = Application.EnableEvents
    On Error GoTo Thoat
    Set pc = ShPC(wb)
    Set lich = ShLich(wb)
    If pc Is Nothing Or lich Is Nothing Then Exit Sub
    Set src = lich.Range(lich.Cells(4, L_TEN), lich.Cells(R_SUMT, C_CON))
    Set shp = Nothing
    On Error Resume Next
    Set shp = pc.Shapes(TEN_ANH)
    On Error GoTo Thoat
    If shp Is Nothing Then
        If Not taoMoi Then Exit Sub
        If w < 0 Then w = 0
        Application.EnableEvents = False
        pc.Unprotect MK
        src.Copy
        pc.Pictures.Paste(Link:=True).Name = TEN_ANH
        Application.CutCopyMode = False
        Set shp = pc.Shapes(TEN_ANH)
    Else
        If w >= 0 Then
            tren = pc.Rows(TOP_ROW + w * BLOCK).Top
        Else
            tren = shp.Top
        End If
        If Abs(shp.Top - tren) < 1 And Abs(shp.Height - src.Height) < 1 And Abs(shp.Width - src.Width) < 1 Then Exit Sub
        Application.EnableEvents = False
        pc.Unprotect MK
    End If
    If w >= 0 Then
        tren = pc.Rows(TOP_ROW + w * BLOCK).Top
    Else
        tren = shp.Top
    End If
    shp.LockAspectRatio = 0
    shp.Left = pc.Columns(11).Left + 2
    shp.Top = tren
    shp.Width = src.Width
    shp.Height = src.Height
    shp.Placement = 2
Thoat:
    On Error Resume Next
    If Not pc Is Nothing Then
        If Not pc.ProtectContents Then KhoaLai pc, True
    End If
    Application.EnableEvents = suKien
End Sub

' Goi tu sheet Phan cong tuan khi bam vao 1 o: anh tong hop doi theo tuan dang xem
Public Sub DoiAnhTheoDong(ByVal r As Long)
    Dim w As Long
    If r < TOP_ROW Then Exit Sub
    w = (r - TOP_ROW) \ BLOCK
    If w > NW - 1 Then Exit Sub
    If Application.CutCopyMode <> False Then Exit Sub
    DatAnhTongHop ThisWorkbook, w, False
End Sub

' ---------- Lam gon danh sach (khong de dong trong o giua) ----------
Private Sub LamGon(ds As Worksheet, ByVal r1 As Long, ByVal r2 As Long, ByVal boNguoiDi As Boolean)
    Dim duLieu As Variant, kq() As Variant, r As Long, n As Long, c As Long
    duLieu = ds.Range(ds.Cells(r1, 2), ds.Cells(r2, 6)).Value
    ReDim kq(1 To r2 - r1 + 1, 1 To 5)
    n = 0
    For r = 1 To r2 - r1 + 1
        If Trim(CStr(duLieu(r, 2))) <> "" Then
            If Not (boNguoiDi And Trim(CStr(duLieu(r, 4))) <> "") Then
                n = n + 1
                For c = 1 To 5
                    kq(n, c) = duLieu(r, c)
                Next c
                If boNguoiDi Then kq(n, 3) = Empty
            End If
        End If
    Next r
    ds.Range(ds.Cells(r1, 2), ds.Cells(r2, 6)).ClearContents
    If n > 0 Then ds.Range(ds.Cells(r1, 2), ds.Cells(r1 + n - 1, 6)).Value = kq
End Sub

' ---------- Khoa lai sheet (choSua = cho to mau, them ghi chu) ----------
Private Sub KhoaLai(ws As Worksheet, ByVal choSua As Boolean)
    On Error Resume Next
    If choSua Then
        ws.Protect Password:=MK, DrawingObjects:=False, Contents:=True, Scenarios:=True, _
            AllowFormattingCells:=True, AllowFormattingColumns:=True, AllowFormattingRows:=True
    Else
        ws.Protect Password:=MK, DrawingObjects:=True, Contents:=True, Scenarios:=True, _
            AllowFormattingColumns:=True, AllowFormattingRows:=True
    End If
    If Err.Number <> 0 Then
        Err.Clear
        ws.Protect MK
    End If
End Sub

' ---------- Dua dinh dang o nhap ve mau chuan (dung khi tao thang moi) ----------
Private Sub DinhDangO(rg As Range, ByVal w As Long, ByVal mau As Long)
    With rg
        .Font.Name = "Arial"
        .Font.Size = 14
        .Font.Bold = True
        .Font.Italic = False
        .Font.Underline = -4142
        .Font.Strikethrough = False
        .Font.Color = mau
        .HorizontalAlignment = -4108
        .VerticalAlignment = -4108
        .ShrinkToFit = True
        If w = 0 Then
            .Interior.Color = RGB(237, 237, 237)
        Else
            .Interior.ColorIndex = -4142
            .Columns(7).Interior.Color = RGB(255, 248, 225)
        End If
    End With
End Sub

Private Sub DatLaiDinhDang(wb As Workbook)
    Dim pc As Worksheet, ds As Worksheet, w As Long, rg As Range
    Set pc = ShPC(wb)
    Set ds = ShDS(wb)
    pc.Unprotect MK
    For w = 0 To NW - 1
        DinhDangO pc.Range(pc.Cells(RowK1(w), 3), pc.Cells(RowK1(w) + KHO_SLOT - 1, 9)), w, RGB(31, 78, 121)
        DinhDangO pc.Range(pc.Cells(RowB1(w), 3), pc.Cells(RowB1(w) + BX_SLOT - 1, 9)), w, RGB(132, 60, 12)
        Set rg = pc.Range(pc.Cells(RowNote(w), 3), pc.Cells(RowNote(w), 9))
        rg.Interior.ColorIndex = -4142
        rg.Font.Name = "Arial"
        rg.Font.Size = 10
        rg.Font.Bold = False
        rg.Font.Italic = False
        rg.Font.Underline = -4142
        rg.Font.Strikethrough = False
        rg.Font.Color = RGB(192, 0, 0)
    Next w
    KhoaLai pc, True
    ds.Unprotect MK
    DinhDangDS ds.Range(ds.Cells(DS_K1, 2), ds.Cells(DS_K2, 6))
    DinhDangDS ds.Range(ds.Cells(DS_B1, 2), ds.Cells(DS_B2, 6))
    KhoaLai ds, True
End Sub

Private Sub DinhDangDS(rg As Range)
    rg.Interior.Color = RGB(255, 242, 204)
    rg.Font.Name = "Arial"
    rg.Font.Size = 11
    rg.Font.Bold = False
    rg.Font.Italic = False
    rg.Font.Underline = -4142
    rg.Font.Strikethrough = False
    rg.Font.Color = RGB(0, 0, 0)
    rg.Columns(2).Font.Bold = True
    rg.Columns(5).Font.Size = 10
End Sub

' ---------- An dong trong o sheet Lich nghi ca ----------
Private Sub AnDongTrong(wb As Workbook)
    Dim lich As Worksheet, r As Long
    Set lich = ShLich(wb)
    If lich Is Nothing Then Exit Sub
    On Error Resume Next
    lich.Unprotect MK
    lich.Calculate
    For r = L_K1 To L_K2
        lich.Rows(r).Hidden = (Len(lich.Cells(r, 3).Text) = 0)
    Next r
    For r = L_B1 To L_B2
        lich.Rows(r).Hidden = (Len(lich.Cells(r, 3).Text) = 0)
    Next r
    KhoaLai lich, False
    DatAnhTongHop wb, -1, False
End Sub

' ================= TAO THANG MOI =================
Public Sub TaoThangMoi()
    Dim pc As Worksheet
    Dim thangCu As Long, namCu As Long, thang As Long, nam As Long
    Dim s As String, goiY As String, soCa As String, parts() As String
    Dim duongDan As String, tenFile As String
    Dim msg As String, kq As String

    Set pc = ShPC(ThisWorkbook)
    If pc Is Nothing Then
        HopThoai «Không tìm thấy sheet Phân công tuần.», vbExclamation, TieuDe
        Exit Sub
    End If
    thangCu = Val(pc.Range("C2").Value)
    namCu = Val(pc.Range("E2").Value)
    If thangCu >= 12 Then
        goiY = "1/" & (namCu + 1)
    Else
        goiY = (thangCu + 1) & "/" & namCu
    End If
    s = NhapChu(«Nhập tháng mới (ví dụ: 12/2026):», goiY)
    If s = "" Then Exit Sub
    parts = Split(s, "/")
    If UBound(parts) <> 1 Then
        HopThoai «Nhập sai. Ví dụ đúng: 12/2026», vbExclamation, TieuDe
        Exit Sub
    End If
    thang = Val(parts(0))
    nam = Val(parts(1))
    If thang < 1 Or thang > 12 Or nam < 2000 Or nam > 2100 Then
        HopThoai «Tháng hoặc năm không hợp lệ.», vbExclamation, TieuDe
        Exit Sub
    End If
    soCa = NhapChu(«Số ca nghỉ của tháng » & thang & "/" & nam & ":", CStr(pc.Range("H2").Value))
    If soCa = "" Then Exit Sub
    If Not IsNumeric(soCa) Then
        HopThoai «Số ca phải là số.», vbExclamation, TieuDe
        Exit Sub
    End If
    If ThisWorkbook.Path = "" Then
        HopThoai «Hãy lưu file này vào máy trước rồi mới tạo tháng mới.», vbExclamation, TieuDe
        Exit Sub
    End If
    tenFile = "Nghi_Ca_T" & Format(thang, "00") & "_" & nam & ".xlsm"
    duongDan = ThisWorkbook.Path & Application.PathSeparator & tenFile
    If LCase(duongDan) = LCase(ThisWorkbook.FullName) Then
        HopThoai «Tháng mới trùng với file đang mở.», vbExclamation, TieuDe
        Exit Sub
    End If
    If Dir(duongDan) <> "" Then
        msg = «Đã có file » & tenFile & vbCrLf & «Để tránh ghi đè, hãy đổi tên hoặc chuyển file đó đi chỗ khác rồi bấm lại.»
        HopThoai msg, vbExclamation, TieuDe
        Exit Sub
    End If
    If DangMo(tenFile) Then
        HopThoai «Đang mở 1 file cùng tên » & tenFile & «. Hãy đóng file đó trước.», vbExclamation, TieuDe
        Exit Sub
    End If
    msg = «Sẽ tạo file mới: » & tenFile & vbCrLf & «File tháng hiện tại giữ nguyên.» & vbCrLf & vbCrLf & «Tiếp tục?»
    If HopThoai(msg, vbYesNo + vbQuestion, TieuDe) <> vbYes Then Exit Sub
    If Not ThisWorkbook.Saved Then
        If HopThoai(«Lưu các thay đổi của file tháng hiện tại trước?», vbYesNo + vbQuestion, TieuDe) = vbYes Then ThisWorkbook.Save
    End If

    kq = TaoFileThang(thang, nam, CDbl(soCa), duongDan)
    If kq <> "" Then
        HopThoai «Có lỗi khi tạo tháng mới: » & kq, vbCritical, TieuDe
        Exit Sub
    End If
    DiToiTuanKe Workbooks(tenFile)
    msg = «Đã tạo xong tháng » & thang & "/" & nam & vbCrLf & duongDan & vbCrLf & vbCrLf & _
          «Người có điền Đến tuần đã được bỏ khỏi danh sách tháng mới.»
    HopThoai msg, vbInformation, TieuDe
End Sub

' Gom ten da xep theo tung ngay (khoa = "D" & so ngay)
Public Function GomDuLieu(wb As Workbook) As Collection
    Dim pc As Worksheet, col As New Collection, w As Long, d As Long, v As Variant
    Set pc = ShPC(wb)
    For w = 0 To NW - 1
        For d = 0 To 6
            v = pc.Cells(RowDate(w), 3 + d).Value2
            If LaNgay(v) Then
                col.Add Array(pc.Range(pc.Cells(RowK1(w), 3 + d), pc.Cells(RowK1(w) + KHO_SLOT - 1, 3 + d)).Value, _
                              pc.Range(pc.Cells(RowB1(w), 3 + d), pc.Cells(RowB1(w) + BX_SLOT - 1, 3 + d)).Value, _
                              pc.Cells(RowNote(w), 3 + d).Value), "D" & CStr(CLng(v))
            End If
        Next d
    Next w
    Set GomDuLieu = col
End Function

' Doi file wbMoi sang thang moi: doi thang/nam/so ca, chep ten theo ngay, lam gon danh sach
Public Sub ChuyenThang(wbMoi As Workbook, col As Collection, ByVal thang As Long, ByVal nam As Long, ByVal soCa As Double)
    Dim pc2 As Worksheet, ds2 As Worksheet, w As Long, d As Long, v As Variant, a As Variant
    Dim rK As Range, rB As Range
    Set pc2 = ShPC(wbMoi)
    Set ds2 = ShDS(wbMoi)
    pc2.Range("C2").Value = thang
    pc2.Range("E2").Value = nam
    pc2.Range("H2").Value = soCa
    pc2.Calculate
    For w = 0 To NW - 1
        For d = 0 To 6
            Set rK = pc2.Range(pc2.Cells(RowK1(w), 3 + d), pc2.Cells(RowK1(w) + KHO_SLOT - 1, 3 + d))
            Set rB = pc2.Range(pc2.Cells(RowB1(w), 3 + d), pc2.Cells(RowB1(w) + BX_SLOT - 1, 3 + d))
            v = pc2.Cells(RowDate(w), 3 + d).Value2
            a = Empty
            If LaNgay(v) Then
                If Not LayMuc(col, "D" & CStr(CLng(v)), a) Then a = Empty
            End If
            rK.ClearContents
            rB.ClearContents
            pc2.Cells(RowNote(w), 3 + d).ClearContents
            If IsArray(a) Then
                rK.Value = a(0)
                rB.Value = a(1)
                pc2.Cells(RowNote(w), 3 + d).Value = a(2)
            End If
        Next d
    Next w
    LamGon ds2, DS_K1, DS_K2, True
    LamGon ds2, DS_B1, DS_B2, True
    DatLaiDinhDang wbMoi
    AnDongTrong wbMoi
End Sub

' Xu ly tao file thang moi. Tra ve "" neu xong, nguoc lai la noi dung loi.
Public Function TaoFileThang(ByVal thang As Long, ByVal nam As Long, ByVal soCa As Double, ByVal duongDan As String) As String
    Dim col As Collection, wbMoi As Workbook
    Set col = GomDuLieu(ThisWorkbook)
    On Error GoTo Loi
    Application.ScreenUpdating = False
    Application.EnableEvents = False
    ThisWorkbook.SaveCopyAs duongDan
    Set wbMoi = Workbooks.Open(duongDan)
    ChuyenThang wbMoi, col, thang, nam, soCa
    wbMoi.Save
    Application.EnableEvents = True
    Application.ScreenUpdating = True
    TaoFileThang = ""
    Exit Function
Loi:
    Application.EnableEvents = True
    Application.ScreenUpdating = True
    TaoFileThang = Err.Description & " (" & Err.Number & ")"
End Function

' ================= THEM NHAN SU =================
Public Sub ThemNhanSu()
    Dim ds As Worksheet, t As String, tenTo As String, laKho As Boolean
    Dim ten As String, vt As String, tu As String, msg As String, kq As String
    Set ds = ShDS(ThisWorkbook)
    If ds Is Nothing Then Exit Sub
    t = NhapChu(«Thêm vào tổ nào?» & vbCrLf & «Gõ 1 = KHO, 2 = BỐC XẾP», "1")
    If t = "" Then Exit Sub
    If t = "1" Then
        laKho = True
        tenTo = "KHO"
    ElseIf t = "2" Then
        laKho = False
        tenTo = «BỐC XẾP»
    Else
        HopThoai «Chỉ gõ 1 hoặc 2.», vbExclamation, TieuDe
        Exit Sub
    End If
    ten = NhapChu(«Họ và tên người mới (tổ » & tenTo & "):")
    If ten = "" Then Exit Sub
    vt = NhapChu(«Tên viết tắt (dùng để xếp lịch, không được trùng trong tổ):», Mid(ten, InStrRev(ten, " ") + 1))
    If vt = "" Then Exit Sub
    msg = «Bắt đầu làm từ tuần mấy?» & vbCrLf & «0 = Tuần cũ, 1 đến 6 = Tuần 1 đến Tuần 6.» & vbCrLf & «Để trống nếu làm cả tháng.»
    tu = NhapChu(msg, "")
    kq = ThemNguoi(laKho, ten, vt, tu)
    If kq <> "" Then
        HopThoai kq, vbExclamation, TieuDe
    Else
        HopThoai «Đã thêm » & ten & " (" & vt & «) vào tổ » & tenTo & ".", vbInformation, TieuDe
    End If
End Sub

' Them 1 nguoi. Tra ve "" neu xong, nguoc lai la loi.
Public Function ThemNguoi(ByVal laKho As Boolean, ByVal ten As String, ByVal vt As String, ByVal tu As String) As String
    Dim ds As Worksheet, r1 As Long, r2 As Long, r As Long, rTrong As Long
    Set ds = ShDS(ThisWorkbook)
    ten = Trim(ten)
    vt = Trim(vt)
    tu = Trim(tu)
    If laKho Then
        r1 = DS_K1
        r2 = DS_K2
    Else
        r1 = DS_B1
        r2 = DS_B2
    End If
    If ten = "" Or vt = "" Then
        ThemNguoi = «Chưa nhập họ tên hoặc viết tắt.»
        Exit Function
    End If
    If tu <> "" And Not LaSoTuan(tu) Then
        ThemNguoi = «Số tuần chỉ từ 0 đến 6.»
        Exit Function
    End If
    rTrong = 0
    For r = r1 To r2
        If LCase(Trim(CStr(ds.Cells(r, 3).Value))) = LCase(vt) Then
            ThemNguoi = «Viết tắt » & vt & « đã có người dùng. Hãy chọn tên khác, ví dụ: » & vt & " 2"
            Exit Function
        End If
        If rTrong = 0 And Trim(CStr(ds.Cells(r, 3).Value)) = "" Then rTrong = r
    Next r
    If rTrong = 0 Then
        ThemNguoi = «Tổ này đã hết chỗ trống.»
        Exit Function
    End If
    ds.Cells(rTrong, 2).Value = ten
    ds.Cells(rTrong, 3).Value = vt
    If tu = "" Then
        ds.Cells(rTrong, 4).ClearContents
    Else
        ds.Cells(rTrong, 4).Value = CLng(Val(tu))
    End If
    ds.Cells(rTrong, 5).ClearContents
    ds.Cells(rTrong, 6).ClearContents
    LamGon ds, r1, r2, False
    AnDongTrong ThisWorkbook
    ThemNguoi = ""
End Function

' ================= XOA NHAN SU =================
Public Sub XoaNhanSu()
    Dim ds As Worksheet, r As Long, ten As String, vt As String
    Dim tl As Long, den As String, msg As String, kq As String, dem As Long
    Set ds = ShDS(ThisWorkbook)
    If ds Is Nothing Then Exit Sub
    If Not ActiveSheet Is ds Then
        HopThoai «Vào sheet Danh sách, bấm vào dòng người cần xóa, rồi bấm nút XÓA NHÂN SỰ.», vbInformation, TieuDe
        Exit Sub
    End If
    r = ActiveCell.Row
    If Not ((r >= DS_K1 And r <= DS_K2) Or (r >= DS_B1 And r <= DS_B2)) Then
        HopThoai «Hãy bấm vào dòng có tên người cần xóa.», vbInformation, TieuDe
        Exit Sub
    End If
    vt = Trim(CStr(ds.Cells(r, 3).Value))
    ten = Trim(CStr(ds.Cells(r, 2).Value))
    If vt = "" Then
        HopThoai «Dòng này đang trống.», vbInformation, TieuDe
        Exit Sub
    End If
    msg = ten & " (" & vt & ")" & vbCrLf & vbCrLf & _
          «Bấm YES (Có): nghỉ việc / chuyển tổ giữa tháng, giữ các ca đã nghỉ.» & vbCrLf & _
          «Bấm NO (Không): xóa hẳn (nhập nhầm).» & vbCrLf & _
          «Bấm CANCEL (Hủy): không làm gì.»
    tl = HopThoai(msg, vbYesNoCancel + vbQuestion, «Xóa nhân sự»)
    If tl = vbCancel Then Exit Sub
    If tl = vbYes Then
        msg = ten & «: làm tới hết tuần mấy?» & vbCrLf & «0 = Tuần cũ, 1 đến 6 = Tuần 1 đến Tuần 6.»
        den = NhapChu(msg, "")
        If den = "" Then Exit Sub
        kq = XoaNguoi(r, False, den)
        If kq <> "" Then
            HopThoai kq, vbExclamation, TieuDe
        Else
            msg = «Đã ghi: » & vt & « làm tới hết Tuần » & den & "." & vbCrLf & _
                  «Từ tuần sau không tính và không hiện trong danh sách chưa nghỉ.» & vbCrLf & _
                  «Sang tháng mới sẽ tự bỏ khỏi danh sách.»
            HopThoai msg, vbInformation, TieuDe
        End If
        Exit Sub
    End If
    dem = DemTrongLich(r)
    msg = «Xóa hẳn » & ten & " (" & vt & «) khỏi danh sách?»
    If dem > 0 Then msg = msg & vbCrLf & vbCrLf & «Người này đang có » & dem & « lần trong lịch tuần. Các tên đó cũng sẽ bị xóa.»
    If HopThoai(msg, vbYesNo + vbExclamation, «Xóa nhân sự») <> vbYes Then Exit Sub
    kq = XoaNguoi(r, True, "")
    If kq <> "" Then
        HopThoai kq, vbExclamation, TieuDe
    Else
        HopThoai «Đã xóa » & ten & ".", vbInformation, TieuDe
    End If
End Sub

' Dem so lan nguoi o dong r (sheet Danh sach) dang co trong lich tuan
Public Function DemTrongLich(ByVal r As Long) As Long
    Dim ds As Worksheet, pc As Worksheet, vt As String, w As Long, rs As Long, n As Long, laKho As Boolean
    Set ds = ShDS(ThisWorkbook)
    Set pc = ShPC(ThisWorkbook)
    vt = Trim(CStr(ds.Cells(r, 3).Value))
    laKho = (r <= DS_K2)
    If laKho Then n = KHO_SLOT Else n = BX_SLOT
    DemTrongLich = 0
    If vt = "" Then Exit Function
    For w = 0 To NW - 1
        If laKho Then rs = RowK1(w) Else rs = RowB1(w)
        DemTrongLich = DemTrongLich + Application.WorksheetFunction.CountIf(pc.Range(pc.Cells(rs, 3), pc.Cells(rs + n - 1, 9)), vt)
    Next w
End Function

' xoaHan = True: xoa dong + xoa ten trong lich. xoaHan = False: ghi Den tuan = den.
Public Function XoaNguoi(ByVal r As Long, ByVal xoaHan As Boolean, ByVal den As String) As String
    Dim ds As Worksheet, pc As Worksheet, r1 As Long, r2 As Long, laKho As Boolean, vt As String
    Dim w As Long, d As Long, rs As Long, n As Long, i As Long, k As Long
    Dim vals As Variant, kq() As Variant
    Set ds = ShDS(ThisWorkbook)
    Set pc = ShPC(ThisWorkbook)
    If r >= DS_K1 And r <= DS_K2 Then
        r1 = DS_K1
        r2 = DS_K2
        laKho = True
    ElseIf r >= DS_B1 And r <= DS_B2 Then
        r1 = DS_B1
        r2 = DS_B2
        laKho = False
    Else
        XoaNguoi = «Dòng không thuộc danh sách.»
        Exit Function
    End If
    vt = Trim(CStr(ds.Cells(r, 3).Value))
    If vt = "" Then
        XoaNguoi = «Dòng này đang trống.»
        Exit Function
    End If
    If Not xoaHan Then
        den = Trim(den)
        If Not LaSoTuan(den) Then
            XoaNguoi = «Số tuần chỉ từ 0 đến 6.»
            Exit Function
        End If
        If Trim(CStr(ds.Cells(r, 4).Value)) <> "" Then
            If Val(den) < Val(ds.Cells(r, 4).Value) Then
                XoaNguoi = «Đến tuần không được nhỏ hơn Từ tuần.»
                Exit Function
            End If
        End If
        ds.Cells(r, 5).Value = CLng(Val(den))
        AnDongTrong ThisWorkbook
        XoaNguoi = ""
        Exit Function
    End If
    If laKho Then n = KHO_SLOT Else n = BX_SLOT
    If DemTrongLich(r) > 0 Then
        For w = 0 To NW - 1
            If laKho Then rs = RowK1(w) Else rs = RowB1(w)
            For d = 0 To 6
                vals = pc.Range(pc.Cells(rs, 3 + d), pc.Cells(rs + n - 1, 3 + d)).Value
                ReDim kq(1 To n, 1 To 1)
                k = 0
                For i = 1 To n
                    If Trim(CStr(vals(i, 1))) <> "" And LCase(Trim(CStr(vals(i, 1)))) <> LCase(vt) Then
                        k = k + 1
                        kq(k, 1) = vals(i, 1)
                    End If
                Next i
                pc.Range(pc.Cells(rs, 3 + d), pc.Cells(rs + n - 1, 3 + d)).ClearContents
                If k > 0 Then pc.Range(pc.Cells(rs, 3 + d), pc.Cells(rs + k - 1, 3 + d)).Value = kq
            Next d
        Next w
    End If
    ds.Range(ds.Cells(r, 2), ds.Cells(r, 6)).ClearContents
    LamGon ds, r1, r2, False
    AnDongTrong ThisWorkbook
    XoaNguoi = ""
End Function
