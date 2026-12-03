Option Explicit
' ===== BAO CAO LAO DONG - KHO + BOC XEP - macro v2.1 =====
' File nguon UTF-8. Chu co dau chi duoc viet trong V("...") -> luc tao file se doi sang ma \uXXXX.
' Thong bao dung MessageBoxW (hien du chu tieng Viet co dau).

#If VBA7 Then
Private Declare PtrSafe Function MessageBoxW Lib "user32" (ByVal hWnd As LongPtr, ByVal lpText As LongPtr, ByVal lpCaption As LongPtr, ByVal uType As Long) As Long
#Else
Private Declare Function MessageBoxW Lib "user32" (ByVal hWnd As Long, ByVal lpText As Long, ByVal lpCaption As Long, ByVal uType As Long) As Long
#End If

Private Const SH_IN As String = "IN PHIEU"
Private Const SH_PK As String = "PHIEU KHO"
Private Const SH_PB As String = "PHIEU BOC XEP"
Private Const SH_LK As String = "LICH KHO"
Private Const SH_LB As String = "LICH BOC XEP"
Private Const SH_TH As String = "TONG HOP TUAN"
Private Const SH_DS As String = "DANH SACH"
Private Const SH_TT As String = "TINH TOAN"
Private Const VUNG_LK As String = "E5:K32"
Private Const VUNG_LB As String = "E5:K21"
Private Const BLK As Long = 40
Private Const BW As Long = 10
Private Const DS0 As Long = 5
Private Const DS1 As Long = 64

Private Const MB_OK As Long = 0
Private Const MB_YESNOCANCEL As Long = 3
Private Const MB_YESNO As Long = 4
Private Const MB_ICONERROR As Long = 16
Private Const MB_ICONQUESTION As Long = 32
Private Const MB_ICONWARNING As Long = 48
Private Const MB_ICONINFO As Long = 64
Private Const MB_DEFBUTTON2 As Long = 256
Private Const IDYES As Long = 6
Private Const IDNO As Long = 7

' ---------- ham phu ----------
' Doi 4 ky tu hex (vd "1EA1") ra so, tu tinh tay - khong phu thuoc CLng/Val
Private Function Hex4(ByVal h As String) As Long
    Dim k As Long, n As Long, d As Long
    For k = 1 To Len(h)
        d = InStr(1, "0123456789ABCDEF", UCase$(Mid$(h, k, 1))) - 1
        If d < 0 Then d = 0
        n = n * 16 + d
    Next k
    If n > 32767 Then n = n - 65536
    Hex4 = n
End Function

Private Function V(ByVal s As String) As String
    Dim i As Long, kq As String, c As String
    i = 1
    Do While i <= Len(s)
        c = Mid$(s, i, 1)
        If c = "\" And Mid$(s, i + 1, 1) = "u" Then
            kq = kq & ChrW(Hex4(Mid$(s, i + 2, 4)))
            i = i + 6
        ElseIf c = "\" And Mid$(s, i + 1, 1) = "n" Then
            kq = kq & vbCrLf
            i = i + 2
        Else
            kq = kq & c
            i = i + 1
        End If
    Loop
    V = kq
End Function

' Doi gia tri o thanh chu, o bi loi (#N/A...) thi tra ve rong - tranh loi Type mismatch
Private Function SS(ByVal v As Variant) As String
    If IsError(v) Then
        SS = ""
    ElseIf IsEmpty(v) Or IsNull(v) Then
        SS = ""
    Else
        SS = CStr(v)
    End If
End Function

'@@HOI_BEGIN
Private Function Hoi(ByVal noiDung As String, ByVal tieuDe As String, ByVal kieu As Long) As Long
    Hoi = MessageBoxW(Application.hWnd, StrPtr(noiDung), StrPtr(tieuDe), kieu Or &H40000)
End Function
'@@HOI_END

Private Function Ngay0() As Date
    Ngay0 = ThisWorkbook.Worksheets(SH_LK).Range("E4").Value
End Function

Private Function CoNgay() As Boolean
    If IsDate(ThisWorkbook.Worksheets(SH_LK).Range("E4").Value) Then
        CoNgay = True
    Else
        Hoi V("Chưa có ngày THỨ HAI ở ô E4 (sheet LICH KHO).\n\nHãy gõ ngày thứ Hai đầu tuần rồi bấm lại."), V("THIẾU NGÀY"), MB_OK Or MB_ICONWARNING
        CoNgay = False
    End If
End Function

Private Function TenThu(ByVal idx As Long) As String
    ' idx 0..6
    If idx = 6 Then
        TenThu = V("Chủ nhật")
    Else
        TenThu = V("Thứ ") & (idx + 2)
    End If
End Function

Private Function DemCot(ByVal rg As Range, ByVal ds As Range) As Long
    Dim c As Range, s As String, n As Long
    For Each c In rg.Cells
        s = SS(c.Value)
        If s <> "" Then
            If Application.WorksheetFunction.CountIf(ds, s) = 0 Then n = n + 1
        End If
    Next c
    DemCot = n
End Function

' Dem o ten SAI chi trong ngay + to dang in (toIdx 1/2/3, ngay 1..7 hoac 0 = ca tuan)
Private Function DemTenSai(ByVal toIdx As Integer, ByVal ngay As Integer) As Long
    Dim ds As Range, i As Long, n As Long
    Set ds = ThisWorkbook.Worksheets(SH_DS).Range("C5:C64")
    For i = 0 To 6
        If ngay = 0 Or ngay = i + 1 Then
            If toIdx <> 2 Then n = n + DemCot(ThisWorkbook.Worksheets(SH_LK).Range(VUNG_LK).Columns(i + 1), ds)
            If toIdx <> 1 Then n = n + DemCot(ThisWorkbook.Worksheets(SH_LB).Range(VUNG_LB).Columns(i + 1), ds)
        End If
    Next i
    DemTenSai = n
End Function

Private Function DemTrongLich(ByVal ten As String) As Long
    If ten = "" Then Exit Function
    DemTrongLich = Application.WorksheetFunction.CountIf(ThisWorkbook.Worksheets(SH_LK).Range(VUNG_LK), ten) + _
                   Application.WorksheetFunction.CountIf(ThisWorkbook.Worksheets(SH_LB).Range(VUNG_LB), ten)
End Function

' Danh sach nguoi CO trong DANH SACH nhung KHONG co trong lich ngay idx (0..6), chi tinh to can in
Private Function ThieuLich(ByVal idx As Long, ByVal toIdx As Integer, ByRef soNguoi As Long) As String
    Dim tt As Worksheet, r As Long, ten As String, toNgay As String, kq As String, cTo As Long, cTong As Long
    Set tt = ThisWorkbook.Worksheets(SH_TT)
    cTo = 3 + idx * BW + 2
    cTong = 3 + idx * BW + 8
    For r = DS0 To DS1
        ten = SS(tt.Cells(r, 1).Value)
        If ten <> "" Then
            If Val(SS(tt.Cells(r, cTong).Value)) = 0 Then
                toNgay = SS(tt.Cells(r, cTo).Value)
                If toIdx = 3 Or (toIdx = 1 And toNgay = "KHO") Or (toIdx = 2 And toNgay = "BX") Then
                    soNguoi = soNguoi + 1
                    If soNguoi <= 12 Then kq = kq & "      - " & ten & "  (" & toNgay & ")" & vbCrLf
                End If
            End If
        End If
    Next r
    ThieuLich = kq
End Function

Private Function KiemTraTruocKhiIn(ByVal toIdx As Integer, ByVal ngay As Integer) As Boolean
    ' ngay: 1..7 = 1 ngay, 0 = ca tuan
    Dim nSai As Long, msg As String, i As Long, d0 As Date, tong As Long, n As Long, s As String, coLoi As Boolean
    d0 = Ngay0()
    nSai = DemTenSai(toIdx, ngay)
    If nSai > 0 Then
        msg = msg & V("1. Lịch (tổ + ngày đang in) có ") & nSai & V(" ô tên SAI (tô ĐỎ) - không khớp DANH SÁCH.\n    Những ô này KHÔNG được tính lên phiếu.\n\n")
        coLoi = True
    End If
    For i = 0 To 6
        If ngay = 0 Or ngay = i + 1 Then
            n = 0
            s = ThieuLich(i, toIdx, n)
            If n > 0 Then
                If tong = 0 Then msg = msg & IIf(coLoi, "2. ", "1. ") & V("Có người THIẾU TÊN trong lịch (không có ca, không nghỉ):\n")
                msg = msg & "   " & TenThu(i) & " " & Format(d0 + i, "dd/mm") & ": " & n & V(" người") & vbCrLf & s
                If n > 12 Then msg = msg & V("      ... và ") & (n - 12) & V(" người nữa") & vbCrLf
                tong = tong + n
            End If
        End If
    Next i
    If tong > 0 Then
        msg = msg & V("   → Trên phiếu, những người này để TRỐNG (dòng tô vàng).\n")
        coLoi = True
    End If
    If Not coLoi Then
        KiemTraTruocKhiIn = True
        Exit Function
    End If
    msg = V("⚠  KIỂM TRA TRƯỚC KHI IN\n────────────────────────────\n\n") & msg & _
          V("\n────────────────────────────\nYES  =  Vẫn IN tiếp\nNO   =  Dừng lại để sửa lịch")
    KiemTraTruocKhiIn = (Hoi(msg, V("CẢNH BÁO - THIẾU / SAI TÊN"), MB_YESNO Or MB_ICONWARNING Or MB_DEFBUTTON2) = IDYES)
End Function

Private Function CheDoXem() As Boolean
    CheDoXem = (InStr(1, SS(ThisWorkbook.Worksheets(SH_IN).Range("C4").Value), "XEM", vbTextCompare) > 0)
End Function

Private Sub InMotKhoi(ByVal tenSheet As String, ByVal idx As Long, ByVal xem As Boolean)
    Dim ws As Worksheet, cu As String, r0 As Long, khoa As Boolean
    Set ws = ThisWorkbook.Worksheets(tenSheet)
    r0 = 1 + idx * BLK
    khoa = ws.ProtectContents
    If khoa Then ws.Unprotect
    cu = ws.PageSetup.PrintArea
    On Error GoTo XONG
    ws.PageSetup.PrintArea = "$A$" & r0 & ":$F$" & (r0 + BLK - 1)
    ws.PrintOut Preview:=xem
XONG:
    ws.PageSetup.PrintArea = cu
    If khoa Then ws.Protect DrawingObjects:=True, Contents:=True, Scenarios:=True
End Sub

Private Sub InPhieu(ByVal toIdx As Integer, ByVal ngay As Integer)
    ' toIdx: 1 = KHO, 2 = BOC XEP, 3 = ca 2 to ; ngay: 1..7, 0 = ca tuan
    Dim xem As Boolean, soTrang As Long, moTa As String, d0 As Date
    If Not CoNgay() Then Exit Sub
    Application.Calculate
    d0 = Ngay0()
    If Not KiemTraTruocKhiIn(toIdx, ngay) Then Exit Sub
    xem = CheDoXem()
    Select Case toIdx
        Case 1: moTa = V("KHO")
        Case 2: moTa = V("BỐC XẾP")
        Case Else: moTa = V("KHO + BỐC XẾP")
    End Select
    If ngay = 0 Then
        soTrang = IIf(toIdx = 3, 14, 7)
        If Not xem Then
            If Hoi(V("▶  IN CẢ TUẦN - ") & moTa & vbCrLf & vbCrLf & V("Từ ") & Format(d0, "dd/mm") & V(" đến ") & Format(d0 + 6, "dd/mm/yyyy") & vbCrLf & _
                   V("Số trang: ") & soTrang & V(" trang A4\n\nYES = In ngay      NO = Hủy"), V("XÁC NHẬN IN"), MB_YESNO Or MB_ICONQUESTION) <> IDYES Then Exit Sub
        End If
        If toIdx = 3 Then
            ThisWorkbook.Worksheets(Array(SH_PK, SH_PB)).PrintOut Preview:=xem
        ElseIf toIdx = 1 Then
            ThisWorkbook.Worksheets(SH_PK).PrintOut Preview:=xem
        Else
            ThisWorkbook.Worksheets(SH_PB).PrintOut Preview:=xem
        End If
    Else
        soTrang = IIf(toIdx = 3, 2, 1)
        If toIdx = 1 Or toIdx = 3 Then InMotKhoi SH_PK, ngay - 1, xem
        If toIdx = 2 Or toIdx = 3 Then InMotKhoi SH_PB, ngay - 1, xem
    End If
    If Not xem Then Application.StatusBar = V("Đã gửi lệnh in ") & soTrang & V(" trang - ") & moTa
    ThisWorkbook.Worksheets(SH_IN).Activate
End Sub

' ---------- nut dieu huong ----------
Public Sub VeBangIn()
    ThisWorkbook.Worksheets(SH_IN).Activate
    ThisWorkbook.Worksheets(SH_IN).Range("C4").Select
End Sub

Public Sub InTongHop()
    If Not CoNgay() Then Exit Sub
    Application.Calculate
    ThisWorkbook.Worksheets(SH_TH).PrintOut Preview:=CheDoXem()
End Sub

' ---------- nhan su ----------
Public Sub ThemNhanSu()
    Dim ws As Worksheet, r As Long
    Set ws = ThisWorkbook.Worksheets(SH_DS)
    For r = DS0 To DS1
        If Trim(SS(ws.Cells(r, 2).Value)) = "" And Trim(SS(ws.Cells(r, 3).Value)) = "" Then Exit For
    Next r
    If r > DS1 Then
        Hoi V("Danh sách đã đủ 60 người, không còn dòng trống.\nHãy xóa bớt người đã nghỉ việc."), V("THÊM NHÂN SỰ"), MB_OK Or MB_ICONWARNING
        Exit Sub
    End If
    ws.Activate
    ws.Cells(r, 2).Select
    Hoi V("➕  THÊM NHÂN SỰ MỚI\n────────────────────────────\n\nĐã chọn sẵn DÒNG TRỐNG số ") & (r - DS0 + 1) & V(" (ô đang sáng).\n\n" & _
        "1.  Cột B:  gõ HỌ VÀ TÊN\n2.  Cột C:  gõ TÊN GỌI  (gõ y như trong lịch, không trùng)\n3.  Cột D:  chọn TỔ CHÍNH  (KHO hoặc BX)\n4.  Cột E:  ghi chú (Cung ứng...) nếu có\n\n" & _
        "Gõ xong là xong. Có tên trong lịch thì tự lên phiếu."), V("THÊM NHÂN SỰ"), MB_OK Or MB_ICONINFO
End Sub

Public Sub XoaNhanSu()
    Dim ws As Worksheet, r As Long
    Set ws = ThisWorkbook.Worksheets(SH_DS)
    If ActiveSheet.Name <> ws.Name Then
        ws.Activate
        Hoi V("➖  XÓA NHÂN SỰ\n\nBấm chọn 1 ô trên DÒNG của người cần xóa,\nrồi bấm lại nút XÓA NHÂN SỰ."), V("XÓA NHÂN SỰ"), MB_OK Or MB_ICONINFO
        Exit Sub
    End If
    r = ActiveCell.Row
    If r < DS0 Or r > DS1 Then
        Hoi V("Hãy bấm chọn 1 ô trên DÒNG của người cần xóa (trong bảng),\nrồi bấm lại nút XÓA NHÂN SỰ."), V("XÓA NHÂN SỰ"), MB_OK Or MB_ICONINFO
        Exit Sub
    End If
    XoaDong r
End Sub

Private Sub XoaDong(ByVal r As Long)
    Dim ws As Worksheet, ten As String, ht As String, n As Long, i As Long, c As Long, msg As String
    Set ws = ThisWorkbook.Worksheets(SH_DS)
    ten = Trim(SS(ws.Cells(r, 3).Value))
    ht = Trim(SS(ws.Cells(r, 2).Value))
    If ten = "" And ht = "" Then
        Hoi V("Dòng này đang trống, không có gì để xóa."), V("XÓA NHÂN SỰ"), MB_OK Or MB_ICONINFO
        Exit Sub
    End If
    n = DemTrongLich(ten)
    msg = V("➖  XÓA NHÂN SỰ NÀY?\n────────────────────────────\n\n") & _
          V("Họ tên:      ") & ht & vbCrLf & V("Tên gọi:     ") & ten & vbCrLf & V("Tổ chính:    ") & SS(ws.Cells(r, 4).Value) & vbCrLf
    If n > 0 Then
        msg = msg & vbCrLf & V("⚠  Tên này còn ") & n & V(" ô trong lịch tuần này.\n    Sau khi xóa, các ô đó tô ĐỎ và không được tính.\n")
    End If
    msg = msg & V("\nYES = Xóa        NO = Không xóa")
    If Hoi(msg, V("XÓA NHÂN SỰ"), MB_YESNO Or MB_ICONWARNING Or MB_DEFBUTTON2) <> IDYES Then Exit Sub
    ' dong cuoi cung dang co du lieu
    Dim cuoi As Long
    cuoi = r
    For i = DS0 To DS1
        If Trim(SS(ws.Cells(i, 2).Value)) <> "" Or Trim(SS(ws.Cells(i, 3).Value)) <> "" Then cuoi = i
    Next i
    ' don cac dong ben duoi len 1 dong
    For i = r To cuoi - 1
        For c = 2 To 5
            ws.Cells(i, c).Value = ws.Cells(i + 1, c).Value
        Next c
    Next i
    ws.Range(ws.Cells(cuoi, 2), ws.Cells(cuoi, 5)).ClearContents
    Application.Calculate
    Hoi V("Đã xóa:  ") & ht & "  (" & ten & ")" & V("\n\nNhững người bên dưới đã được dồn lên."), V("XÓA NHÂN SỰ"), MB_OK Or MB_ICONINFO
End Sub

' ---------- tuan moi ----------
Public Sub TuanMoi()
    Dim wk As Worksheet, wb As Worksheet, d0 As Date, r As Long
    Dim thuMuc As String, f As String, sep As String
    Set wk = ThisWorkbook.Worksheets(SH_LK)
    Set wb = ThisWorkbook.Worksheets(SH_LB)
    If Not CoNgay() Then Exit Sub
    If ThisWorkbook.Path = "" Then
        Hoi V("Hãy LƯU file trước (File > Save As) rồi bấm lại."), V("TUẦN MỚI"), MB_OK Or MB_ICONWARNING
        Exit Sub
    End If
    d0 = wk.Range("E4").Value
    r = Hoi(V("▶  CHUYỂN SANG TUẦN MỚI\n────────────────────────────\n\nTuần mới:  ") & Format(d0 + 7, "dd/mm/yyyy") & V("  →  ") & Format(d0 + 13, "dd/mm/yyyy") & vbCrLf & vbCrLf & _
        V("Trước khi đổi, tuần cũ được LƯU 1 BẢN SAO vào thư mục SaoLuu.\n\n") & _
        V("YES     =  XÓA HẾT TÊN tuần cũ  (gõ lịch mới từ đầu)\nNO      =  GIỮ TÊN tuần cũ  (chỉ sửa chỗ thay đổi)\nCANCEL  =  Hủy, không làm gì"), V("TUẦN MỚI"), MB_YESNOCANCEL Or MB_ICONQUESTION)
    If r <> IDYES And r <> IDNO Then Exit Sub
    sep = Application.PathSeparator
    thuMuc = ThisWorkbook.Path & sep & "SaoLuu"
    On Error GoTo LOI
    If Dir(thuMuc, vbDirectory) = "" Then MkDir thuMuc
    f = thuMuc & sep & "BaoCao_" & Format(d0, "dd-mm-yyyy") & "_den_" & Format(d0 + 6, "dd-mm-yyyy") & ".xlsm"
    ThisWorkbook.SaveCopyAs f
    On Error GoTo 0
    If r = IDYES Then
        wk.Range(VUNG_LK).ClearContents
        wb.Range(VUNG_LB).ClearContents
    End If
    wk.Range("E4").Value = d0 + 7
    Application.Calculate
    ThisWorkbook.Save
    wk.Activate
    Hoi V("✔  ĐÃ XONG\n\nTuần mới:  ") & Format(d0 + 7, "dd/mm/yyyy") & V("  →  ") & Format(d0 + 13, "dd/mm/yyyy") & vbCrLf & vbCrLf & _
        V("Bản sao tuần cũ:\n") & f, V("TUẦN MỚI"), MB_OK Or MB_ICONINFO
    Exit Sub
LOI:
    Hoi V("KHÔNG lưu được bản sao, chưa đổi gì cả.\n\nLỗi: ") & Err.Description, V("TUẦN MỚI"), MB_OK Or MB_ICONERROR
End Sub

' ---------- 24 nut in tren BANG IN PHIEU (tu sinh) ----------
'@@WRAPPERS
