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
        Hoi V("Ch\u01B0a c\u00F3 ng\u00E0y TH\u1EE8 HAI \u1EDF \u00F4 E4 (sheet LICH KHO).\n\nH\u00E3y g\u00F5 ng\u00E0y th\u1EE9 Hai \u0111\u1EA7u tu\u1EA7n r\u1ED3i b\u1EA5m l\u1EA1i."), V("THI\u1EBEU NG\u00C0Y"), MB_OK Or MB_ICONWARNING
        CoNgay = False
    End If
End Function

Private Function TenThu(ByVal idx As Long) As String
    ' idx 0..6
    If idx = 6 Then
        TenThu = V("Ch\u1EE7 nh\u1EADt")
    Else
        TenThu = V("Th\u1EE9 ") & (idx + 2)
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
        msg = msg & V("1. L\u1ECBch (t\u1ED5 + ng\u00E0y \u0111ang in) c\u00F3 ") & nSai & V(" \u00F4 t\u00EAn SAI (t\u00F4 \u0110\u1ECE) - kh\u00F4ng kh\u1EDBp DANH S\u00C1CH.\n    Nh\u1EEFng \u00F4 n\u00E0y KH\u00D4NG \u0111\u01B0\u1EE3c t\u00EDnh l\u00EAn phi\u1EBFu.\n\n")
        coLoi = True
    End If
    For i = 0 To 6
        If ngay = 0 Or ngay = i + 1 Then
            n = 0
            s = ThieuLich(i, toIdx, n)
            If n > 0 Then
                If tong = 0 Then msg = msg & IIf(coLoi, "2. ", "1. ") & V("C\u00F3 ng\u01B0\u1EDDi THI\u1EBEU T\u00CAN trong l\u1ECBch (kh\u00F4ng c\u00F3 ca, kh\u00F4ng ngh\u1EC9):\n")
                msg = msg & "   " & TenThu(i) & " " & Format(d0 + i, "dd/mm") & ": " & n & V(" ng\u01B0\u1EDDi") & vbCrLf & s
                If n > 12 Then msg = msg & V("      ... v\u00E0 ") & (n - 12) & V(" ng\u01B0\u1EDDi n\u1EEFa") & vbCrLf
                tong = tong + n
            End If
        End If
    Next i
    If tong > 0 Then
        msg = msg & V("   \u2192 Tr\u00EAn phi\u1EBFu, nh\u1EEFng ng\u01B0\u1EDDi n\u00E0y \u0111\u1EC3 TR\u1ED0NG (d\u00F2ng t\u00F4 v\u00E0ng).\n")
        coLoi = True
    End If
    If Not coLoi Then
        KiemTraTruocKhiIn = True
        Exit Function
    End If
    msg = V("\u26A0  KI\u1EC2M TRA TR\u01AF\u1EDAC KHI IN\n\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\n\n") & msg & _
          V("\n\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\nYES  =  V\u1EABn IN ti\u1EBFp\nNO   =  D\u1EEBng l\u1EA1i \u0111\u1EC3 s\u1EEDa l\u1ECBch")
    KiemTraTruocKhiIn = (Hoi(msg, V("C\u1EA2NH B\u00C1O - THI\u1EBEU / SAI T\u00CAN"), MB_YESNO Or MB_ICONWARNING Or MB_DEFBUTTON2) = IDYES)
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
        Case 2: moTa = V("B\u1ED0C X\u1EBEP")
        Case Else: moTa = V("KHO + B\u1ED0C X\u1EBEP")
    End Select
    If ngay = 0 Then
        soTrang = IIf(toIdx = 3, 14, 7)
        If Not xem Then
            If Hoi(V("\u25B6  IN C\u1EA2 TU\u1EA6N - ") & moTa & vbCrLf & vbCrLf & V("T\u1EEB ") & Format(d0, "dd/mm") & V(" \u0111\u1EBFn ") & Format(d0 + 6, "dd/mm/yyyy") & vbCrLf & _
                   V("S\u1ED1 trang: ") & soTrang & V(" trang A4\n\nYES = In ngay      NO = H\u1EE7y"), V("X\u00C1C NH\u1EACN IN"), MB_YESNO Or MB_ICONQUESTION) <> IDYES Then Exit Sub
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
    If Not xem Then Application.StatusBar = V("\u0110\u00E3 g\u1EEDi l\u1EC7nh in ") & soTrang & V(" trang - ") & moTa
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
        Hoi V("Danh s\u00E1ch \u0111\u00E3 \u0111\u1EE7 60 ng\u01B0\u1EDDi, kh\u00F4ng c\u00F2n d\u00F2ng tr\u1ED1ng.\nH\u00E3y x\u00F3a b\u1EDBt ng\u01B0\u1EDDi \u0111\u00E3 ngh\u1EC9 vi\u1EC7c."), V("TH\u00CAM NH\u00C2N S\u1EF0"), MB_OK Or MB_ICONWARNING
        Exit Sub
    End If
    ws.Activate
    ws.Cells(r, 2).Select
    Hoi V("\u2795  TH\u00CAM NH\u00C2N S\u1EF0 M\u1EDAI\n\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\n\n\u0110\u00E3 ch\u1ECDn s\u1EB5n D\u00D2NG TR\u1ED0NG s\u1ED1 ") & (r - DS0 + 1) & V(" (\u00F4 \u0111ang s\u00E1ng).\n\n" & _
        "1.  C\u1ED9t B:  g\u00F5 H\u1ECC V\u00C0 T\u00CAN\n2.  C\u1ED9t C:  g\u00F5 T\u00CAN G\u1ECCI  (g\u00F5 y nh\u01B0 trong l\u1ECBch, kh\u00F4ng tr\u00F9ng)\n3.  C\u1ED9t D:  ch\u1ECDn T\u1ED4 CH\u00CDNH  (KHO ho\u1EB7c BX)\n4.  C\u1ED9t E:  ghi ch\u00FA (Cung \u1EE9ng...) n\u1EBFu c\u00F3\n\n" & _
        "G\u00F5 xong l\u00E0 xong. C\u00F3 t\u00EAn trong l\u1ECBch th\u00EC t\u1EF1 l\u00EAn phi\u1EBFu."), V("TH\u00CAM NH\u00C2N S\u1EF0"), MB_OK Or MB_ICONINFO
End Sub

Public Sub XoaNhanSu()
    Dim ws As Worksheet, r As Long
    Set ws = ThisWorkbook.Worksheets(SH_DS)
    If ActiveSheet.Name <> ws.Name Then
        ws.Activate
        Hoi V("\u2796  X\u00D3A NH\u00C2N S\u1EF0\n\nB\u1EA5m ch\u1ECDn 1 \u00F4 tr\u00EAn D\u00D2NG c\u1EE7a ng\u01B0\u1EDDi c\u1EA7n x\u00F3a,\nr\u1ED3i b\u1EA5m l\u1EA1i n\u00FAt X\u00D3A NH\u00C2N S\u1EF0."), V("X\u00D3A NH\u00C2N S\u1EF0"), MB_OK Or MB_ICONINFO
        Exit Sub
    End If
    r = ActiveCell.Row
    If r < DS0 Or r > DS1 Then
        Hoi V("H\u00E3y b\u1EA5m ch\u1ECDn 1 \u00F4 tr\u00EAn D\u00D2NG c\u1EE7a ng\u01B0\u1EDDi c\u1EA7n x\u00F3a (trong b\u1EA3ng),\nr\u1ED3i b\u1EA5m l\u1EA1i n\u00FAt X\u00D3A NH\u00C2N S\u1EF0."), V("X\u00D3A NH\u00C2N S\u1EF0"), MB_OK Or MB_ICONINFO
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
        Hoi V("D\u00F2ng n\u00E0y \u0111ang tr\u1ED1ng, kh\u00F4ng c\u00F3 g\u00EC \u0111\u1EC3 x\u00F3a."), V("X\u00D3A NH\u00C2N S\u1EF0"), MB_OK Or MB_ICONINFO
        Exit Sub
    End If
    n = DemTrongLich(ten)
    msg = V("\u2796  X\u00D3A NH\u00C2N S\u1EF0 N\u00C0Y?\n\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\n\n") & _
          V("H\u1ECD t\u00EAn:      ") & ht & vbCrLf & V("T\u00EAn g\u1ECDi:     ") & ten & vbCrLf & V("T\u1ED5 ch\u00EDnh:    ") & SS(ws.Cells(r, 4).Value) & vbCrLf
    If n > 0 Then
        msg = msg & vbCrLf & V("\u26A0  T\u00EAn n\u00E0y c\u00F2n ") & n & V(" \u00F4 trong l\u1ECBch tu\u1EA7n n\u00E0y.\n    Sau khi x\u00F3a, c\u00E1c \u00F4 \u0111\u00F3 t\u00F4 \u0110\u1ECE v\u00E0 kh\u00F4ng \u0111\u01B0\u1EE3c t\u00EDnh.\n")
    End If
    msg = msg & V("\nYES = X\u00F3a        NO = Kh\u00F4ng x\u00F3a")
    If Hoi(msg, V("X\u00D3A NH\u00C2N S\u1EF0"), MB_YESNO Or MB_ICONWARNING Or MB_DEFBUTTON2) <> IDYES Then Exit Sub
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
    Hoi V("\u0110\u00E3 x\u00F3a:  ") & ht & "  (" & ten & ")" & V("\n\nNh\u1EEFng ng\u01B0\u1EDDi b\u00EAn d\u01B0\u1EDBi \u0111\u00E3 \u0111\u01B0\u1EE3c d\u1ED3n l\u00EAn."), V("X\u00D3A NH\u00C2N S\u1EF0"), MB_OK Or MB_ICONINFO
End Sub

' ---------- tuan moi ----------
Public Sub TuanMoi()
    Dim wk As Worksheet, wb As Worksheet, d0 As Date, r As Long
    Dim thuMuc As String, f As String, sep As String
    Set wk = ThisWorkbook.Worksheets(SH_LK)
    Set wb = ThisWorkbook.Worksheets(SH_LB)
    If Not CoNgay() Then Exit Sub
    If ThisWorkbook.Path = "" Then
        Hoi V("H\u00E3y L\u01AFU file tr\u01B0\u1EDBc (File > Save As) r\u1ED3i b\u1EA5m l\u1EA1i."), V("TU\u1EA6N M\u1EDAI"), MB_OK Or MB_ICONWARNING
        Exit Sub
    End If
    d0 = wk.Range("E4").Value
    r = Hoi(V("\u25B6  CHUY\u1EC2N SANG TU\u1EA6N M\u1EDAI\n\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\n\nTu\u1EA7n m\u1EDBi:  ") & Format(d0 + 7, "dd/mm/yyyy") & V("  \u2192  ") & Format(d0 + 13, "dd/mm/yyyy") & vbCrLf & vbCrLf & _
        V("Tr\u01B0\u1EDBc khi \u0111\u1ED5i, tu\u1EA7n c\u0169 \u0111\u01B0\u1EE3c L\u01AFU 1 B\u1EA2N SAO v\u00E0o th\u01B0 m\u1EE5c SaoLuu.\n\n") & _
        V("YES     =  X\u00D3A H\u1EBET T\u00CAN tu\u1EA7n c\u0169  (g\u00F5 l\u1ECBch m\u1EDBi t\u1EEB \u0111\u1EA7u)\nNO      =  GI\u1EEE T\u00CAN tu\u1EA7n c\u0169  (ch\u1EC9 s\u1EEDa ch\u1ED7 thay \u0111\u1ED5i)\nCANCEL  =  H\u1EE7y, kh\u00F4ng l\u00E0m g\u00EC"), V("TU\u1EA6N M\u1EDAI"), MB_YESNOCANCEL Or MB_ICONQUESTION)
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
    Hoi V("\u2714  \u0110\u00C3 XONG\n\nTu\u1EA7n m\u1EDBi:  ") & Format(d0 + 7, "dd/mm/yyyy") & V("  \u2192  ") & Format(d0 + 13, "dd/mm/yyyy") & vbCrLf & vbCrLf & _
        V("B\u1EA3n sao tu\u1EA7n c\u0169:\n") & f, V("TU\u1EA6N M\u1EDAI"), MB_OK Or MB_ICONINFO
    Exit Sub
LOI:
    Hoi V("KH\u00D4NG l\u01B0u \u0111\u01B0\u1EE3c b\u1EA3n sao, ch\u01B0a \u0111\u1ED5i g\u00EC c\u1EA3.\n\nL\u1ED7i: ") & Err.Description, V("TU\u1EA6N M\u1EDAI"), MB_OK Or MB_ICONERROR
End Sub

' ---------- 24 nut in tren BANG IN PHIEU (tu sinh) ----------
Public Sub In_K1()
    InPhieu 1, 1
End Sub
Public Sub In_K2()
    InPhieu 1, 2
End Sub
Public Sub In_K3()
    InPhieu 1, 3
End Sub
Public Sub In_K4()
    InPhieu 1, 4
End Sub
Public Sub In_K5()
    InPhieu 1, 5
End Sub
Public Sub In_K6()
    InPhieu 1, 6
End Sub
Public Sub In_K7()
    InPhieu 1, 7
End Sub
Public Sub In_KT()
    InPhieu 1, 0
End Sub
Public Sub In_B1()
    InPhieu 2, 1
End Sub
Public Sub In_B2()
    InPhieu 2, 2
End Sub
Public Sub In_B3()
    InPhieu 2, 3
End Sub
Public Sub In_B4()
    InPhieu 2, 4
End Sub
Public Sub In_B5()
    InPhieu 2, 5
End Sub
Public Sub In_B6()
    InPhieu 2, 6
End Sub
Public Sub In_B7()
    InPhieu 2, 7
End Sub
Public Sub In_BT()
    InPhieu 2, 0
End Sub
Public Sub In_C1()
    InPhieu 3, 1
End Sub
Public Sub In_C2()
    InPhieu 3, 2
End Sub
Public Sub In_C3()
    InPhieu 3, 3
End Sub
Public Sub In_C4()
    InPhieu 3, 4
End Sub
Public Sub In_C5()
    InPhieu 3, 5
End Sub
Public Sub In_C6()
    InPhieu 3, 6
End Sub
Public Sub In_C7()
    InPhieu 3, 7
End Sub
Public Sub In_CT()
    InPhieu 3, 0
End Sub
