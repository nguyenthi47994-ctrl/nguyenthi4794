Attribute VB_Name = "mdlTienIch"
Option Explicit
'=====================================================================
' mdlTienIch - ham dung chung (v1.5)
' Quy uoc ma sheet (CodeName): Sheet1 = Thanh Pho, Sheet2 = PHOI HEO THANH PHO,
' Sheet3 = Mien Tay, Sheet4 = Quan 21, Sheet5 = FORM, Sheet6 = FAST,
' Sheet7 = PHOI HEO TINH, Sheet8 = KIEM TRA
' Chu tieng Viet trong ma duoc viet dang \uXXXX qua ham VN() de khong bi loi font.
'=====================================================================
Public Const PHIEN_BAN As String = "v1.5"
' Mat khau khoa sheet. Nut macro tu dung mat khau nay (khong hoi). Doi mat khau: sua dong duoi VA bo khoa/khoa lai cac sheet bang mat khau moi.
Public Const MAT_KHAU As String = "tots"


' HopThoai cua VBA chi hien duoc chu trong bang ma ANSI cua Windows (mat dau tieng Viet).
' Dung MessageBoxW (Unicode) cua Windows thay cho HopThoai.
#If VBA7 Then
Private Declare PtrSafe Function MessageBoxW Lib "user32" (ByVal hWnd As LongPtr, ByVal lpText As LongPtr, ByVal lpCaption As LongPtr, ByVal uType As Long) As Long
#Else
Private Declare Function MessageBoxW Lib "user32" (ByVal hWnd As Long, ByVal lpText As Long, ByVal lpCaption As Long, ByVal uType As Long) As Long
#End If

Public g_buoc As String
Private g_daLuu As Boolean
Private g_scr As Boolean
Private g_alert As Boolean
Private g_events As Boolean
Private g_calc As Long

Public Function VN(ByVal s As String) As String
    ' Doi \uXXXX thanh ky tu Unicode (khong dung CLng(chuoi) de tranh loi kieu du lieu)
    Dim p As Long
    Dim k As Long
    Dim d As Long
    Dim v As Long
    Dim r As String
    p = InStr(s, "\u")
    Do While p > 0
        v = 0
        For k = 1 To 4
            d = InStr("0123456789abcdef", LCase$(Mid$(s, p + 1 + k, 1))) - 1
            If d < 0 Then d = 0
            v = v * 16 + d
        Next k
        r = r & Left$(s, p - 1) & ChrW(v)
        s = Mid$(s, p + 6)
        p = InStr(s, "\u")
    Loop
    VN = r & s
End Function

Public Function HopThoai(ByVal noiDung As String, Optional ByVal kieu As Long = 0, Optional ByVal tieuDe As String = "") As Long
    ' Hop thoai Unicode (hien du tieng Viet). Tra ve cung ma nhu HopThoai (vbYes, vbNo, vbCancel...).
    On Error GoTo Mac
#If VBA7 Then
    HopThoai = MessageBoxW(CLngPtr(Application.hWnd), StrPtr(noiDung), StrPtr(tieuDe), kieu Or &H10000)
#Else
    HopThoai = MessageBoxW(Application.hWnd, StrPtr(noiDung), StrPtr(tieuDe), kieu Or &H10000)
#End If
    Exit Function
Mac:
    HopThoai = MsgBox(noiDung, kieu, tieuDe)
End Function

Public Function MoKhoaSheet(ByVal ws As Worksheet) As Boolean
    ' Bo khoa bao ve bang mat khau da luu san (khong hien hop hoi mat khau). Tra ve True neu san sang ghi.
    On Error Resume Next
    If ws.ProtectContents Then ws.Unprotect Password:=MAT_KHAU
    On Error GoTo 0
    If ws.ProtectContents Then
        HopThoai VN("Sheet ") & ws.Name & VN(" \u0111ang kh\u00f3a b\u1eb1ng m\u1eadt kh\u1ea9u kh\u00e1c v\u1edbi m\u1eadt kh\u1ea9u l\u01b0u trong macro. H\u00e3y b\u1ecf kh\u00f3a th\u1ee7 c\u00f4ng (th\u1ebb Review > Unprotect Sheet) r\u1ed3i b\u1ea5m l\u1ea1i n\u00fat."), vbExclamation, VN("Sheet b\u1ecb kh\u00f3a")
        MoKhoaSheet = False
    Else
        MoKhoaSheet = True
    End If
End Function

Public Sub KhoaSheet(ByVal ws As Worksheet)
    ' Khoa lai sheet bang mat khau da luu san sau khi macro chay xong.
    On Error Resume Next
    ws.Protect Password:=MAT_KHAU, DrawingObjects:=True, Contents:=True, Scenarios:=True, AllowFiltering:=True, AllowFormattingColumns:=True
End Sub

Public Sub LuuTrangThai()
    g_scr = Application.ScreenUpdating
    g_alert = Application.DisplayAlerts
    g_events = Application.EnableEvents
    g_calc = Application.Calculation
    g_daLuu = True
End Sub

Public Sub KhoiPhucTrangThai()
    On Error Resume Next
    Application.CutCopyMode = False
    If g_daLuu Then
        Application.DisplayAlerts = g_alert
        Application.EnableEvents = g_events
        Application.Calculation = g_calc
        Application.ScreenUpdating = g_scr
        g_daLuu = False
    Else
        Application.ScreenUpdating = True
    End If
End Sub

Public Function ThuMucXuat() As String
    Dim p As String
    p = ThisWorkbook.Path
    If p = "" Or LCase$(Left$(p, 4)) = "http" Then
        ThuMucXuat = Environ$("TEMP")
    Else
        ThuMucXuat = p
    End If
End Function

Public Sub GhiLog(ByVal ten As String, ByVal soLoi As Long, ByVal moTa As String)
    Dim fso As Object
    Dim ts As Object
    On Error Resume Next
    Set fso = CreateObject("Scripting.FileSystemObject")
    Set ts = fso.OpenTextFile(ThuMucXuat() & "\log_loi.txt", 8, True, -1)
    ts.WriteLine Format$(Now, "dd/mm/yyyy hh:nn:ss") & " | " & PHIEN_BAN & " | " & ten & " | " & soLoi & " | " & moTa
    ts.Close
End Sub

Public Sub BaoLoi(ByVal ten As String)
    Dim n As Long
    Dim m As String
    Dim t As String
    n = Err.Number
    m = Err.Description
    On Error Resume Next
    GhiLog ten & " [buoc: " & g_buoc & "]", n, m
    t = VN("C\u00f3 l\u1ed7i khi ch\u1ea1y: ")
    If t = "" Then t = "Loi khi chay: "
    HopThoai t & ten & vbCrLf & "Buoc: " & g_buoc & vbCrLf & vbCrLf & m & " (" & n & ")" & vbCrLf & vbCrLf & _
           VN("Chi ti\u1ebft \u0111\u00e3 ghi v\u00e0o file log_loi.txt c\u00f9ng th\u01b0 m\u1ee5c v\u1edbi file Excel."), vbCritical, VN("B\u00e1o l\u1ed7i")
End Sub

Public Function HtmlEsc(ByVal s As String) As String
    s = Replace(s, "&", "&amp;")
    s = Replace(s, "<", "&lt;")
    s = Replace(s, ">", "&gt;")
    s = Replace(s, """", "&quot;")
    HtmlEsc = s
End Function

Public Function Txt(ByVal x As Variant) As String
    If IsError(x) Then
        Txt = "#LOI"
    ElseIf IsNull(x) Then
        Txt = ""
    Else
        Txt = Trim$(CStr(x))
    End If
End Function

Public Function FmtNgay(ByVal x As Variant) As String
    If IsError(x) Then
        FmtNgay = "#LOI"
    ElseIf VarType(x) = vbDate Then
        FmtNgay = Format$(CDate(x), "dd/mm/yyyy")
    ElseIf VarType(x) = vbDouble Then
        FmtNgay = Format$(CDate(x), "dd/mm/yyyy")
    Else
        FmtNgay = Txt(x)
    End If
End Function

Public Function LaSo(ByVal x As Variant) As Boolean
    ' Dung neu o chua so that (khong phai chu, khong phai loi, khong rong)
    LaSo = False
    If IsError(x) Then Exit Function
    If IsEmpty(x) Then Exit Function
    If VarType(x) = vbString Then Exit Function
    LaSo = IsNumeric(x)
End Function

Public Function HeSoKhuc() As Double
    On Error GoTo Mac
    HeSoKhuc = CDbl(ThisWorkbook.Names("HE_SO_KHUC").RefersToRange.Value)
    If HeSoKhuc <= 0 Then HeSoKhuc = 2
    Exit Function
Mac:
    HeSoKhuc = 2
End Function

Public Function HeSoNguyen() As Double
    On Error GoTo Mac
    HeSoNguyen = CDbl(ThisWorkbook.Names("HE_SO_NGUYEN").RefersToRange.Value)
    If HeSoNguyen <= 0 Then HeSoNguyen = 3
    Exit Function
Mac:
    HeSoNguyen = 3
End Function

Public Function SoMucKiemTraLech() As Long
    ' Doc so muc dang LECH tren sheet KIEM TRA (-1 neu khong doc duoc)
    On Error GoTo Mac
    SoMucKiemTraLech = CLng(ThisWorkbook.Names("KT_SOLOI").RefersToRange.Value)
    Exit Function
Mac:
    SoMucKiemTraLech = -1
End Function

Public Function DongCuoiCoDuLieu(ByVal ws As Worksheet) As Long
    Dim c As Range
    On Error Resume Next
    Set c = ws.Cells.Find(What:="*", LookIn:=xlFormulas, LookAt:=xlPart, SearchOrder:=xlByRows, SearchDirection:=xlPrevious)
    If c Is Nothing Then
        DongCuoiCoDuLieu = 0
    Else
        DongCuoiCoDuLieu = c.Row
    End If
End Function

Public Function LaSheetPhoi(ByVal ws As Worksheet) As Boolean
    LaSheetPhoi = (ws.CodeName = "Sheet7" Or ws.CodeName = "Sheet2")
End Function

Private Sub DonSaoLuuCu(ByVal thuMuc As String, ByVal giuLai As Long)
    ' Giu lai toi da giuLai ban sao luu (chi xoa file co dau _SL_ trong thu muc _backup)
    Dim fso As Object
    Dim f As Object
    Dim cu As Object
    Dim n As Long
    On Error Resume Next
    Set fso = CreateObject("Scripting.FileSystemObject")
    Do
        n = 0
        Set cu = Nothing
        For Each f In fso.GetFolder(thuMuc).Files
            If InStr(f.Name, "_SL_") > 0 And LCase$(fso.GetExtensionName(f.Name)) = "xlsm" Then
                n = n + 1
                If cu Is Nothing Then
                    Set cu = f
                ElseIf f.DateLastModified < cu.DateLastModified Then
                    Set cu = f
                End If
            End If
        Next f
        If n <= giuLai Or cu Is Nothing Then Exit Do
        cu.Delete True
    Loop
End Sub

Public Function SaoLuu(ByVal lyDo As String) As Boolean
    ' Sao luu file Excel vao thu muc _backup truoc khi xoa/ghi de. Tra ve True neu duoc tiep tuc.
    Dim fso As Object
    Dim thuMuc As String
    Dim ten As String
    Dim k As Long
    On Error GoTo Loi
    If ThisWorkbook.Path = "" Or LCase$(Left$(ThisWorkbook.Path, 4)) = "http" Then
        SaoLuu = True
        Exit Function
    End If
    Set fso = CreateObject("Scripting.FileSystemObject")
    thuMuc = ThisWorkbook.Path & "\_backup"
    If Not fso.FolderExists(thuMuc) Then fso.CreateFolder thuMuc
    ten = ThisWorkbook.Name
    k = InStrRev(ten, ".")
    If k > 1 Then ten = Left$(ten, k - 1)
    ThisWorkbook.SaveCopyAs thuMuc & "\" & ten & "_SL_" & lyDo & "_" & Format$(Now, "yyyymmdd_hhnnss") & ".xlsm"
    DonSaoLuuCu thuMuc, 30
    SaoLuu = True
    Exit Function
Loi:
    GhiLog "SaoLuu", Err.Number, Err.Description
    SaoLuu = (HopThoai(VN("Kh\u00f4ng sao l\u01b0u \u0111\u01b0\u1ee3c file: ") & Err.Description & vbCrLf & vbCrLf & _
                      VN("V\u1eabn ti\u1ebfp t\u1ee5c (kh\u00f4ng c\u00f3 b\u1ea3n sao l\u01b0u)?"), vbYesNo + vbExclamation + vbDefaultButton2, VN("Sao l\u01b0u")) = vbYes)
End Function

Public Function LuuHTML(ByVal duongDan As String, ByVal noiDung As String) As Boolean
    Dim st As Object
    On Error GoTo Loi
    Set st = CreateObject("ADODB.Stream")
    With st
        .Type = 2
        .Charset = "UTF-8"
        .Open
        .WriteText noiDung
        .SaveToFile duongDan, 2
        .Close
    End With
    LuuHTML = True
    Exit Function
Loi:
    GhiLog "LuuHTML", Err.Number, Err.Description
    HopThoai VN("Kh\u00f4ng ghi \u0111\u01b0\u1ee3c file: ") & duongDan & vbCrLf & vbCrLf & Err.Description & vbCrLf & vbCrLf & _
           VN("N\u1ebfu file \u0111ang m\u1edf \u1edf n\u01a1i kh\u00e1c, h\u00e3y \u0111\u00f3ng l\u1ea1i r\u1ed3i th\u1eed l\u1ea1i."), vbCritical, VN("L\u1ed7i ghi file")
End Function

Public Sub MoFile(ByVal duongDan As String)
    On Error Resume Next
    ThisWorkbook.FollowHyperlink Address:=duongDan, NewWindow:=True
    If Err.Number <> 0 Then
        Err.Clear
        Shell "explorer.exe """ & duongDan & """", vbNormalFocus
    End If
End Sub

Public Sub MoSheetKiemTra()
    On Error Resume Next
    Sheet8.Activate
End Sub

Public Sub XemTruocIn()
    On Error GoTo Loi
    ActiveSheet.PrintPreview
    Exit Sub
Loi:
    HopThoai VN("Kh\u00f4ng m\u1edf \u0111\u01b0\u1ee3c xem tr\u01b0\u1edbc in.") & vbCrLf & VN("Ki\u1ec3m tra m\u00e1y in m\u1eb7c \u0111\u1ecbnh \u0111\u00e3 c\u00e0i ch\u01b0a.") & vbCrLf & vbCrLf & Err.Description, vbExclamation, VN("Xem tr\u01b0\u1edbc in")
End Sub
