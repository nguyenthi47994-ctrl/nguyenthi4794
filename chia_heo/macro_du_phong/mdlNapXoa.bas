Attribute VB_Name = "mdlNapXoa"
Option Explicit
'=====================================================================
' mdlNapXoa - nut NAP / XOA du lieu (v1.1)
' Moi nut deu: kiem tra dung sheet, hoi lai truoc khi xoa, tu sao luu, bat loi.
'=====================================================================

' ---------- Nut tren sheet PHOI HEO TINH / PHOI HEO THANH PHO ----------
Public Sub NapDuLieuChonSheet()
    Dim wsD As Worksheet
    Dim wbN As Workbook
    Dim wsN As Worksheet
    Dim fN As Variant
    Dim i As Long
    Dim k As Long
    Dim ds As String
    Dim lc As String
    Dim lcv As Variant
    Dim dc As Long
    Dim dongDau As Long
    Dim dongCuoi As Long
    Dim kq As Long
    Dim vis As Range
    Dim tenN As String

    On Error GoTo Loi
    g_buoc = "nap: kiem tra sheet"
    Set wsD = ActiveSheet
    If Not LaSheetPhoi(wsD) Then
        HopThoai VN("N\u00fat n\u00e0y ch\u1ec9 d\u00f9ng \u1edf sheet PH\u01a0I HEO T\u1ec8NH ho\u1eb7c PH\u01a0I HEO TH\u00c0NH PH\u1ed0."), vbExclamation, VN("Sai sheet")
        Exit Sub
    End If
    If wsD.ProtectContents Then
        HopThoai VN("Sheet \u0111ang b\u1ecb kh\u00f3a b\u1ea3o v\u1ec7. H\u00e3y b\u1ecf kh\u00f3a r\u1ed3i n\u1ea1p l\u1ea1i."), vbExclamation, VN("Sheet b\u1ecb kh\u00f3a")
        Exit Sub
    End If

    g_buoc = "nap: chon file"
    fN = Application.GetOpenFilename("Excel (*.xls*),*.xls*", , VN("Ch\u1ecdn file PKD ch\u1ee9a d\u1eef li\u1ec7u ph\u01a1i"))
    If VarType(fN) = vbBoolean Then Exit Sub

    LuuTrangThai
    Application.ScreenUpdating = False
    g_buoc = "nap: mo file nguon"
    Set wbN = Workbooks.Open(Filename:=CStr(fN), ReadOnly:=True, UpdateLinks:=0)

    g_buoc = "nap: lap danh sach sheet"
    ds = VN("Danh s\u00e1ch c\u00e1c sheet trong file:") & vbCrLf & vbCrLf
    For i = 1 To wbN.Sheets.Count
        ds = ds & i & ". " & wbN.Sheets(i).Name & vbCrLf
    Next i
    Application.ScreenUpdating = True
    g_buoc = "nap: nhap so thu tu sheet"
    HopThoai ds & VN("B\u1ea5m OK r\u1ed3i nh\u1eadp S\u1ed0 TH\u1ee8 T\u1ef0 c\u1ee7a sheet c\u1ea7n l\u1ea5y."), vbInformation, VN("CH\u1eccN SHEET")
    lcv = Application.InputBox(Prompt:=VN("Nh\u1eadp S\u1ed0 TH\u1ee8 T\u1ef0 sheet c\u1ea7n l\u1ea5y (t\u1eeb 1 \u0111\u1ebfn ") & wbN.Sheets.Count & "):", Title:=VN("CH\u1eccN SHEET"), Type:=2)
    If VarType(lcv) = vbBoolean Then
        lc = ""
    Else
        lc = CStr(lcv)
    End If
    Application.ScreenUpdating = False

    If Trim$(lc) = "" Then
        wbN.Close SaveChanges:=False
        GoTo Thoat
    End If
    If Not IsNumeric(lc) Then
        HopThoai VN("Ch\u01b0a nh\u1eadp s\u1ed1 ho\u1eb7c nh\u1eadp sai!"), vbCritical, VN("L\u1ed7i")
        wbN.Close SaveChanges:=False
        GoTo Thoat
    End If
    k = CLng(lc)
    If k < 1 Or k > wbN.Sheets.Count Then
        HopThoai VN("S\u1ed1 th\u1ee9 t\u1ef1 kh\u00f4ng \u0111\u00fang!"), vbCritical, VN("L\u1ed7i")
        wbN.Close SaveChanges:=False
        GoTo Thoat
    End If
    g_buoc = "nap: lay sheet nguon"
    If TypeName(wbN.Sheets(k)) <> "Worksheet" Then
        HopThoai VN("M\u1ee5c s\u1ed1 ") & k & VN(" kh\u00f4ng ph\u1ea3i sheet d\u1eef li\u1ec7u (l\u00e0 bi\u1ec3u \u0111\u1ed3). Ch\u1ecdn s\u1ed1 kh\u00e1c."), vbCritical, VN("L\u1ed7i")
        wbN.Close SaveChanges:=False
        GoTo Thoat
    End If
    Set wsN = wbN.Sheets(k)
    tenN = wsN.Name

    g_buoc = "nap: lay vung du lieu"
    Set vis = Nothing
    On Error Resume Next
    Set vis = wsN.UsedRange.SpecialCells(xlCellTypeVisible)
    On Error GoTo Loi
    If vis Is Nothing Then
        HopThoai VN("Sheet '") & tenN & VN("' kh\u00f4ng c\u00f3 d\u1eef li\u1ec7u \u0111\u1ec3 l\u1ea5y."), vbExclamation, VN("Kh\u00f4ng c\u00f3 d\u1eef li\u1ec7u")
        wbN.Close SaveChanges:=False
        GoTo Thoat
    End If

    g_buoc = "nap: tim dong cuoi sheet dich"
    dc = DongCuoiCoDuLieu(wsD)
    dongDau = dc + 1
    If dc > 0 Then
        g_buoc = "nap: hoi xoa hay noi tiep"
        kq = HopThoai(VN("Sheet \u0111ang c\u00f3 d\u1eef li\u1ec7u (\u0111\u1ebfn d\u00f2ng ") & dc & ")." & vbCrLf & vbCrLf & _
                    VN("YES = X\u00f3a h\u1ebft d\u1eef li\u1ec7u c\u0169 r\u1ed3i n\u1ea1p m\u1edbi") & vbCrLf & _
                    VN("NO = N\u1ea1p n\u1ed1i ti\u1ebfp v\u00e0o cu\u1ed1i (gi\u1eef d\u1eef li\u1ec7u c\u0169)") & vbCrLf & _
                    VN("CANCEL = H\u1ee7y"), vbYesNoCancel + vbQuestion + vbDefaultButton2, VN("N\u1ea1p d\u1eef li\u1ec7u"))
        If kq = vbCancel Then
            wbN.Close SaveChanges:=False
            GoTo Thoat
        End If
        If Not SaoLuu("nap") Then
            wbN.Close SaveChanges:=False
            GoTo Thoat
        End If
        If kq = vbYes Then
            wsD.Cells.ClearContents
            dongDau = 1
        End If
    End If

    g_buoc = "nap: copy"
    Application.Calculation = xlCalculationManual
    vis.Copy
    g_buoc = "nap: dan gia tri"
    wsD.Activate
    wsD.Cells(dongDau, 1).PasteSpecial Paste:=xlPasteValues
    Application.CutCopyMode = False
    dongCuoi = DongCuoiCoDuLieu(wsD)
    wbN.Close SaveChanges:=False
    wsD.Activate
    wsD.Cells(1, 1).Select
    Application.Calculation = xlCalculationAutomatic
    Application.ScreenUpdating = True
    HopThoai VN("\u0110\u00e3 n\u1ea1p xong d\u1eef li\u1ec7u t\u1eeb sheet: ") & tenN & vbCrLf & _
           VN("V\u00e0o sheet ") & wsD.Name & VN(", t\u1eeb d\u00f2ng ") & dongDau & VN(" \u0111\u1ebfn d\u00f2ng ") & dongCuoi & "." & vbCrLf & vbCrLf & _
           VN("H\u00e3y m\u1edf sheet KI\u1ec2M TRA \u0111\u1ec3 xem s\u1ed1 li\u1ec7u c\u00f3 kh\u1edbp kh\u00f4ng."), vbInformation, VN("Ho\u00e0n t\u1ea5t")

Thoat:
    KhoiPhucTrangThai
    Exit Sub
Loi:
    BaoLoi "NapDuLieuChonSheet"
    On Error Resume Next
    If Not wbN Is Nothing Then wbN.Close SaveChanges:=False
    Resume Thoat
End Sub

Public Sub XoaSachToanBoDuLieu()
    Dim ws As Worksheet
    Dim dc As Long

    On Error GoTo Loi
    g_buoc = "xoa: kiem tra sheet"
    Set ws = ActiveSheet
    If Not LaSheetPhoi(ws) Then
        HopThoai VN("N\u00fat n\u00e0y ch\u1ec9 d\u00f9ng \u1edf sheet PH\u01a0I HEO T\u1ec8NH ho\u1eb7c PH\u01a0I HEO TH\u00c0NH PH\u1ed0."), vbExclamation, VN("Sai sheet")
        Exit Sub
    End If
    If ws.ProtectContents Then
        HopThoai VN("Sheet \u0111ang b\u1ecb kh\u00f3a b\u1ea3o v\u1ec7. H\u00e3y b\u1ecf kh\u00f3a r\u1ed3i x\u00f3a l\u1ea1i."), vbExclamation, VN("Sheet b\u1ecb kh\u00f3a")
        Exit Sub
    End If
    dc = DongCuoiCoDuLieu(ws)
    If dc = 0 Then
        HopThoai VN("Sheet n\u00e0y \u0111\u00e3 tr\u1ed1ng."), vbInformation, VN("X\u00f3a d\u1eef li\u1ec7u")
        Exit Sub
    End If
    If HopThoai(VN("X\u00d3A to\u00e0n b\u1ed9 d\u1eef li\u1ec7u c\u1ee7a sheet ") & ws.Name & " (" & dc & VN(" d\u00f2ng)?") & vbCrLf & vbCrLf & _
              VN("File s\u1ebd \u0111\u01b0\u1ee3c sao l\u01b0u t\u1ef1 \u0111\u1ed9ng tr\u01b0\u1edbc khi x\u00f3a."), vbYesNo + vbExclamation + vbDefaultButton2, VN("X\u00e1c nh\u1eadn x\u00f3a")) <> vbYes Then
        Exit Sub
    End If

    LuuTrangThai
    g_buoc = "xoa: sao luu"
    If Not SaoLuu("xoa") Then GoTo Thoat
    g_buoc = "xoa: xoa noi dung"
    ws.Cells.ClearContents
    ws.Cells(1, 1).Select
    HopThoai VN("\u0110\u00e3 x\u00f3a tr\u1ed1ng d\u1eef li\u1ec7u c\u1ee7a sheet ") & ws.Name & ".", vbInformation, VN("Ho\u00e0n t\u1ea5t")

Thoat:
    KhoiPhucTrangThai
    Exit Sub
Loi:
    BaoLoi "XoaSachToanBoDuLieu"
    Resume Thoat
End Sub

' ---------- Nut tren sheet FAST ----------
Public Sub NapDuLieuCopyPasteA1()
    Dim wsD As Worksheet
    Dim wbN As Workbook
    Dim wsN As Worksheet
    Dim fN As Variant
    Dim sai As String
    Dim dc As Long
    Dim cuoi As Long
    Dim nCot As Long
    Dim kq As Long
    Dim ngayFast As Variant
    Dim ngayGiao As Variant
    Dim lr As Long
    Dim lcn As Long

    On Error GoTo Loi
    g_buoc = "FAST nap: kiem tra sheet"
    Set wsD = ActiveSheet
    If wsD.CodeName <> "Sheet6" Then
        HopThoai VN("N\u00fat n\u00e0y ch\u1ec9 d\u00f9ng \u1edf sheet FAST."), vbExclamation, VN("Sai sheet")
        Exit Sub
    End If
    If wsD.ProtectContents Then
        HopThoai VN("Sheet \u0111ang b\u1ecb kh\u00f3a b\u1ea3o v\u1ec7. H\u00e3y b\u1ecf kh\u00f3a r\u1ed3i n\u1ea1p l\u1ea1i."), vbExclamation, VN("Sheet b\u1ecb kh\u00f3a")
        Exit Sub
    End If

    fN = Application.GetOpenFilename("Excel (*.xls*),*.xls*", , VN("Ch\u1ecdn file b\u1ea3ng k\u00ea FAST (xu\u1ea5t t\u1eeb ph\u1ea7n m\u1ec1m phi\u1ebfu)"))
    If VarType(fN) = vbBoolean Then Exit Sub

    LuuTrangThai
    Application.ScreenUpdating = False
    Application.DisplayAlerts = False
    g_buoc = "FAST nap: mo file nguon"
    Set wbN = Workbooks.Open(Filename:=CStr(fN), ReadOnly:=True, UpdateLinks:=0)
    If TypeName(wbN.Sheets(1)) <> "Worksheet" Then
        HopThoai VN("Sheet \u0111\u1ea7u ti\u00ean c\u1ee7a file kh\u00f4ng ph\u1ea3i sheet d\u1eef li\u1ec7u."), vbCritical, VN("L\u1ed7i")
        wbN.Close SaveChanges:=False
        GoTo Thoat
    End If
    Set wsN = wbN.Sheets(1)
    g_buoc = "FAST nap: kiem tra tieu de"

    ' Kiem tra dung cau truc bang ke: tieu de o dong 6
    sai = ""
    If Txt(wsN.Range("H6").Value) <> VN("M\u00e3 v\u1ecb tr\u00ed nh\u1eadp") Then sai = sai & VN("- \u00d4 H6 ph\u1ea3i l\u00e0 'M\u00e3 v\u1ecb tr\u00ed nh\u1eadp'") & vbCrLf
    If Txt(wsN.Range("P6").Value) <> VN("T\u00ean v\u1eadt t\u01b0") Then sai = sai & VN("- \u00d4 P6 ph\u1ea3i l\u00e0 'T\u00ean v\u1eadt t\u01b0'") & vbCrLf
    If Txt(wsN.Range("R6").Value) <> VN("S\u1ed1 l\u01b0\u1ee3ng") Then sai = sai & VN("- \u00d4 R6 ph\u1ea3i l\u00e0 'S\u1ed1 l\u01b0\u1ee3ng'") & vbCrLf
    If Txt(wsN.Range("AR6").Value) <> VN("S\u1ed1 m\u1ea3nh/Con") Then sai = sai & VN("- \u00d4 AR6 ph\u1ea3i l\u00e0 'S\u1ed1 m\u1ea3nh/Con'") & vbCrLf
    If sai <> "" Then
        Application.ScreenUpdating = True
        kq = HopThoai(VN("File n\u00e0y c\u00f3 v\u1ebb KH\u00d4NG \u0111\u00fang d\u1ea1ng b\u1ea3ng k\u00ea FAST:") & vbCrLf & vbCrLf & sai & vbCrLf & _
                    VN("C\u00e1c c\u00f4ng th\u1ee9c chia heo s\u1ebd \u0111\u1ecdc sai n\u1ebfu n\u1ea1p file n\u00e0y.") & vbCrLf & VN("V\u1eabn n\u1ea1p?"), _
                    vbYesNo + vbExclamation + vbDefaultButton2, VN("Ki\u1ec3m tra file ngu\u1ed3n"))
        Application.ScreenUpdating = False
        If kq <> vbYes Then
            wbN.Close SaveChanges:=False
            GoTo Thoat
        End If
    End If

    dc = DongCuoiCoDuLieu(wsD)
    If dc > 6 Then
        Application.ScreenUpdating = True
        kq = HopThoai(VN("Sheet FAST \u0111ang c\u00f3 d\u1eef li\u1ec7u c\u0169 (\u0111\u1ebfn d\u00f2ng ") & dc & ")." & vbCrLf & vbCrLf & _
                    VN("N\u1ea1p m\u1edbi s\u1ebd X\u00d3A d\u1eef li\u1ec7u c\u0169 v\u00e0 thay b\u1eb1ng file v\u1eeba ch\u1ecdn.") & vbCrLf & _
                    VN("File \u0111\u01b0\u1ee3c sao l\u01b0u t\u1ef1 \u0111\u1ed9ng tr\u01b0\u1edbc khi n\u1ea1p.") & vbCrLf & VN("Ti\u1ebfp t\u1ee5c?"), _
                    vbYesNo + vbQuestion + vbDefaultButton2, VN("N\u1ea1p FAST"))
        Application.ScreenUpdating = False
        If kq <> vbYes Then
            wbN.Close SaveChanges:=False
            GoTo Thoat
        End If
        If Not SaoLuu("napFAST") Then
            wbN.Close SaveChanges:=False
            GoTo Thoat
        End If
    End If

    g_buoc = "FAST nap: xoa cu va dan moi"
    Application.Calculation = xlCalculationManual
    wsD.Activate
    wsD.Cells.ClearContents
    wsD.Cells.ClearFormats
    ' Copy tu o A1 den het vung du lieu cua file nguon (giu nguyen so dong: tieu de o dong 6)
    lr = wsN.UsedRange.Row + wsN.UsedRange.Rows.Count - 1
    lcn = wsN.UsedRange.Column + wsN.UsedRange.Columns.Count - 1
    wsN.Range(wsN.Cells(1, 1), wsN.Cells(lr, lcn)).Copy
    wsD.Range("A1").PasteSpecial Paste:=xlPasteAll
    wsD.Range("A1").PasteSpecial Paste:=xlPasteColumnWidths
    Application.CutCopyMode = False
    wbN.Close SaveChanges:=False

    g_buoc = "FAST nap: dat lai bo loc"
    ' Dat lai bo loc cho het vung du lieu (dong 6 la tieu de)
    cuoi = DongCuoiCoDuLieu(wsD)
    nCot = wsD.Cells(6, wsD.Columns.Count).End(xlToLeft).Column
    If wsD.AutoFilterMode Then wsD.AutoFilterMode = False
    If cuoi >= 7 And nCot >= 1 Then wsD.Range(wsD.Cells(6, 1), wsD.Cells(cuoi, nCot)).AutoFilter
    wsD.Cells(1, 1).Select
    Application.Calculation = xlCalculationAutomatic
    Application.ScreenUpdating = True

    sai = VN("\u0110\u00e3 n\u1ea1p xong b\u1ea3ng k\u00ea FAST: ") & (cuoi - 6) & VN(" d\u00f2ng d\u1eef li\u1ec7u (d\u00f2ng 7 \u0111\u1ebfn d\u00f2ng ") & cuoi & ")."
    If cuoi > 4270 Then
        sai = sai & vbCrLf & vbCrLf & VN("CH\u00da \u00dd: d\u1eef li\u1ec7u v\u01b0\u1ee3t d\u00f2ng 4270, sheet FORM ch\u1ec9 \u0111\u1ecdc \u0111\u1ebfn d\u00f2ng 4270. B\u00e1o ng\u01b0\u1eddi ph\u1ee5 tr\u00e1ch m\u1edf r\u1ed9ng FORM.")
    End If
    On Error Resume Next
    ngayFast = wsD.Range("A7").Value
    ngayGiao = ThisWorkbook.Names("NGAY_GIAO").RefersToRange.Value
    If IsDate(ngayFast) And IsDate(ngayGiao) Then
        If Int(CDbl(CDate(ngayFast))) <> Int(CDbl(CDate(ngayGiao))) Then
            sai = sai & vbCrLf & vbCrLf & VN("CH\u00da \u00dd: ng\u00e0y trong FAST (") & Format$(CDate(ngayFast), "dd/mm/yyyy") & _
                  VN(") kh\u00e1c ng\u00e0y giao tr\u00ean sheet Th\u00e0nh Ph\u1ed1 (") & Format$(CDate(ngayGiao), "dd/mm/yyyy") & ")."
        End If
    End If
    On Error GoTo Loi
    HopThoai sai, vbInformation, VN("Ho\u00e0n t\u1ea5t")

Thoat:
    KhoiPhucTrangThai
    Exit Sub
Loi:
    BaoLoi "NapDuLieuCopyPasteA1"
    On Error Resume Next
    If Not wbN Is Nothing Then wbN.Close SaveChanges:=False
    Resume Thoat
End Sub

Public Sub XoaSachToanBoNoidungVaDinhDang()
    Dim ws As Worksheet
    Dim dc As Long

    On Error GoTo Loi
    g_buoc = "FAST xoa: kiem tra sheet"
    Set ws = ActiveSheet
    If ws.CodeName <> "Sheet6" Then
        HopThoai VN("N\u00fat n\u00e0y ch\u1ec9 d\u00f9ng \u1edf sheet FAST."), vbExclamation, VN("Sai sheet")
        Exit Sub
    End If
    If ws.ProtectContents Then
        HopThoai VN("Sheet \u0111ang b\u1ecb kh\u00f3a b\u1ea3o v\u1ec7. H\u00e3y b\u1ecf kh\u00f3a r\u1ed3i x\u00f3a l\u1ea1i."), vbExclamation, VN("Sheet b\u1ecb kh\u00f3a")
        Exit Sub
    End If
    dc = DongCuoiCoDuLieu(ws)
    If dc = 0 Then
        HopThoai VN("Sheet FAST \u0111\u00e3 tr\u1ed1ng."), vbInformation, VN("X\u00f3a d\u1eef li\u1ec7u")
        Exit Sub
    End If
    If HopThoai(VN("X\u00d3A to\u00e0n b\u1ed9 d\u1eef li\u1ec7u v\u00e0 \u0111\u1ecbnh d\u1ea1ng c\u1ee7a sheet FAST (") & dc & VN(" d\u00f2ng)?") & vbCrLf & vbCrLf & _
              VN("File s\u1ebd \u0111\u01b0\u1ee3c sao l\u01b0u t\u1ef1 \u0111\u1ed9ng tr\u01b0\u1edbc khi x\u00f3a."), vbYesNo + vbExclamation + vbDefaultButton2, VN("X\u00e1c nh\u1eadn x\u00f3a")) <> vbYes Then
        Exit Sub
    End If

    LuuTrangThai
    If Not SaoLuu("xoaFAST") Then GoTo Thoat
    Application.ScreenUpdating = False
    ws.Cells.ClearContents
    ws.Cells.ClearFormats
    If ws.AutoFilterMode Then ws.AutoFilterMode = False
    ws.Cells(1, 1).Select
    Application.ScreenUpdating = True
    HopThoai VN("\u0110\u00e3 x\u00f3a s\u1ea1ch d\u1eef li\u1ec7u v\u00e0 khung k\u1ebb c\u1ee7a sheet FAST \u0111\u1ec3 chu\u1ea9n b\u1ecb n\u1ea1p l\u1ea7n sau."), vbInformation, VN("Ho\u00e0n t\u1ea5t")

Thoat:
    KhoiPhucTrangThai
    Exit Sub
Loi:
    BaoLoi "XoaSachToanBoNoidungVaDinhDang"
    Resume Thoat
End Sub
