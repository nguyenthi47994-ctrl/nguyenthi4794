Option Explicit
' ===== BAO CAO LAO DONG - KHO + BOC XEP - macro v1.2 =====
' Chi dung chu khong dau trong VBA (Excel 2016 hien sai chu co dau trong MsgBox)

Private Const SH_PK As String = "PHIEU KHO"
Private Const SH_PB As String = "PHIEU BOC XEP"
Private Const SH_LK As String = "LICH KHO"
Private Const SH_LB As String = "LICH BOC XEP"
Private Const SH_TH As String = "TONG HOP TUAN"
Private Const SH_DS As String = "DANH SACH"
Private Const VUNG_LK As String = "E5:K32"
Private Const VUNG_LB As String = "E5:K21"
Private Const BLK As Long = 40

' ---------- ham phu ----------
Private Function HoiInHayXem(tieuDe As String, noiDung As String) As Integer
    ' 1 = in, 2 = xem truoc, 0 = huy
    Dim r As VbMsgBoxResult
    r = MsgBox(noiDung & vbCrLf & vbCrLf & _
        "YES  = IN NGAY" & vbCrLf & _
        "NO   = XEM TRUOC (khong in)" & vbCrLf & _
        "CANCEL = HUY", vbYesNoCancel + vbQuestion, tieuDe)
    Select Case r
        Case vbYes: HoiInHayXem = 1
        Case vbNo: HoiInHayXem = 2
        Case Else: HoiInHayXem = 0
    End Select
End Function

Private Function CoNgay() As Boolean
    If IsDate(ThisWorkbook.Worksheets(SH_LK).Range("E4").Value) Then
        CoNgay = True
    Else
        MsgBox "Chua co ngay THU HAI o o E4 (sheet LICH KHO).", vbExclamation, "THIEU NGAY"
        CoNgay = False
    End If
End Function

Private Function DemTenSai() As Long
    Dim ds As Range, c As Range, n As Long, v As String
    Set ds = ThisWorkbook.Worksheets(SH_DS).Range("C5:C64")
    For Each c In ThisWorkbook.Worksheets(SH_LK).Range(VUNG_LK).Cells
        v = CStr(c.Value)
        If v <> "" Then
            If Application.WorksheetFunction.CountIf(ds, v) = 0 Then n = n + 1
        End If
    Next c
    For Each c In ThisWorkbook.Worksheets(SH_LB).Range(VUNG_LB).Cells
        v = CStr(c.Value)
        If v <> "" Then
            If Application.WorksheetFunction.CountIf(ds, v) = 0 Then n = n + 1
        End If
    Next c
    DemTenSai = n
End Function

Private Function CanhBaoTenSai() As Boolean
    Dim n As Long
    n = DemTenSai()
    If n = 0 Then
        CanhBaoTenSai = True
    Else
        CanhBaoTenSai = (MsgBox("Co " & n & " o ten SAI (to DO) trong lich." & vbCrLf & _
            "Phieu se THIEU nhung nguoi nay." & vbCrLf & vbCrLf & _
            "Van tiep tuc?", vbYesNo + vbExclamation, "CANH BAO") = vbYes)
    End If
End Function

Private Sub InMotKhoi(tenSheet As String, idx As Long, xem As Boolean)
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

' ---------- cac nut ----------
Public Sub InCaTuan()
    Dim k As Integer
    If Not CoNgay() Then Exit Sub
    Application.Calculate
    If Not CanhBaoTenSai() Then Exit Sub
    k = HoiInHayXem("IN CA TUAN", "In 7 phieu KHO + 7 phieu BOC XEP (14 trang A4).")
    If k = 0 Then Exit Sub
    ThisWorkbook.Worksheets(Array(SH_PK, SH_PB)).PrintOut Preview:=(k = 2)
End Sub

Public Sub In1Ngay()
    Dim s As String, t As String, d As Long, k As Integer, i As Long
    Dim d0 As Date, msg As String, macDinh As String, tenTo As String
    If Not CoNgay() Then Exit Sub
    Application.Calculate
    d0 = ThisWorkbook.Worksheets(SH_LK).Range("E4").Value
    msg = "GO SO NGAY CAN IN:" & vbCrLf
    For i = 0 To 6
        If i < 6 Then
            msg = msg & vbCrLf & (i + 2) & " = Thu " & (i + 2) & "   (" & Format(d0 + i, "dd/mm") & ")"
        Else
            msg = msg & vbCrLf & "8 = Chu nhat   (" & Format(d0 + i, "dd/mm") & ")"
        End If
    Next i
    macDinh = ""
    If Date >= d0 And Date <= d0 + 6 Then macDinh = CStr(Date - d0 + 2)
    s = Trim(InputBox(msg, "IN 1 NGAY", macDinh))
    If s = "" Then Exit Sub
    If Not IsNumeric(s) Then MsgBox "Chi go so tu 2 den 8.", vbExclamation, "IN 1 NGAY": Exit Sub
    d = CLng(s)
    If d < 2 Or d > 8 Then MsgBox "Chi go so tu 2 den 8.", vbExclamation, "IN 1 NGAY": Exit Sub
    t = Trim(InputBox("IN TO NAO?" & vbCrLf & vbCrLf & "1 = KHO" & vbCrLf & "2 = BOC XEP" & vbCrLf & "3 = CA 2 TO", "IN 1 NGAY", "3"))
    If t = "" Then Exit Sub
    Select Case t
        Case "1": tenTo = "KHO"
        Case "2": tenTo = "BOC XEP"
        Case "3": tenTo = "CA 2 TO"
        Case Else: MsgBox "Chi go 1, 2 hoac 3.", vbExclamation, "IN 1 NGAY": Exit Sub
    End Select
    If Not CanhBaoTenSai() Then Exit Sub
    k = HoiInHayXem("IN 1 NGAY", "In phieu ngay " & Format(d0 + d - 2, "dd/mm/yyyy") & " - " & tenTo & ".")
    If k = 0 Then Exit Sub
    If t = "1" Or t = "3" Then InMotKhoi SH_PK, d - 2, (k = 2)
    If t = "2" Or t = "3" Then InMotKhoi SH_PB, d - 2, (k = 2)
End Sub

Public Sub InLich()
    Dim k As Integer
    If Not CoNgay() Then Exit Sub
    k = HoiInHayXem("IN LICH", "In LICH KHO + LICH BOC XEP (2 trang ngang).")
    If k = 0 Then Exit Sub
    ThisWorkbook.Worksheets(Array(SH_LK, SH_LB)).PrintOut Preview:=(k = 2)
End Sub

Public Sub InTongHop()
    Dim k As Integer
    If Not CoNgay() Then Exit Sub
    Application.Calculate
    k = HoiInHayXem("IN TONG HOP", "In bang TONG HOP TUAN.")
    If k = 0 Then Exit Sub
    ThisWorkbook.Worksheets(SH_TH).PrintOut Preview:=(k = 2)
End Sub

Public Sub TuanMoi()
    Dim wk As Worksheet, wb As Worksheet, d0 As Date, r As VbMsgBoxResult
    Dim thuMuc As String, f As String, sep As String
    Set wk = ThisWorkbook.Worksheets(SH_LK)
    Set wb = ThisWorkbook.Worksheets(SH_LB)
    If Not CoNgay() Then Exit Sub
    If ThisWorkbook.Path = "" Then
        MsgBox "Hay LUU file truoc (File > Save As) roi bam lai.", vbExclamation, "TUAN MOI"
        Exit Sub
    End If
    d0 = wk.Range("E4").Value
    r = MsgBox("CHUYEN SANG TUAN MOI:  " & Format(d0 + 7, "dd/mm/yyyy") & "  den  " & Format(d0 + 13, "dd/mm/yyyy") & vbCrLf & vbCrLf & _
        "Truoc khi doi, file tuan cu se duoc LUU 1 BAN SAO vao thu muc SaoLuu." & vbCrLf & vbCrLf & _
        "YES  = XOA HET TEN tuan cu (go lich moi tu dau)" & vbCrLf & _
        "NO   = GIU TEN tuan cu (chi sua cho thay doi)" & vbCrLf & _
        "CANCEL = HUY", vbYesNoCancel + vbQuestion, "TUAN MOI")
    If r = vbCancel Then Exit Sub
    sep = Application.PathSeparator
    thuMuc = ThisWorkbook.Path & sep & "SaoLuu"
    On Error GoTo LOI
    If Dir(thuMuc, vbDirectory) = "" Then MkDir thuMuc
    f = thuMuc & sep & "BaoCao_" & Format(d0, "dd-mm-yyyy") & "_den_" & Format(d0 + 6, "dd-mm-yyyy") & ".xlsm"
    ThisWorkbook.SaveCopyAs f
    On Error GoTo 0
    If r = vbYes Then
        wk.Range(VUNG_LK).ClearContents
        wb.Range(VUNG_LB).ClearContents
    End If
    wk.Range("E4").Value = d0 + 7
    Application.Calculate
    ThisWorkbook.Save
    wk.Activate
    MsgBox "DA XONG. Tuan moi: " & Format(d0 + 7, "dd/mm/yyyy") & " - " & Format(d0 + 13, "dd/mm/yyyy") & vbCrLf & vbCrLf & _
        "Ban sao tuan cu:" & vbCrLf & f, vbInformation, "TUAN MOI"
    Exit Sub
LOI:
    MsgBox "KHONG luu duoc ban sao, chua doi gi ca." & vbCrLf & "Loi: " & Err.Description, vbCritical, "TUAN MOI"
End Sub
