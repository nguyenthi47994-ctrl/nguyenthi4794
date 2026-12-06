Option Explicit

' Theo doi nhu cau v1.1 - Sheet code names: Sheet1=NHAP, Sheet2=THEO DOI NAM, Sheet3=LICH SU, Sheet4=DANH MUC
Private Const GRID_FIRST As Long = 9
Private Const GRID_LAST As Long = 68
Private Const LS_FIRST As Long = 5
Private Const LS_LAST As Long = 2004
Private Const COL_BATCH As Long = 10
Private Const BACKUP_KEEP As Long = 30

Private Function Tt() As String
    Tt = "Theo dõi nhu cầu"
End Function

Private Sub LogLoi(ByVal ten As String, ByVal num As Long, ByVal mo As String)
    Dim f As Integer
    Dim p As String
    On Error Resume Next
    p = ThisWorkbook.Path
    If Len(p) = 0 Then Exit Sub
    f = FreeFile
    Open p & Application.PathSeparator & "log.txt" For Append As #f
    Print #f, Format(Now, "yyyy-mm-dd hh:nn:ss") & " | " & ten & " | " & num & " | " & mo
    Close #f
End Sub

Private Function BackupNow() As Boolean
    Dim fldr As String
    Dim tenGoc As String
    Dim f As String
    Dim nm(0 To 999) As String
    Dim cnt As Long
    Dim i As Long
    Dim j As Long
    Dim t As String
    On Error GoTo Fail
    If Len(ThisWorkbook.Path) = 0 Then GoTo Fail
    fldr = ThisWorkbook.Path & Application.PathSeparator & "Sao_luu"
    If Dir(fldr, vbDirectory) = "" Then MkDir fldr
    tenGoc = ThisWorkbook.Name
    tenGoc = Left(tenGoc, InStrRev(tenGoc, ".") - 1)
    ThisWorkbook.SaveCopyAs fldr & Application.PathSeparator & tenGoc & "_" & Format(Now, "yyyymmdd_hhnnss") & ".xlsm"
    BackupNow = True
    On Error Resume Next
    f = Dir(fldr & Application.PathSeparator & tenGoc & "_*.xlsm")
    Do While Len(f) > 0 And cnt < 1000
        nm(cnt) = f
        cnt = cnt + 1
        f = Dir()
    Loop
    For i = 0 To cnt - 2
        For j = i + 1 To cnt - 1
            If nm(j) < nm(i) Then
                t = nm(i)
                nm(i) = nm(j)
                nm(j) = t
            End If
        Next j
    Next i
    For i = 0 To cnt - BACKUP_KEEP - 1
        Kill fldr & Application.PathSeparator & nm(i)
    Next i
    Exit Function
Fail:
    BackupNow = False
End Function

Private Function NextFreeRow(ByVal startRow As Long) As Long
    Dim r As Long
    For r = startRow To LS_LAST
        If IsEmpty(Sheet3.Cells(r, 2).Value) And IsEmpty(Sheet3.Cells(r, 5).Value) Then
            NextFreeRow = r
            Exit Function
        End If
    Next r
    NextFreeRow = 0
End Function

Public Sub LuuPhieu()
    Dim wsN As Worksheet
    Dim wsL As Worksheet
    Dim v As Variant
    Dim dNgay As Date
    Dim m As Long
    Dim y As Long
    Dim r As Long
    Dim n As Long
    Dim k As Long
    Dim itm(1 To 60) As String
    Dim qty(1 To 60) As Double
    Dim nt(1 To 60) As String
    Dim rowL(1 To 60) As Long
    Dim dup As Long
    Dim dupTxt As String
    Dim msg As String
    Dim batch As String
    Dim nxt As Long
    Dim crit As String
    On Error GoTo Loi
    Set wsN = Sheet1
    Set wsL = Sheet3

    v = wsN.Range("C3").Value
    If IsError(v) Or Not IsDate(v) Then
        MsgBox "Ngày gửi chưa đúng. Nhập dạng 02/12/2026.", vbExclamation, Tt()
        wsN.Range("C3").Select
        Exit Sub
    End If
    dNgay = Int(CDate(v))
    v = wsN.Range("E3").Value
    If IsError(v) Or IsEmpty(v) Then v = 0
    If Not IsNumeric(v) Then v = 0
    m = CLng(v)
    If m < 1 Or m > 12 Then
        MsgBox "Tháng dùng phải từ 1 đến 12.", vbExclamation, Tt()
        wsN.Range("E3").Select
        Exit Sub
    End If
    v = wsN.Range("G3").Value
    If IsError(v) Or IsEmpty(v) Then v = 0
    If Not IsNumeric(v) Then v = 0
    y = CLng(v)
    If y < 2020 Or y > 2100 Then
        MsgBox "Năm dùng chưa đúng (ví dụ 2027).", vbExclamation, Tt()
        wsN.Range("G3").Select
        Exit Sub
    End If

    For r = GRID_FIRST To GRID_LAST
        v = wsN.Cells(r, 6).Value
        If IsError(v) Then
            MsgBox "Dòng " & (r - GRID_FIRST + 1) & ": số lượng bị lỗi.", vbExclamation, Tt()
            wsN.Cells(r, 6).Select
            Exit Sub
        End If
        If Len(Trim(CStr(v))) > 0 Then
            If Len(CStr(wsN.Cells(r, 2).Value)) = 0 Then
                MsgBox "Dòng " & (r - GRID_FIRST + 1) & " chưa có tên mặt hàng (thêm ở trang DANH MỤC).", vbExclamation, Tt()
                wsN.Cells(r, 6).Select
                Exit Sub
            End If
            If Not IsNumeric(v) Then
                MsgBox "Dòng " & (r - GRID_FIRST + 1) & ": số lượng phải là số.", vbExclamation, Tt()
                wsN.Cells(r, 6).Select
                Exit Sub
            End If
            If CDbl(v) <= 0 Then
                MsgBox "Dòng " & (r - GRID_FIRST + 1) & ": số lượng phải lớn hơn 0.", vbExclamation, Tt()
                wsN.Cells(r, 6).Select
                Exit Sub
            End If
            n = n + 1
            itm(n) = CStr(wsN.Cells(r, 2).Value)
            qty(n) = CDbl(v)
            nt(n) = CStr(wsN.Cells(r, 7).Value)
        End If
    Next r
    If n = 0 Then
        MsgBox "Chưa điền số lượng nào ở cột SL GỬI LẦN NÀY.", vbInformation, Tt()
        wsN.Range("F9").Select
        Exit Sub
    End If

    nxt = LS_FIRST
    For k = 1 To n
        nxt = NextFreeRow(nxt)
        If nxt = 0 Then
            MsgBox "Trang LỊCH SỬ đã đầy. Hãy sang năm mới hoặc báo Claude.", vbCritical, Tt()
            Exit Sub
        End If
        rowL(k) = nxt
        nxt = nxt + 1
    Next k

    For k = 1 To n
        crit = Replace(Replace(itm(k), "~", "~~"), "*", "~*")
        If Application.WorksheetFunction.CountIfs(wsL.Range("E" & LS_FIRST & ":E" & LS_LAST), crit, _
            wsL.Range("C" & LS_FIRST & ":C" & LS_LAST), m, wsL.Range("D" & LS_FIRST & ":D" & LS_LAST), y) > 0 Then
            dup = dup + 1
            If dup <= 5 Then dupTxt = dupTxt & vbCrLf & "   - " & itm(k)
        End If
    Next k

    msg = "Lưu " & n & " mặt hàng"
    msg = msg & vbCrLf & "Ngày gửi: " & Format(dNgay, "dd/mm/yyyy")
    msg = msg & vbCrLf & "Tính cho tháng: " & m & "/" & y
    If dup > 0 Then
        msg = msg & vbCrLf & vbCrLf & "CHÚ Ý: " & dup & " mặt hàng đã có số liệu tháng này:" & dupTxt
        If dup > 5 Then msg = msg & vbCrLf & "   ..."
        msg = msg & vbCrLf & "Lưu thêm sẽ cộng dồn vào tháng đó."
    End If
    msg = msg & vbCrLf & vbCrLf & "Đồng ý lưu?"
    If MsgBox(msg, vbYesNo + vbQuestion + vbDefaultButton2, Tt()) <> vbYes Then Exit Sub

    If Not BackupNow() Then
        If MsgBox("Không sao lưu được. Vẫn lưu tiếp?", vbYesNo + vbExclamation + vbDefaultButton2, Tt()) <> vbYes Then Exit Sub
    End If

    Application.ScreenUpdating = False
    batch = Format(Now, "yyyymmddhhnnss")
    For k = 1 To n
        r = rowL(k)
        wsL.Cells(r, 2).Value = CDate(dNgay)
        wsL.Cells(r, 3).Value = m
        wsL.Cells(r, 4).Value = y
        wsL.Cells(r, 5).Value = itm(k)
        wsL.Cells(r, 7).Value = qty(k)
        If Len(nt(k)) > 0 Then wsL.Cells(r, 9).Value = nt(k)
        wsL.Cells(r, COL_BATCH).Value = batch
    Next k
    wsN.Range("F" & GRID_FIRST & ":G" & GRID_LAST).ClearContents
    Application.ScreenUpdating = True
    ThisWorkbook.Save
    MsgBox "Đã lưu " & n & " mặt hàng cho tháng " & m & "/" & y & ".", vbInformation, Tt()
    wsN.Range("F9").Select
    Exit Sub
Loi:
    Application.ScreenUpdating = True
    LogLoi "LuuPhieu", Err.Number, Err.Description
    MsgBox "Có lỗi khi lưu: " & Err.Description & vbCrLf & "Đã ghi vào log.txt. Gửi file này cho Claude.", vbCritical, Tt()
End Sub

Public Sub XoaLanLuuCuoi()
    Dim wsL As Worksheet
    Dim r As Long
    Dim s As String
    Dim last As String
    Dim cnt As Long
    Dim m As Long
    Dim y As Long
    Dim d As Variant
    On Error GoTo Loi
    Set wsL = Sheet3
    For r = LS_FIRST To LS_LAST
        s = CStr(wsL.Cells(r, COL_BATCH).Value)
        If Len(s) > 0 Then
            If s > last Then last = s
        End If
    Next r
    If Len(last) = 0 Then
        MsgBox "Chưa có lần lưu nào để xóa.", vbInformation, Tt()
        Exit Sub
    End If
    For r = LS_FIRST To LS_LAST
        If CStr(wsL.Cells(r, COL_BATCH).Value) = last Then
            If cnt = 0 Then
                d = wsL.Cells(r, 2).Value
                m = CLng(wsL.Cells(r, 3).Value)
                y = CLng(wsL.Cells(r, 4).Value)
            End If
            cnt = cnt + 1
        End If
    Next r
    If MsgBox("Xóa lần lưu cuối?" & vbCrLf & cnt & " mặt hàng, ngày gửi " & Format(d, "dd/mm/yyyy") & ", tháng " & m & "/" & y & _
        vbCrLf & vbCrLf & "Có bản sao lưu trước khi xóa.", vbYesNo + vbQuestion + vbDefaultButton2, Tt()) <> vbYes Then Exit Sub
    If Not BackupNow() Then
        If MsgBox("Không sao lưu được. Vẫn xóa?", vbYesNo + vbExclamation + vbDefaultButton2, Tt()) <> vbYes Then Exit Sub
    End If
    Application.ScreenUpdating = False
    For r = LS_FIRST To LS_LAST
        If CStr(wsL.Cells(r, COL_BATCH).Value) = last Then
            wsL.Cells(r, 2).ClearContents
            wsL.Cells(r, 5).ClearContents
            wsL.Cells(r, 7).ClearContents
            wsL.Cells(r, 9).ClearContents
            wsL.Cells(r, COL_BATCH).ClearContents
            wsL.Cells(r, 3).Formula = "=IF(B" & r & "="""","""",MONTH(EDATE(B" & r & ",1)))"
            wsL.Cells(r, 4).Formula = "=IF(B" & r & "="""","""",YEAR(EDATE(B" & r & ",1)))"
        End If
    Next r
    Application.ScreenUpdating = True
    ThisWorkbook.Save
    MsgBox "Đã xóa " & cnt & " dòng của lần lưu cuối.", vbInformation, Tt()
    Exit Sub
Loi:
    Application.ScreenUpdating = True
    LogLoi "XoaLanLuuCuoi", Err.Number, Err.Description
    MsgBox "Có lỗi khi xóa: " & Err.Description & vbCrLf & "Đã ghi vào log.txt. Gửi file này cho Claude.", vbCritical, Tt()
End Sub

Public Sub LamMoi()
    Dim wsN As Worksheet
    On Error GoTo Loi
    Set wsN = Sheet1
    If Application.WorksheetFunction.CountA(wsN.Range("F" & GRID_FIRST & ":G" & GRID_LAST)) > 0 Then
        If MsgBox("Xóa hết số đã điền trên form (chưa lưu)?", vbYesNo + vbQuestion + vbDefaultButton2, Tt()) <> vbYes Then Exit Sub
    End If
    wsN.Range("F" & GRID_FIRST & ":G" & GRID_LAST).ClearContents
    wsN.Range("C3").Formula = "=TODAY()"
    wsN.Range("E3").Formula = "=MONTH(EDATE(C3,1))"
    wsN.Range("G3").Formula = "=YEAR(EDATE(C3,1))"
    wsN.Range("F9").Select
    Exit Sub
Loi:
    LogLoi "LamMoi", Err.Number, Err.Description
    MsgBox "Có lỗi: " & Err.Description, vbCritical, Tt()
End Sub

Public Sub DiTheoDoi()
    Sheet2.Activate
    Sheet2.Range("B3").Select
End Sub

Public Sub DiNhap()
    Sheet1.Activate
    Sheet1.Range("F9").Select
End Sub
