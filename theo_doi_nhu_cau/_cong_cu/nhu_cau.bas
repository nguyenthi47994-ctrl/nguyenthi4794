Option Explicit

#If VBA7 Then
Private Declare PtrSafe Function MessageBoxW Lib "user32" (ByVal hWnd As LongPtr, ByVal lpText As LongPtr, ByVal lpCaption As LongPtr, ByVal uType As Long) As Long
#Else
Private Declare Function MessageBoxW Lib "user32" (ByVal hWnd As Long, ByVal lpText As Long, ByVal lpCaption As Long, ByVal uType As Long) As Long
#End If

' Theo doi nhu cau v1.4 - Sheet code names: Sheet1=NHAP, Sheet2=NHAP VPP, Sheet3=THEO DOI NAM, Sheet4=THEO DOI VPP,
'   Sheet5=LICH SU, Sheet6=DANH MUC
' NHAP / NHAP VPP: ngay C2, thang G2, nam H2; luoi dong 7-66; cot D = so luong, cot G = ghi chu (chi NHAP), cot B = ten
Private Const GRID_FIRST As Long = 7
Private Const GRID_LAST As Long = 66
Private Const LS_FIRST As Long = 5
Private Const LS_LAST As Long = 2004
Private Const COL_BATCH As Long = 10
Private Const BACKUP_KEEP As Long = 30
Private Const DM_FIRST As Long = 5
Private Const DM_LAST As Long = 64

Private Function Tt() As String
    Tt = "Theo dõi nhu cầu"
End Function

' Hop thoai tieng Viet day du dau (MsgBox cua VBA khong hien duoc chu Viet tren may Anh)
Private Function Hop(ByVal prompt As String, ByVal style As Long) As Long
    Dim cap As String
    cap = Tt()
    Hop = MessageBoxW(0, StrPtr(prompt), StrPtr(cap), style + &H40000)
End Function

' Thanh thong bao tren trang NHAP: 0 xanh duong, 1 xanh la, 2 vang, 3 do
Private Sub Bao(ByVal ws As Worksheet, ByVal loai As Long, ByVal tx As String)
    Dim c As Range
    On Error Resume Next
    Set c = ws.Range("A3").MergeArea
    c.Cells(1, 1).Value = tx
    Select Case loai
        Case 1
            c.Interior.Color = RGB(198, 239, 206)
            c.Font.Color = RGB(0, 97, 0)
        Case 2
            c.Interior.Color = RGB(255, 230, 153)
            c.Font.Color = RGB(127, 96, 0)
        Case 3
            c.Interior.Color = RGB(255, 199, 206)
            c.Font.Color = RGB(156, 0, 6)
        Case Else
            c.Interior.Color = RGB(221, 235, 247)
            c.Font.Color = RGB(31, 56, 100)
    End Select
End Sub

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
        If IsEmpty(Sheet5.Cells(r, 2).Value) And IsEmpty(Sheet5.Cells(r, 5).Value) Then
            NextFreeRow = r
            Exit Function
        End If
    Next r
    NextFreeRow = 0
End Function

Private Function SoNguyen(ByVal v As Variant) As Long
    If IsError(v) Then Exit Function
    If IsEmpty(v) Then Exit Function
    If Not IsNumeric(v) Then Exit Function
    SoNguyen = CLng(v)
End Function

Public Sub LuuPhieu()
    DoLuu Sheet1, "T", True
End Sub

Public Sub LuuPhieuVPP()
    DoLuu Sheet2, "V", False
End Sub

Private Sub DoLuu(ByVal wsN As Worksheet, ByVal pre As String, ByVal coGhiChu As Boolean)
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
    Set wsL = Sheet5

    v = wsN.Range("C2").Value
    If Not IsError(v) Then
        If Not IsDate(v) Then
            If IsNumeric(v) Then
                If CDbl(v) > 36526 Then v = CDate(CDbl(v))
            End If
        End If
    End If
    If IsError(v) Or Not IsDate(v) Then
        Bao wsN, 3, "Ngày gửi chưa đúng. Nhập dạng 02/12/2026."
        Hop "Ngày gửi chưa đúng. Nhập dạng 02/12/2026.", vbExclamation
        wsN.Range("C2").Select
        Exit Sub
    End If
    dNgay = Int(CDate(v))
    m = SoNguyen(wsN.Range("G2").Value)
    If m < 1 Or m > 12 Then
        Bao wsN, 3, "Tháng dùng phải từ 1 đến 12."
        Hop "Tháng dùng phải từ 1 đến 12.", vbExclamation
        wsN.Range("G2").Select
        Exit Sub
    End If
    y = SoNguyen(wsN.Range("H2").Value)
    If y < 2020 Or y > 2100 Then
        Bao wsN, 3, "Năm dùng chưa đúng (ví dụ 2027)."
        Hop "Năm dùng chưa đúng (ví dụ 2027).", vbExclamation
        wsN.Range("H2").Select
        Exit Sub
    End If

    For r = GRID_FIRST To GRID_LAST
        v = wsN.Cells(r, 4).Value
        If IsError(v) Then
            Bao wsN, 3, "Dòng " & (r - GRID_FIRST + 1) & ": số lượng bị lỗi."
            Hop "Dòng " & (r - GRID_FIRST + 1) & ": số lượng bị lỗi.", vbExclamation
            wsN.Cells(r, 4).Select
            Exit Sub
        End If
        If Len(Trim(CStr(v))) > 0 Then
            If Len(CStr(wsN.Cells(r, 2).Value)) = 0 Then
                Bao wsN, 3, "Dòng " & (r - GRID_FIRST + 1) & " chưa có tên mặt hàng (thêm ở trang DANH MỤC)."
                Hop "Dòng " & (r - GRID_FIRST + 1) & " chưa có tên mặt hàng (thêm ở trang DANH MỤC).", vbExclamation
                wsN.Cells(r, 4).Select
                Exit Sub
            End If
            If Not IsNumeric(v) Then
                Bao wsN, 3, "Dòng " & (r - GRID_FIRST + 1) & ": số lượng phải là số."
                Hop "Dòng " & (r - GRID_FIRST + 1) & ": số lượng phải là số.", vbExclamation
                wsN.Cells(r, 4).Select
                Exit Sub
            End If
            If CDbl(v) <= 0 Then
                Bao wsN, 3, "Dòng " & (r - GRID_FIRST + 1) & ": số lượng phải lớn hơn 0."
                Hop "Dòng " & (r - GRID_FIRST + 1) & ": số lượng phải lớn hơn 0.", vbExclamation
                wsN.Cells(r, 4).Select
                Exit Sub
            End If
            n = n + 1
            itm(n) = CStr(wsN.Cells(r, 2).Value)
            qty(n) = CDbl(v)
            If coGhiChu Then nt(n) = CStr(wsN.Cells(r, 7).Value)
        End If
    Next r
    If n = 0 Then
        Bao wsN, 2, "Chưa điền số lượng nào ở cột SL GỬI LẦN NÀY (cột vàng)."
        Hop "Chưa điền số lượng nào ở cột SL GỬI LẦN NÀY (cột vàng).", vbInformation
        wsN.Range("D" & GRID_FIRST).Select
        Exit Sub
    End If

    nxt = LS_FIRST
    For k = 1 To n
        nxt = NextFreeRow(nxt)
        If nxt = 0 Then
            Bao wsN, 3, "Trang LỊCH SỬ đã đầy. Hãy báo Claude."
            Hop "Trang LỊCH SỬ đã đầy. Hãy báo Claude.", vbCritical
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

    msg = "Lưu " & n & " mặt hàng?"
    msg = msg & vbCrLf & "Ngày gửi: " & Format(dNgay, "dd/mm/yyyy")
    msg = msg & vbCrLf & "Tính cho tháng: " & m & "/" & y
    If dup > 0 Then
        msg = msg & vbCrLf & vbCrLf & "CHÚ Ý: " & dup & " mặt hàng đã có số liệu tháng này:" & dupTxt
        If dup > 5 Then msg = msg & vbCrLf & "   ..."
        msg = msg & vbCrLf & "Lưu thêm sẽ cộng dồn vào tháng đó."
    End If
    If Hop(msg, vbYesNo + vbQuestion + vbDefaultButton2) <> vbYes Then
        Bao wsN, 0, "Đã hủy, chưa lưu gì."
        Exit Sub
    End If

    If Not BackupNow() Then
        If Hop("Không sao lưu được. Vẫn lưu tiếp?", vbYesNo + vbExclamation + vbDefaultButton2) <> vbYes Then
            Bao wsN, 0, "Đã hủy, chưa lưu gì."
            Exit Sub
        End If
    End If

    Application.ScreenUpdating = False
    batch = pre & Format(Now, "yyyymmddhhnnss")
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
    wsN.Range("D" & GRID_FIRST & ":D" & GRID_LAST).ClearContents
    If coGhiChu Then wsN.Range("G" & GRID_FIRST & ":G" & GRID_LAST).ClearContents
    Application.ScreenUpdating = True
    ThisWorkbook.Save
    Bao wsN, 1, "ĐÃ LƯU " & n & " mặt hàng cho tháng " & m & "/" & y & " lúc " & Format(Now, "hh:nn") & ". Sai thì bấm XÓA LẦN LƯU CUỐI."
    wsN.Range("D" & GRID_FIRST).Select
    Exit Sub
Loi:
    Application.ScreenUpdating = True
    LogLoi "LuuPhieu " & pre, Err.Number, Err.Description
    Bao wsN, 3, "Có lỗi khi lưu. Đã ghi vào log.txt, gửi file này cho Claude."
    Hop "Có lỗi khi lưu: " & Err.Description & vbCrLf & "Đã ghi vào log.txt. Gửi file này cho Claude.", vbCritical
End Sub

Public Sub XoaLanLuuCuoi()
    DoXoaCuoi Sheet1, "T"
End Sub

Public Sub XoaLanLuuCuoiVPP()
    DoXoaCuoi Sheet2, "V"
End Sub

Private Sub DoXoaCuoi(ByVal wsN As Worksheet, ByVal pre As String)
    Dim wsL As Worksheet
    Dim r As Long
    Dim s As String
    Dim last As String
    Dim cnt As Long
    Dim m As Long
    Dim y As Long
    Dim d As Variant
    On Error GoTo Loi
    Set wsL = Sheet5
    For r = LS_FIRST To LS_LAST
        s = CStr(wsL.Cells(r, COL_BATCH).Value)
        If Len(s) > 0 Then
            If Left(s, 1) = pre Then
                If s > last Then last = s
            End If
        End If
    Next r
    If Len(last) = 0 Then
        Bao wsN, 2, "Chưa có lần lưu nào để xóa."
        Hop "Chưa có lần lưu nào để xóa.", vbInformation
        Exit Sub
    End If
    For r = LS_FIRST To LS_LAST
        If CStr(wsL.Cells(r, COL_BATCH).Value) = last Then
            If cnt = 0 Then
                d = wsL.Cells(r, 2).Value
                m = SoNguyen(wsL.Cells(r, 3).Value)
                y = SoNguyen(wsL.Cells(r, 4).Value)
            End If
            cnt = cnt + 1
        End If
    Next r
    If Hop("Xóa lần lưu cuối?" & vbCrLf & cnt & " mặt hàng, ngày gửi " & Format(d, "dd/mm/yyyy") & ", tháng " & m & "/" & y & _
        vbCrLf & vbCrLf & "Có bản sao lưu trước khi xóa.", vbYesNo + vbQuestion + vbDefaultButton2) <> vbYes Then
        Bao wsN, 0, "Đã hủy, chưa xóa gì."
        Exit Sub
    End If
    If Not BackupNow() Then
        If Hop("Không sao lưu được. Vẫn xóa?", vbYesNo + vbExclamation + vbDefaultButton2) <> vbYes Then
            Bao wsN, 0, "Đã hủy, chưa xóa gì."
            Exit Sub
        End If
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
    Bao wsN, 1, "ĐÃ XÓA " & cnt & " dòng của lần lưu cuối (tháng " & m & "/" & y & ")."
    Exit Sub
Loi:
    Application.ScreenUpdating = True
    LogLoi "XoaLanLuuCuoi " & pre, Err.Number, Err.Description
    Bao wsN, 3, "Có lỗi khi xóa. Đã ghi vào log.txt, gửi file này cho Claude."
    Hop "Có lỗi khi xóa: " & Err.Description & vbCrLf & "Đã ghi vào log.txt. Gửi file này cho Claude.", vbCritical
End Sub

Public Sub LamMoi()
    DoLamMoi Sheet1, True
End Sub

Public Sub LamMoiVPP()
    DoLamMoi Sheet2, False
End Sub

Private Sub DoLamMoi(ByVal wsN As Worksheet, ByVal coGhiChu As Boolean)
    Dim dem As Long
    On Error GoTo Loi
    dem = Application.WorksheetFunction.CountA(wsN.Range("D" & GRID_FIRST & ":D" & GRID_LAST))
    If coGhiChu Then dem = dem + Application.WorksheetFunction.CountA(wsN.Range("G" & GRID_FIRST & ":G" & GRID_LAST))
    If dem > 0 Then
        If Hop("Xóa hết số đã điền trên form (chưa lưu)?", vbYesNo + vbQuestion + vbDefaultButton2) <> vbYes Then
            Bao wsN, 0, "Đã hủy."
            Exit Sub
        End If
    End If
    wsN.Range("D" & GRID_FIRST & ":D" & GRID_LAST).ClearContents
    If coGhiChu Then wsN.Range("G" & GRID_FIRST & ":G" & GRID_LAST).ClearContents
    wsN.Range("C2").Formula = "=TODAY()"
    wsN.Range("G2").Formula = "=MONTH(EDATE(C2,1))"
    wsN.Range("H2").Formula = "=YEAR(EDATE(C2,1))"
    Bao wsN, 0, "Sẵn sàng. Điền số vào cột vàng, rồi bấm LƯU PHIẾU."
    wsN.Range("D" & GRID_FIRST).Select
    Exit Sub
Loi:
    LogLoi "LamMoi", Err.Number, Err.Description
    Hop "Có lỗi: " & Err.Description, vbCritical
End Sub

Public Sub DiTheoDoi()
    Sheet3.Activate
    Sheet3.Range("B3").Select
End Sub

Public Sub DiTheoDoiVPP()
    Sheet4.Activate
    Sheet4.Range("B3").Select
End Sub

Public Sub DiNhap()
    Sheet1.Activate
    Sheet1.Range("D" & GRID_FIRST).Select
End Sub

Public Sub DiNhapVPP()
    Sheet2.Activate
    Sheet2.Range("D" & GRID_FIRST).Select
End Sub

Public Sub ThemVatPham()
    Dim ws As Worksheet
    Dim r As Long
    On Error GoTo Loi
    Set ws = Sheet6
    For r = DM_FIRST To DM_LAST
        If Len(CStr(ws.Cells(r, 2).Value)) = 0 Then Exit For
    Next r
    If r > DM_LAST Then
        Hop "Danh mục đã đầy (60 mặt hàng).", vbExclamation
        Exit Sub
    End If
    ws.Activate
    If Len(CStr(ws.Cells(r, 9).Value)) = 0 Then ws.Cells(r, 9).Value = "Dùng"
    ws.Cells(r, 2).Select
    Hop "Gõ tên vật phẩm mới vào ô đang chọn (cột TÊN MẶT HÀNG, dòng " & r & ")." & vbCrLf & "Rồi điền ĐVT và chọn LOẠI (Hàng thường hoặc VPP)." & vbCrLf & "Chọn đủ LOẠI thì vật phẩm mới hiện ở trang nhập.", vbInformation
    Exit Sub
Loi:
    LogLoi "ThemVatPham", Err.Number, Err.Description
    Hop "Có lỗi: " & Err.Description, vbCritical
End Sub

Public Sub XoaVatPham()
    Dim ws As Worksheet
    Dim r As Long
    Dim i As Long
    Dim c As Long
    Dim ten As String
    Dim crit As String
    Dim cnt As Long
    On Error GoTo Loi
    Set ws = Sheet6
    If ActiveSheet.Name <> ws.Name Then
        Hop "Hãy vào trang DANH MỤC, bấm chọn 1 ô trên dòng vật phẩm cần xóa, rồi bấm lại nút này.", vbInformation
        Exit Sub
    End If
    r = ActiveCell.Row
    If r < DM_FIRST Or r > DM_LAST Then
        Hop "Hãy bấm chọn 1 ô trên dòng vật phẩm cần xóa (từ dòng 5 đến dòng 64).", vbInformation
        Exit Sub
    End If
    ten = CStr(ws.Cells(r, 2).Value)
    If Len(ten) = 0 Then
        Hop "Dòng này chưa có vật phẩm. Hãy chọn dòng có tên.", vbInformation
        Exit Sub
    End If
    crit = Replace(Replace(ten, "~", "~~"), "*", "~*")
    cnt = Application.WorksheetFunction.CountIf(Sheet5.Range("E" & LS_FIRST & ":E" & LS_LAST), crit)
    If cnt = 0 Then
        If Hop("Xóa hẳn vật phẩm này khỏi danh mục?" & vbCrLf & ten & vbCrLf & "(Chưa có số liệu nào.)", vbYesNo + vbQuestion + vbDefaultButton2) <> vbYes Then Exit Sub
        If Not BackupNow() Then
            If Hop("Không sao lưu được. Vẫn xóa?", vbYesNo + vbExclamation + vbDefaultButton2) <> vbYes Then Exit Sub
        End If
        Application.ScreenUpdating = False
        For i = r To DM_LAST - 1
            For c = 2 To 9
                If IsEmpty(ws.Cells(i + 1, c).Value) Then
                    ws.Cells(i, c).ClearContents
                Else
                    ws.Cells(i, c).Value = ws.Cells(i + 1, c).Value
                End If
            Next c
        Next i
        For c = 2 To 9
            ws.Cells(DM_LAST, c).ClearContents
        Next c
        Application.ScreenUpdating = True
        ThisWorkbook.Save
        Hop "Đã xóa: " & ten, vbInformation
    Else
        If CStr(ws.Cells(r, 9).Value) = "Ngưng" Then
            Hop "Vật phẩm này đã ngưng dùng rồi." & vbCrLf & "Muốn dùng lại: đổi cột TRẠNG THÁI thành Dùng.", vbInformation
            Exit Sub
        End If
        If Hop("Vật phẩm này đã có " & cnt & " dòng số liệu nên KHÔNG xóa hẳn." & vbCrLf & ten & vbCrLf & vbCrLf & "Chuyển sang NGƯNG DÙNG? (ẩn khỏi trang nhập, giữ số liệu cũ)", vbYesNo + vbQuestion + vbDefaultButton2) <> vbYes Then Exit Sub
        If Not BackupNow() Then
            If Hop("Không sao lưu được. Vẫn tiếp tục?", vbYesNo + vbExclamation + vbDefaultButton2) <> vbYes Then Exit Sub
        End If
        ws.Cells(r, 9).Value = "Ngưng"
        ThisWorkbook.Save
        Hop "Đã chuyển sang NGƯNG DÙNG: " & ten & vbCrLf & "Muốn dùng lại: đổi cột TRẠNG THÁI thành Dùng.", vbInformation
    End If
    Exit Sub
Loi:
    Application.ScreenUpdating = True
    LogLoi "XoaVatPham", Err.Number, Err.Description
    Hop "Có lỗi: " & Err.Description & vbCrLf & "Đã ghi vào log.txt. Gửi file này cho Claude.", vbCritical
End Sub

Public Sub DienGoiY()
    DoGoiY Sheet1
End Sub

Public Sub DienGoiYVPP()
    DoGoiY Sheet2
End Sub

Private Sub DoGoiY(ByVal wsN As Worksheet)
    Dim r As Long
    Dim n As Long
    Dim v As Variant
    On Error GoTo Loi
    For r = GRID_FIRST To GRID_LAST
        If Len(CStr(wsN.Cells(r, 2).Value)) > 0 Then
            If Len(Trim(CStr(wsN.Cells(r, 4).Value))) = 0 Then
                v = wsN.Cells(r, 6).Value
                If Not IsError(v) Then
                    If IsNumeric(v) And Not IsEmpty(v) Then
                        If CDbl(v) > 0 Then
                            wsN.Cells(r, 4).Value = CDbl(v)
                            n = n + 1
                        End If
                    End If
                End If
            End If
        End If
    Next r
    If n = 0 Then
        Bao wsN, 2, "Không có số gợi ý nào để điền (chưa có số liệu cũ, hoặc các ô vàng đã có số)."
    Else
        Bao wsN, 1, "Đã điền gợi ý cho " & n & " mặt hàng (theo trung bình). Kiểm lại từng số, sửa nếu cần, rồi bấm LƯU PHIẾU."
    End If
    wsN.Range("D" & GRID_FIRST).Select
    Exit Sub
Loi:
    LogLoi "DoGoiY", Err.Number, Err.Description
    Hop "Có lỗi: " & Err.Description, vbCritical
End Sub

Private Function SaoLuuNam(ByVal y As Long) As Boolean
    Dim fldr As String
    Dim tenGoc As String
    On Error GoTo Fail
    If Len(ThisWorkbook.Path) = 0 Then GoTo Fail
    fldr = ThisWorkbook.Path & Application.PathSeparator & "Sao_luu"
    If Dir(fldr, vbDirectory) = "" Then MkDir fldr
    tenGoc = ThisWorkbook.Name
    tenGoc = Left(tenGoc, InStrRev(tenGoc, ".") - 1)
    ThisWorkbook.SaveCopyAs fldr & Application.PathSeparator & "NAM_" & y & "_" & tenGoc & ".xlsm"
    SaoLuuNam = True
    Exit Function
Fail:
    SaoLuuNam = False
End Function

Public Sub SangNamMoi()
    Dim y As Long
    On Error GoTo Loi
    y = SoNguyen(Sheet3.Range("B3").Value)
    If y < 2020 Or y > 2099 Then
        Hop "Ô NĂM ở trang THEO DÕI chưa đúng (ví dụ 2027).", vbExclamation
        Exit Sub
    End If
    If Hop("Sang năm " & (y + 1) & "?" & vbCrLf & vbCrLf & "- Lưu 1 bản sao toàn bộ số liệu năm " & y & " vào thư mục Sao_luu." & vbCrLf & "- 2 bảng theo dõi chuyển sang năm " & (y + 1) & " (bắt đầu lại từ T1)." & vbCrLf & "- Lịch sử cũ vẫn giữ để tính trung bình năm trước.", vbYesNo + vbQuestion + vbDefaultButton2) <> vbYes Then Exit Sub
    If Not SaoLuuNam(y) Then
        If Hop("Không lưu được bản sao năm " & y & ". Vẫn sang năm mới?", vbYesNo + vbExclamation + vbDefaultButton2) <> vbYes Then Exit Sub
    End If
    Sheet3.Range("B3").Value = y + 1
    Sheet4.Range("B3").Value = y + 1
    ThisWorkbook.Save
    Hop "Đã sang năm " & (y + 1) & ". Bảng theo dõi bắt đầu lại từ T1." & vbCrLf & "Bản sao năm " & y & " nằm trong thư mục Sao_luu.", vbInformation
    Exit Sub
Loi:
    LogLoi "SangNamMoi", Err.Number, Err.Description
    Hop "Có lỗi: " & Err.Description & vbCrLf & "Đã ghi vào log.txt. Gửi file này cho Claude.", vbCritical
End Sub
