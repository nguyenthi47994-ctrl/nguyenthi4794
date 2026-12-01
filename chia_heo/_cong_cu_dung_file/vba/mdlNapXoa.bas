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
        HopThoai VN("Nút này chỉ dùng ở sheet PHƠI HEO TỈNH hoặc PHƠI HEO THÀNH PHỐ."), vbExclamation, VN("Sai sheet")
        Exit Sub
    End If
    If wsD.ProtectContents Then
        HopThoai VN("Sheet đang bị khóa bảo vệ. Hãy bỏ khóa rồi nạp lại."), vbExclamation, VN("Sheet bị khóa")
        Exit Sub
    End If

    g_buoc = "nap: chon file"
    fN = Application.GetOpenFilename("Excel (*.xls*),*.xls*", , VN("Chọn file PKD chứa dữ liệu phơi"))
    If VarType(fN) = vbBoolean Then Exit Sub

    LuuTrangThai
    Application.ScreenUpdating = False
    g_buoc = "nap: mo file nguon"
    Set wbN = Workbooks.Open(Filename:=CStr(fN), ReadOnly:=True, UpdateLinks:=0)

    g_buoc = "nap: lap danh sach sheet"
    ds = VN("Danh sách các sheet trong file:") & vbCrLf & vbCrLf
    For i = 1 To wbN.Sheets.Count
        ds = ds & i & ". " & wbN.Sheets(i).Name & vbCrLf
    Next i
    Application.ScreenUpdating = True
    g_buoc = "nap: nhap so thu tu sheet"
    HopThoai ds & VN("Bấm OK rồi nhập SỐ THỨ TỰ của sheet cần lấy."), vbInformation, VN("CHỌN SHEET")
    lcv = Application.InputBox(Prompt:=VN("Nhập SỐ THỨ TỰ sheet cần lấy (từ 1 đến ") & wbN.Sheets.Count & "):", Title:=VN("CHỌN SHEET"), Type:=2)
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
        HopThoai VN("Chưa nhập số hoặc nhập sai!"), vbCritical, VN("Lỗi")
        wbN.Close SaveChanges:=False
        GoTo Thoat
    End If
    k = CLng(lc)
    If k < 1 Or k > wbN.Sheets.Count Then
        HopThoai VN("Số thứ tự không đúng!"), vbCritical, VN("Lỗi")
        wbN.Close SaveChanges:=False
        GoTo Thoat
    End If
    g_buoc = "nap: lay sheet nguon"
    If TypeName(wbN.Sheets(k)) <> "Worksheet" Then
        HopThoai VN("Mục số ") & k & VN(" không phải sheet dữ liệu (là biểu đồ). Chọn số khác."), vbCritical, VN("Lỗi")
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
        HopThoai VN("Sheet '") & tenN & VN("' không có dữ liệu để lấy."), vbExclamation, VN("Không có dữ liệu")
        wbN.Close SaveChanges:=False
        GoTo Thoat
    End If

    g_buoc = "nap: tim dong cuoi sheet dich"
    dc = DongCuoiCoDuLieu(wsD)
    dongDau = dc + 1
    If dc > 0 Then
        g_buoc = "nap: hoi xoa hay noi tiep"
        kq = HopThoai(VN("Sheet đang có dữ liệu (đến dòng ") & dc & ")." & vbCrLf & vbCrLf & _
                    VN("YES = Xóa hết dữ liệu cũ rồi nạp mới") & vbCrLf & _
                    VN("NO = Nạp nối tiếp vào cuối (giữ dữ liệu cũ)") & vbCrLf & _
                    VN("CANCEL = Hủy"), vbYesNoCancel + vbQuestion + vbDefaultButton2, VN("Nạp dữ liệu"))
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
    HopThoai VN("Đã nạp xong dữ liệu từ sheet: ") & tenN & vbCrLf & _
           VN("Vào sheet ") & wsD.Name & VN(", từ dòng ") & dongDau & VN(" đến dòng ") & dongCuoi & "." & vbCrLf & vbCrLf & _
           VN("Hãy mở sheet KIỂM TRA để xem số liệu có khớp không."), vbInformation, VN("Hoàn tất")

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
        HopThoai VN("Nút này chỉ dùng ở sheet PHƠI HEO TỈNH hoặc PHƠI HEO THÀNH PHỐ."), vbExclamation, VN("Sai sheet")
        Exit Sub
    End If
    If ws.ProtectContents Then
        HopThoai VN("Sheet đang bị khóa bảo vệ. Hãy bỏ khóa rồi xóa lại."), vbExclamation, VN("Sheet bị khóa")
        Exit Sub
    End If
    dc = DongCuoiCoDuLieu(ws)
    If dc = 0 Then
        HopThoai VN("Sheet này đã trống."), vbInformation, VN("Xóa dữ liệu")
        Exit Sub
    End If
    If HopThoai(VN("XÓA toàn bộ dữ liệu của sheet ") & ws.Name & " (" & dc & VN(" dòng)?") & vbCrLf & vbCrLf & _
              VN("File sẽ được sao lưu tự động trước khi xóa."), vbYesNo + vbExclamation + vbDefaultButton2, VN("Xác nhận xóa")) <> vbYes Then
        Exit Sub
    End If

    LuuTrangThai
    g_buoc = "xoa: sao luu"
    If Not SaoLuu("xoa") Then GoTo Thoat
    g_buoc = "xoa: xoa noi dung"
    ws.Cells.ClearContents
    ws.Cells(1, 1).Select
    HopThoai VN("Đã xóa trống dữ liệu của sheet ") & ws.Name & ".", vbInformation, VN("Hoàn tất")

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
        HopThoai VN("Nút này chỉ dùng ở sheet FAST."), vbExclamation, VN("Sai sheet")
        Exit Sub
    End If
    If wsD.ProtectContents Then
        HopThoai VN("Sheet đang bị khóa bảo vệ. Hãy bỏ khóa rồi nạp lại."), vbExclamation, VN("Sheet bị khóa")
        Exit Sub
    End If

    fN = Application.GetOpenFilename("Excel (*.xls*),*.xls*", , VN("Chọn file bảng kê FAST (xuất từ phần mềm phiếu)"))
    If VarType(fN) = vbBoolean Then Exit Sub

    LuuTrangThai
    Application.ScreenUpdating = False
    Application.DisplayAlerts = False
    g_buoc = "FAST nap: mo file nguon"
    Set wbN = Workbooks.Open(Filename:=CStr(fN), ReadOnly:=True, UpdateLinks:=0)
    If TypeName(wbN.Sheets(1)) <> "Worksheet" Then
        HopThoai VN("Sheet đầu tiên của file không phải sheet dữ liệu."), vbCritical, VN("Lỗi")
        wbN.Close SaveChanges:=False
        GoTo Thoat
    End If
    Set wsN = wbN.Sheets(1)
    g_buoc = "FAST nap: kiem tra tieu de"

    ' Kiem tra dung cau truc bang ke: tieu de o dong 6
    sai = ""
    If Txt(wsN.Range("H6").Value) <> VN("Mã vị trí nhập") Then sai = sai & VN("- Ô H6 phải là 'Mã vị trí nhập'") & vbCrLf
    If Txt(wsN.Range("P6").Value) <> VN("Tên vật tư") Then sai = sai & VN("- Ô P6 phải là 'Tên vật tư'") & vbCrLf
    If Txt(wsN.Range("R6").Value) <> VN("Số lượng") Then sai = sai & VN("- Ô R6 phải là 'Số lượng'") & vbCrLf
    If Txt(wsN.Range("AR6").Value) <> VN("Số mảnh/Con") Then sai = sai & VN("- Ô AR6 phải là 'Số mảnh/Con'") & vbCrLf
    If sai <> "" Then
        Application.ScreenUpdating = True
        kq = HopThoai(VN("File này có vẻ KHÔNG đúng dạng bảng kê FAST:") & vbCrLf & vbCrLf & sai & vbCrLf & _
                    VN("Các công thức chia heo sẽ đọc sai nếu nạp file này.") & vbCrLf & VN("Vẫn nạp?"), _
                    vbYesNo + vbExclamation + vbDefaultButton2, VN("Kiểm tra file nguồn"))
        Application.ScreenUpdating = False
        If kq <> vbYes Then
            wbN.Close SaveChanges:=False
            GoTo Thoat
        End If
    End If

    dc = DongCuoiCoDuLieu(wsD)
    If dc > 6 Then
        Application.ScreenUpdating = True
        kq = HopThoai(VN("Sheet FAST đang có dữ liệu cũ (đến dòng ") & dc & ")." & vbCrLf & vbCrLf & _
                    VN("Nạp mới sẽ XÓA dữ liệu cũ và thay bằng file vừa chọn.") & vbCrLf & _
                    VN("File được sao lưu tự động trước khi nạp.") & vbCrLf & VN("Tiếp tục?"), _
                    vbYesNo + vbQuestion + vbDefaultButton2, VN("Nạp FAST"))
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

    sai = VN("Đã nạp xong bảng kê FAST: ") & (cuoi - 6) & VN(" dòng dữ liệu (dòng 7 đến dòng ") & cuoi & ")."
    If cuoi > 4270 Then
        sai = sai & vbCrLf & vbCrLf & VN("CHÚ Ý: dữ liệu vượt dòng 4270, sheet FORM chỉ đọc đến dòng 4270. Báo người phụ trách mở rộng FORM.")
    End If
    On Error Resume Next
    ngayFast = wsD.Range("A7").Value
    ngayGiao = ThisWorkbook.Names("NGAY_GIAO").RefersToRange.Value
    If IsDate(ngayFast) And IsDate(ngayGiao) Then
        If Int(CDbl(CDate(ngayFast))) <> Int(CDbl(CDate(ngayGiao))) Then
            sai = sai & vbCrLf & vbCrLf & VN("CHÚ Ý: ngày trong FAST (") & Format$(CDate(ngayFast), "dd/mm/yyyy") & _
                  VN(") khác ngày giao trên sheet Thành Phố (") & Format$(CDate(ngayGiao), "dd/mm/yyyy") & ")."
        End If
    End If
    On Error GoTo Loi
    HopThoai sai, vbInformation, VN("Hoàn tất")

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
        HopThoai VN("Nút này chỉ dùng ở sheet FAST."), vbExclamation, VN("Sai sheet")
        Exit Sub
    End If
    If ws.ProtectContents Then
        HopThoai VN("Sheet đang bị khóa bảo vệ. Hãy bỏ khóa rồi xóa lại."), vbExclamation, VN("Sheet bị khóa")
        Exit Sub
    End If
    dc = DongCuoiCoDuLieu(ws)
    If dc = 0 Then
        HopThoai VN("Sheet FAST đã trống."), vbInformation, VN("Xóa dữ liệu")
        Exit Sub
    End If
    If HopThoai(VN("XÓA toàn bộ dữ liệu và định dạng của sheet FAST (") & dc & VN(" dòng)?") & vbCrLf & vbCrLf & _
              VN("File sẽ được sao lưu tự động trước khi xóa."), vbYesNo + vbExclamation + vbDefaultButton2, VN("Xác nhận xóa")) <> vbYes Then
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
    HopThoai VN("Đã xóa sạch dữ liệu và khung kẻ của sheet FAST để chuẩn bị nạp lần sau."), vbInformation, VN("Hoàn tất")

Thoat:
    KhoiPhucTrangThai
    Exit Sub
Loi:
    BaoLoi "XoaSachToanBoNoidungVaDinhDang"
    Resume Thoat
End Sub
