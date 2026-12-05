' ===== Module5 - v1.3 =====
' v1.3: mat khau tots; file moi xoa HET nut macro, an form Giay Nguon
' v1.2: nut vua bam chi AN di (khong xoa ngay) -> chua loi "not enough memory" khi dong file mau
' Nut "BAM VAO TAO FILE" -> hien bang chon loai hang (5 nut + Huy)
' Chon xong -> ghi ngay J1, tao file moi, xoa nut trong file moi, chuyen qua file moi (giu nguyen nhu v1.0)
' Nguon viet tieng Viet UTF-8; cong cu build tu doi chu co dau thanh ChrW().

#If VBA7 Then
    Private Declare PtrSafe Function MessageBoxW Lib "user32" (ByVal hWnd As LongPtr, ByVal lpText As LongPtr, ByVal lpCaption As LongPtr, ByVal uType As Long) As Long
#Else
    Private Declare Function MessageBoxW Lib "user32" (ByVal hWnd As Long, ByVal lpText As Long, ByVal lpCaption As Long, ByVal uType As Long) As Long
#End If

Private Const MK_SHEET As String = "tots"
Private Const TEN_BANG As String = "pnlChonLoai"

' ---------- Nut chinh (giu nguyen ten de nut cu van chay) ----------
Sub NapNgayHienTai()
    HienBangChon
End Sub

' ---------- Cac nut tren bang chon ----------
Public Sub ChonLoai1()
    ChayTaoFile "Heo Khúc Nóng"
End Sub

Public Sub ChonLoai2()
    ChayTaoFile "Heo Khúc Mát"
End Sub

Public Sub ChonLoai3()
    ChayTaoFile "Heo Nguyên Nóng"
End Sub

Public Sub ChonLoai4()
    ChayTaoFile "Heo Nguyên Mát"
End Sub

Public Sub ChonLoaiKhac()
    Dim KetQua As Variant
    Dim TenLoai As String

    ' Application.InputBox nhan duoc tieng Viet co dau (InputBox thuong thi khong)
    KetQua = Application.InputBox("Nhập tên loại hàng (ví dụ: Heo Đùi Nóng):", "Loại hàng khác", "", Type:=2)
    If VarType(KetQua) = vbBoolean Then Exit Sub   ' bam Cancel -> giu bang chon

    TenLoai = LamSachTen(CStr(KetQua))
    If Len(TenLoai) = 0 Then
        HopThongBao "Chưa nhập tên loại hàng. Vui lòng chọn lại.", "Thiếu tên", 48
        Exit Sub
    End If

    ChayTaoFile TenLoai
End Sub

Public Sub HuyChon()
    AnBangChon
End Sub

' ---------- Ve bang chon ----------
Private Sub HienBangChon()
    Dim ws As Worksheet
    Dim vr As Range
    Dim L As Double, T As Double, W As Double, H As Double
    Dim y As Double, bW As Double, bH As Double, gap As Double, pad As Double
    Dim s As Shape

    Set ws = ThisWorkbook.Worksheets(1)
    If Not (ActiveSheet Is ws) Then ws.Activate

    Application.ScreenUpdating = False
    XoaBangChon

    W = 430: H = 400
    pad = 18: gap = 14
    bW = (W - pad * 2 - gap) / 2
    bH = 70

    Set vr = ActiveWindow.VisibleRange
    L = vr.Left + (vr.Width - W) / 2
    If L < vr.Left + 4 Then L = vr.Left + 4
    T = vr.Top + 24

    ws.Unprotect Password:=MK_SHEET

    ' Nen trang co bong
    Set s = ws.Shapes.AddShape(5, L, T, W, H)      ' 5 = hinh chu nhat bo goc
    s.Name = TEN_BANG & "_Nen"
    s.Adjustments.Item(1) = 0.04
    s.Fill.ForeColor.RGB = RGB(255, 255, 255)
    s.Line.ForeColor.RGB = RGB(31, 78, 121)
    s.Line.Weight = 2
    s.Shadow.Visible = True
    s.OnAction = ""

    ' Thanh tieu de
    TaoNut ws, "TieuDe", "CHỌN LOẠI HÀNG", L, T, W, 52, RGB(31, 78, 121), RGB(255, 255, 255), "", 20, 1
    TaoNut ws, "GoiY", "Bấm 1 nút để tạo file mới", L, T + 56, W, 26, RGB(255, 255, 255), RGB(96, 96, 96), "", 12, 1

    y = T + 92
    ' Cot trai: hang Nong (mau am) - Cot phai: hang Mat (mau lanh)
    TaoNut ws, "N1", "HEO KHÚC" & vbCr & "NÓNG", L + pad, y, bW, bH, RGB(230, 81, 0), RGB(255, 255, 255), "ChonLoai1", 17, 5
    TaoNut ws, "N2", "HEO KHÚC" & vbCr & "MÁT", L + pad + bW + gap, y, bW, bH, RGB(2, 119, 189), RGB(255, 255, 255), "ChonLoai2", 17, 5
    y = y + bH + gap
    TaoNut ws, "N3", "HEO NGUYÊN" & vbCr & "NÓNG", L + pad, y, bW, bH, RGB(198, 40, 40), RGB(255, 255, 255), "ChonLoai3", 17, 5
    TaoNut ws, "N4", "HEO NGUYÊN" & vbCr & "MÁT", L + pad + bW + gap, y, bW, bH, RGB(0, 131, 143), RGB(255, 255, 255), "ChonLoai4", 17, 5
    y = y + bH + gap
    TaoNut ws, "N5", "KHÁC (tự nhập tên)", L + pad, y, W - pad * 2, 56, RGB(46, 125, 50), RGB(255, 255, 255), "ChonLoaiKhac", 17, 5
    y = y + 56 + gap
    TaoNut ws, "Huy", "HỦY", L + pad, y, W - pad * 2, 42, RGB(224, 224, 224), RGB(66, 66, 66), "HuyChon", 14, 5

    ' Co lai chieu cao nen cho vua
    ws.Shapes(TEN_BANG & "_Nen").Height = (y + 42 + pad) - T

    ws.Protect Password:=MK_SHEET
    Application.ScreenUpdating = True
End Sub

Private Sub TaoNut(ws As Worksheet, ByVal Ma As String, ByVal Chu As String, _
                   ByVal L As Double, ByVal T As Double, ByVal W As Double, ByVal H As Double, _
                   ByVal MauNen As Long, ByVal MauChu As Long, ByVal TenMacro As String, _
                   ByVal CoChu As Single, ByVal KieuHinh As Long)
    Dim s As Shape
    Set s = ws.Shapes.AddShape(KieuHinh, L, T, W, H)   ' 1 = chu nhat, 5 = bo goc
    s.Name = TEN_BANG & "_" & Ma
    s.Fill.ForeColor.RGB = MauNen
    s.Line.Visible = False
    With s.TextFrame2
        .VerticalAnchor = 3                 ' giua theo chieu doc
        .WordWrap = True
        .MarginLeft = 4: .MarginRight = 4
        With .TextRange
            .Text = Chu
            .Font.Name = "Arial"
            .Font.Size = CoChu
            .Font.Bold = True
            .Font.Fill.ForeColor.RGB = MauChu
            .ParagraphFormat.Alignment = 2  ' canh giua
        End With
    End With
    If Len(TenMacro) > 0 Then
        s.OnAction = "'" & Replace(ThisWorkbook.Name, "'", "''") & "'!Module5." & TenMacro
    Else
        s.OnAction = ""
    End If
End Sub

Private Sub XoaBangChon()
    Dim ws As Worksheet
    Dim i As Long
    Dim DaMoKhoa As Boolean

    Set ws = ThisWorkbook.Worksheets(1)
    For i = ws.Shapes.Count To 1 Step -1
        If Left$(ws.Shapes(i).Name, Len(TEN_BANG)) = TEN_BANG Then
            If Not DaMoKhoa Then
                ws.Unprotect Password:=MK_SHEET
                DaMoKhoa = True
            End If
            ws.Shapes(i).Delete
        End If
    Next i
    If DaMoKhoa Then ws.Protect Password:=MK_SHEET
End Sub

' An bang chon (dung khi vua bam 1 nut tren bang: khong duoc xoa chinh nut dang chay macro)
Private Sub AnBangChon()
    Dim ws As Worksheet
    Dim i As Long
    Dim DaMoKhoa As Boolean

    Set ws = ThisWorkbook.Worksheets(1)
    For i = 1 To ws.Shapes.Count
        If Left$(ws.Shapes(i).Name, Len(TEN_BANG)) = TEN_BANG Then
            If Not DaMoKhoa Then
                ws.Unprotect Password:=MK_SHEET
                DaMoKhoa = True
            End If
            ws.Shapes(i).Visible = False
        End If
    Next i
    If DaMoKhoa Then ws.Protect Password:=MK_SHEET
End Sub

' Bo ky tu khong dung duoc trong ten file, bo khoang trang thua, toi da 60 ky tu
Private Function LamSachTen(ByVal s As String) As String
    Dim KyTuCam As Variant
    Dim i As Long
    KyTuCam = Array("\", "/", ":", "*", "?", """", "<", ">", "|", vbTab, vbCr, vbLf)
    For i = LBound(KyTuCam) To UBound(KyTuCam)
        s = Replace(s, KyTuCam(i), " ")
    Next i
    s = Trim$(s)
    Do While InStr(s, "  ") > 0
        s = Replace(s, "  ", " ")
    Loop
    Do While Right$(s, 1) = "."
        s = Left$(s, Len(s) - 1)
    Loop
    If Len(s) > 60 Then s = Trim$(Left$(s, 60))
    LamSachTen = s
End Function

' Hop thong bao hien dung tieng Viet. Kieu: 16 loi, 32 hoi, 48 canh bao, 64 thong tin; +4 Yes/No
Private Function HopThongBao(ByVal NoiDung As String, ByVal TieuDe As String, ByVal Kieu As Long) As Long
    HopThongBao = MessageBoxW(Application.hWnd, StrPtr(NoiDung), StrPtr(TieuDe), Kieu)
End Function

' ---------- Tao file (giu nguyen cac buoc cua v1.0) ----------
Private Sub ChayTaoFile(ByVal TenLoai As String)
    Dim NgayDem As Date
    Dim NgayRang As Date
    Dim ChuoiKetQua As String
    Dim TenFileMoi As String
    Dim DuongDanMoi As String
    Dim Answer As Long
    Dim FSO As Object
    Dim WbMoi As Workbook
    Dim Shp As Object
    Dim i As Long
    Dim TenHinh As String, MacroHinh As String

    ' An bang chon (khong xoa nut dang bam). File moi se xoa bang o Buoc 6.
    AnBangChon
    ' An form Giay Nguon de file moi chi con phieu
    Module6.AnForm

    Set FSO = CreateObject("Scripting.FileSystemObject")

    ' --- Buoc 2: Nap ngay vao J1 ---
    NgayDem = Date
    NgayRang = NgayDem + 1

    ChuoiKetQua = "Đêm " & Format(NgayDem, "dd") & "   " & _
                  "Rạng " & Format(NgayRang, "dd") & " " & _
                  "Tháng " & Format(NgayRang, "mm") & " " & _
                  "năm " & Format(NgayRang, "yyyy")

    ThisWorkbook.Worksheets(1).Unprotect Password:=MK_SHEET
    ThisWorkbook.Worksheets(1).Range("J1").Value = ChuoiKetQua
    ThisWorkbook.Worksheets(1).Protect Password:=MK_SHEET

    ' --- Buoc 3: Ten file moi "Dem dd Rang dd Thang mm Nam yyyy - <Loai>.xlsm" ---
    TenFileMoi = "Đêm " & Format(NgayDem, "dd") & " Rạng " & Format(NgayRang, "dd") & _
                 " Tháng " & Format(NgayRang, "mm") & " Năm " & Format(NgayRang, "yyyy") & _
                 " - " & TenLoai & ".xlsm"
    DuongDanMoi = ThisWorkbook.Path & Application.PathSeparator & TenFileMoi

    ' --- Buoc 4: Trung ten thi hoi ghi de ---
    If FSO.FileExists(DuongDanMoi) Then
        Answer = HopThongBao("File """ & TenFileMoi & """ đã tồn tại trong thư mục." & vbCrLf & vbCrLf & _
                             "Bạn có muốn ghi đè lên file đó không?", "Trùng Tên File", 32 + 4 + 256)
        If Answer <> 6 Then
            HopThongBao "Đã hủy tạo file mới.", "Đã hủy", 64
            Exit Sub
        End If
        FSO.DeleteFile DuongDanMoi, True
    End If

    ' --- Buoc 5: Nhan ban file hien tai ra file moi ---
    On Error Resume Next
    ThisWorkbook.SaveCopyAs DuongDanMoi
    If Err.Number <> 0 Then
        HopThongBao "Không tạo được file mới. Kiểm tra lại đường dẫn / quyền ghi vào thư mục:" & vbCrLf & _
                    DuongDanMoi & vbCrLf & vbCrLf & "(" & Err.Number & ": " & Err.Description & ")", _
                    "Lỗi Khi Lưu File", 16
        On Error GoTo 0
        Exit Sub
    End If
    On Error GoTo 0

    ' --- Buoc 6: Mo file moi, xoa het nut macro + bang chon, luu lai ---
    Application.EnableEvents = False
    Application.DisplayAlerts = False
    On Error Resume Next
    Set WbMoi = Workbooks.Open(DuongDanMoi)
    If Not WbMoi Is Nothing Then
        WbMoi.Worksheets(1).Unprotect Password:=MK_SHEET
        For i = WbMoi.Worksheets(1).Shapes.Count To 1 Step -1
            Set Shp = WbMoi.Worksheets(1).Shapes(i)
            TenHinh = "": MacroHinh = ""
            TenHinh = Shp.Name
            MacroHinh = Shp.OnAction
            ' File moi: khong con nut macro nao (chi nap so lieu phieu)
            If Len(MacroHinh) > 0 Or Left$(TenHinh, Len(TEN_BANG)) = TEN_BANG Then
                Shp.Delete
            End If
        Next i
        WbMoi.Worksheets(1).Protect Password:=MK_SHEET
        WbMoi.Save
    End If
    On Error GoTo 0
    Application.DisplayAlerts = True
    Application.EnableEvents = True

    ' --- Buoc 7: Chuyen qua file moi, dong file mau goc ---
    If WbMoi Is Nothing Then
        HopThongBao "Đã tạo file mới nhưng không mở được để chuyển qua. Vui lòng tự mở file:" & vbCrLf & _
                    DuongDanMoi, "Lỗi Khi Mở File Mới", 48
        Exit Sub
    End If
    WbMoi.Activate
    HopThongBao "Đã tạo file mới thành công:" & vbCrLf & TenFileMoi, "Hoàn Tất", 64
    ThisWorkbook.Close SaveChanges:=False
End Sub
