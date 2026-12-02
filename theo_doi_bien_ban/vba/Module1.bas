Attribute VB_Name = "Module1"
Option Explicit
' ============================================================
' THEO DOI BIEN BAN - macro v1.3
' Ghi chu: chu Viet trong dau "..." duoc build.py doi sang VN("\uXXXX")
' de khong bi loi font khi nhung vao file. Comment viet khong dau.
' 3 nut tren sheet: NutLoc, NutBoLocSapXep, NutXoaHoanThanh
' ============================================================

Private Const HANG_TIEU_DE As Long = 7
Private Const HANG_DAU As Long = 8
Private Const HANG_CUOI As Long = 1007
Private Const COT_NGAY As Long = 2        ' B
Private Const COT_DAU_TT As Long = 5      ' E  (Dua ky)
Private Const COT_HOAN_THANH As Long = 9  ' I
Private Const COT_CUOI As Long = 10       ' J

Private mMatKhau As String
Private mCoMatKhau As Boolean

' bien dung chung (VBA bat buoc khai bao o DAU file, truoc moi Sub/Function)
Private mTuTraLoi As Boolean      ' chi dung khi kiem tra tu dong, luc dung that = False
Private mDapAn As Long
Private mDapAnChu As String
Private mNhatKy As String
Private mDaBaoForm As Boolean    ' chi nhac bat quyen 1 lan

' Hop thoai Unicode cua Windows (MsgBox cua VBA chi hien duoc chu theo bang ma Tay Au)
#If VBA7 Then
Private Declare PtrSafe Function MessageBoxW Lib "user32" (ByVal hWnd As LongPtr, ByVal lpText As LongPtr, ByVal lpCaption As LongPtr, ByVal uType As Long) As Long
#Else
Private Declare Function MessageBoxW Lib "user32" (ByVal hWnd As Long, ByVal lpText As Long, ByVal lpCaption As Long, ByVal uType As Long) As Long
#End If

' ---------- tien ich ----------
Private Function VN(ByVal s As String) As String
    Dim p As Long, r As String
    p = InStr(s, "\u")
    Do While p > 0
        r = r & Left$(s, p - 1) & ChrW(CLng("&H" & Mid$(s, p + 2, 4)))
        s = Mid$(s, p + 6)
        p = InStr(s, "\u")
    Loop
    VN = r & s
End Function

' ---------- hop thoai (boc de co the tu dong tra loi khi kiem tra) ----------
Private Function Hop(ByVal noiDung As String, Optional ByVal kieu As Long = 0, Optional ByVal tieuDe As String = "") As Long
    If mTuTraLoi Then
        mNhatKy = mNhatKy & "[" & tieuDe & "] " & noiDung & vbLf & "-----" & vbLf
        Hop = mDapAn
    Else
        Hop = MessageBoxW(Application.hWnd, StrPtr(noiDung), StrPtr(tieuDe), kieu)
    End If
End Function

Private Function Hoi(ByVal noiDung As String, ByVal tieuDe As String, Optional ByVal macDinh As String = "") As String
    If mTuTraLoi Then
        mNhatKy = mNhatKy & "[" & tieuDe & "] " & noiDung & vbLf & "-----" & vbLf
        Hoi = mDapAnChu
    Else
        Dim v As Variant
        v = Application.InputBox(noiDung, tieuDe, macDinh, Type:=2)
        If VarType(v) = vbBoolean Then
            Hoi = ""
        Else
            Hoi = CStr(v)
        End If
    End If
End Function

Private Function TenSheet() As String
    TenSheet = "Theo dõi biên bản"
End Function

Private Function LaySheet() As Worksheet
    Set LaySheet = ThisWorkbook.Worksheets(TenSheet())
End Function

Private Function TenCot(ws As Worksheet, ByVal c As Long) As String
    TenCot = Trim$(Replace(Replace(CStr(ws.Cells(HANG_TIEU_DE, c).Value), vbLf, " "), vbCr, " "))
End Function

Private Function CoSo(ByVal v As Variant) As Boolean
    CoSo = False
    If IsError(v) Then Exit Function
    If IsEmpty(v) Then Exit Function
    If Not IsNumeric(v) Then Exit Function
    If Len(CStr(v)) = 0 Then Exit Function
    CoSo = (CDbl(v) > 0)
End Function

Private Function CoDuLieu(ws As Worksheet, ByVal r As Long) As Boolean
    Dim c As Long
    CoDuLieu = False
    For c = COT_NGAY To COT_CUOI
        If Not IsError(ws.Cells(r, c).Value) Then
            If Len(CStr(ws.Cells(r, c).Value)) > 0 Then CoDuLieu = True: Exit Function
        End If
    Next c
End Function

Private Function DemDong(ws As Worksheet, ByVal chiHien As Boolean) As Long
    Dim r As Long, n As Long
    For r = HANG_DAU To HANG_CUOI
        If CoDuLieu(ws, r) Then
            If Not (chiHien And ws.Rows(r).Hidden) Then n = n + 1
        End If
    Next r
    DemDong = n
End Function

Private Sub GhiLog(ByVal noiDung As String)
    Dim f As Integer
    On Error Resume Next
    If Len(ThisWorkbook.Path) = 0 Then Exit Sub
    f = FreeFile
    Open ThisWorkbook.Path & Application.PathSeparator & "log.txt" For Append As #f
    Print #f, Format$(Now, "yyyy-mm-dd hh:nn:ss") & "  " & noiDung
    Close #f
End Sub

' ---------- khoa sheet ----------
Private Function MoKhoa(ws As Worksheet) As Boolean
    Dim i As Long, s As String
    MoKhoa = False
    If Not ws.ProtectContents Then MoKhoa = True: Exit Function
    If mCoMatKhau Then
        On Error Resume Next
        ws.Unprotect mMatKhau
        On Error GoTo 0
        If Not ws.ProtectContents Then MoKhoa = True: Exit Function
        mCoMatKhau = False
    End If
    On Error Resume Next
    ws.Unprotect ""
    On Error GoTo 0
    If Not ws.ProtectContents Then
        mMatKhau = "": mCoMatKhau = True: MoKhoa = True: Exit Function
    End If
    For i = 1 To 3
        s = Hoi("Gõ MẬT KHẨU sheet rồi bấm OK." & vbCrLf & "(Chỉ hỏi 1 lần mỗi khi mở file)", _
                "NHẬP MẬT KHẨU SHEET")
        If Len(s) = 0 Then Exit Function
        On Error Resume Next
        ws.Unprotect s
        On Error GoTo 0
        If Not ws.ProtectContents Then
            mMatKhau = s: mCoMatKhau = True: MoKhoa = True: Exit Function
        End If
        Hop "MẬT KHẨU CHƯA ĐÚNG (lần " & i & "/3)." & vbCrLf & "Gõ lại cho đúng.", _
               vbExclamation, "SAI MẬT KHẨU"
    Next i
End Function

Private Sub KhoaLai(ws As Worksheet)
    On Error Resume Next
    ws.Protect Password:=mMatKhau, DrawingObjects:=True, Contents:=True, Scenarios:=False, _
               AllowFormattingColumns:=True, AllowFormattingRows:=True, _
               AllowSorting:=True, AllowFiltering:=True
End Sub

' ---------- phan viec chinh (sheet phai dang MO KHOA) ----------
Public Sub BoLocCore(ws As Worksheet)
    ' ShowAllData bao loi neu khong co bo loc nao dang bat -> bo qua loi do
    On Error Resume Next
    ws.ShowAllData
    On Error GoTo 0
    ' chac an: hien lai moi dong du lieu
    ws.Rows(HANG_DAU & ":" & HANG_CUOI).Hidden = False
End Sub

Public Sub SapXepCore(ws As Worksheet)
    ws.Range(ws.Cells(HANG_DAU, COT_NGAY), ws.Cells(HANG_CUOI, COT_CUOI)).Sort _
        Key1:=ws.Cells(HANG_DAU, COT_NGAY), Order1:=xlAscending, Header:=xlNo
End Sub

' kieu 1..5 = cot tinh trang co so (1 Dua ky, 2 Chua Fast, 3 KH chua ky, 4 BB chua co chu ky, 5 Hoan Thanh) ; kieu 6 = chua hoan thanh
Public Sub LocCore(ws As Worksheet, ByVal kieu As Long)
    Dim rg As Range
    Set rg = ws.Range(ws.Cells(HANG_TIEU_DE, 1), ws.Cells(HANG_CUOI, COT_CUOI))
    BoLocCore ws
    If kieu = 6 Then
        rg.AutoFilter Field:=COT_HOAN_THANH, Criteria1:="=", Operator:=xlOr, Criteria2:="=0"
    Else
        rg.AutoFilter Field:=COT_DAU_TT + kieu - 1, Criteria1:=">0"
    End If
End Sub

' xoa du lieu cac dong Hoan Thanh (cot B:J). Tra ve so dong da xoa.
Public Function XoaHoanThanhCore(ws As Worksheet) As Long
    Dim r As Long, n As Long
    For r = HANG_DAU To HANG_CUOI
        If CoSo(ws.Cells(r, COT_HOAN_THANH).Value) Then
            ws.Range(ws.Cells(r, COT_NGAY), ws.Cells(r, COT_CUOI)).ClearContents
            n = n + 1
        End If
    Next r
    XoaHoanThanhCore = n
End Function

' ---------- sao luu truoc khi xoa ----------
Private Function TaoBanSao(ByRef tenFile As String) As Boolean
    Dim thuMuc As String, ten As String, goc As String, sep As String
    TaoBanSao = False
    On Error GoTo Loi
    If Len(ThisWorkbook.Path) = 0 Then Exit Function
    sep = Application.PathSeparator
    thuMuc = ThisWorkbook.Path & sep & "Sao_luu"
    If Len(Dir$(thuMuc, vbDirectory)) = 0 Then MkDir thuMuc
    goc = ThisWorkbook.Name
    If InStrRev(goc, ".") > 0 Then goc = Left$(goc, InStrRev(goc, ".") - 1)
    ten = goc & "_saoluu_" & Format$(Now, "yyyymmdd_hhnnss") & ".xlsm"
    ThisWorkbook.SaveCopyAs thuMuc & sep & ten
    If Len(Dir$(thuMuc & sep & ten)) = 0 Then Exit Function
    tenFile = "Sao_luu" & sep & ten
    TaoBanSao = True
    Exit Function
Loi:
    GhiLog "TaoBanSao loi " & Err.Number & ": " & Err.Description
    TaoBanSao = False
End Function

' ---------- FORM LOC (UserForm dung bang code) ----------
' Form chi tao 1 lan (can Excel cho phep "Trust access to the VBA project object model").
' Neu chua duoc phep: tam dung hop nhap so, khong loi.
Private Function MoForm() As Object
    On Error Resume Next
    Set MoForm = UserForms.Add("frmLoc")
    On Error GoTo 0
End Function

Private Sub BaoCanBatQuyen()
    If mDaBaoForm Then Exit Sub
    mDaBaoForm = True
    Hop "ĐỂ CÓ FORM LỌC ĐẸP, cần bật 1 lần trong Excel:" & vbCrLf & vbCrLf & _
        "File  >  Options  >  Trust Center  >  Trust Center Settings  >  Macro Settings" & vbCrLf & _
        "Tick:  Trust access to the VBA project object model  >  OK" & vbCrLf & vbCrLf & _
        "Lần này tạm dùng hộp nhập số.", vbInformation, "CHƯA TẠO ĐƯỢC FORM"
End Sub

Private Function TaoFormLoc() As Boolean
    Dim vbc As Object, d As Object, i As Long, t As String, daThem As Boolean
    TaoFormLoc = False
    On Error GoTo Loi
    Set vbc = ThisWorkbook.VBProject.VBComponents.Add(3)
    daThem = True
    vbc.Name = "frmLoc"
    Set d = vbc.Designer
    d.Controls.Add "Forms.Label.1", "lblNen", True
    d.Controls.Add "Forms.Label.1", "lblTieuDe", True
    d.Controls.Add "Forms.Label.1", "lblHuongDan", True
    For i = 1 To 6
        d.Controls.Add "Forms.OptionButton.1", "opt" & i, True
    Next i
    d.Controls.Add "Forms.CommandButton.1", "cmdLoc", True
    d.Controls.Add "Forms.CommandButton.1", "cmdHuy", True
    t = "Private Sub cmdLoc_Click()" & vbCrLf
    t = t & "    Dim i As Long" & vbCrLf
    t = t & "    For i = 1 To 6" & vbCrLf
    t = t & "        If Me.Controls(""opt"" & i).Value = True Then Me.Tag = CStr(i)" & vbCrLf
    t = t & "    Next i" & vbCrLf
    t = t & "    Me.Hide" & vbCrLf
    t = t & "End Sub" & vbCrLf & vbCrLf
    t = t & "Private Sub cmdHuy_Click()" & vbCrLf
    t = t & "    Me.Tag = """"" & vbCrLf
    t = t & "    Me.Hide" & vbCrLf
    t = t & "End Sub" & vbCrLf & vbCrLf
    t = t & "Private Sub UserForm_QueryClose(Cancel As Integer, CloseMode As Integer)" & vbCrLf
    t = t & "    If CloseMode = 0 Then" & vbCrLf
    t = t & "        Cancel = True" & vbCrLf
    t = t & "        Me.Tag = """"" & vbCrLf
    t = t & "        Me.Hide" & vbCrLf
    t = t & "    End If" & vbCrLf
    t = t & "End Sub" & vbCrLf
    vbc.CodeModule.AddFromString t
    TaoFormLoc = True
    Exit Function
Loi:
    GhiLog "TaoFormLoc loi " & Err.Number & ": " & Err.Description
    If daThem Then
        On Error Resume Next
        ThisWorkbook.VBProject.VBComponents.Remove vbc
    End If
    TaoFormLoc = False
End Function

' dat vi tri, chu, mau luc hien form (chay luc nao cung duoc, khong can quyen dac biet)
Private Sub DatGiaoDienLoc(f As Object, ws As Worksheet)
    Dim i As Long, dw As Single, dh As Single, ten As String
    On Error Resume Next
    dw = f.Width - f.InsideWidth
    dh = f.Height - f.InsideHeight
    f.Caption = "LỌC DỮ LIỆU"
    f.BackColor = RGB(255, 255, 255)
    f.Width = 380 + dw
    f.Height = 376 + dh
    f.StartUpPosition = 1
    With f.Controls("lblNen")
        .Left = 0: .Top = 0: .Width = 380: .Height = 58
        .BackStyle = 1: .BackColor = RGB(31, 56, 100): .Caption = ""
    End With
    With f.Controls("lblTieuDe")
        .Left = 0: .Top = 12: .Width = 380: .Height = 34
        .BackStyle = 0: .ForeColor = RGB(255, 255, 255): .TextAlign = 2
        .Font.Name = "Times New Roman": .Font.Size = 22: .Font.Bold = True
        .Caption = "LỌC DỮ LIỆU"
    End With
    With f.Controls("lblHuongDan")
        .Left = 20: .Top = 68: .Width = 340: .Height = 24
        .BackStyle = 0: .ForeColor = RGB(89, 89, 89)
        .Font.Name = "Times New Roman": .Font.Size = 14: .Font.Italic = True
        .Caption = "Chọn 1 cách lọc, rồi bấm nút LỌC"
    End With
    For i = 1 To 6
        With f.Controls("opt" & i)
            .Left = 28: .Top = 98 + (i - 1) * 34: .Width = 330: .Height = 28
            .BackStyle = 0: .BackColor = RGB(255, 255, 255): .ForeColor = RGB(0, 0, 0)
            .Font.Name = "Times New Roman": .Font.Size = 15
            If i = 6 Then
                .Caption = "CHƯA HOÀN THÀNH  (việc còn phải xử lý)"
                .Font.Bold = True
                .Value = False
            Else
                .Caption = TenCot(ws, COT_DAU_TT + i - 1)
                .Value = (i = 1)
            End If
        End With
    Next i
    With f.Controls("cmdLoc")
        .Left = 20: .Top = 314: .Width = 165: .Height = 44
        .BackColor = RGB(31, 111, 178): .ForeColor = RGB(255, 255, 255)
        .Font.Name = "Times New Roman": .Font.Size = 16: .Font.Bold = True
        .Caption = "LỌC": .Default = True
    End With
    With f.Controls("cmdHuy")
        .Left = 195: .Top = 314: .Width = 165: .Height = 44
        .BackColor = RGB(108, 117, 125): .ForeColor = RGB(255, 255, 255)
        .Font.Name = "Times New Roman": .Font.Size = 16: .Font.Bold = True
        .Caption = "HỦY": .Cancel = True
    End With
End Sub

' hien Form. Tra ve True neu form hien duoc (kq = "1".."6" hoac "" khi huy)
Private Function DungForm(ws As Worksheet, ByRef kq As String) As Boolean
    Dim f As Object
    DungForm = False
    Set f = MoForm()
    If f Is Nothing Then
        If Not TaoFormLoc() Then
            BaoCanBatQuyen
            Exit Function
        End If
        Set f = MoForm()
        If f Is Nothing Then
            BaoCanBatQuyen
            Exit Function
        End If
    End If
    DatGiaoDienLoc f, ws
    f.Tag = ""
    f.Show
    kq = CStr(f.Tag)
    Unload f
    DungForm = True
End Function

' hoi cach loc: uu tien Form, khong duoc thi dung hop nhap so
Private Function HoiLoc(ws As Worksheet) As String
    Dim kq As String, t As String, c As Long
    If Not mTuTraLoi Then
        If DungForm(ws, kq) Then HoiLoc = kq: Exit Function
    End If
    t = "Gõ 1 con số rồi bấm OK:" & vbCrLf
    For c = COT_DAU_TT To COT_HOAN_THANH
        t = t & (c - COT_DAU_TT + 1) & " = " & TenCot(ws, c) & vbCrLf
    Next c
    t = t & "6 = CHƯA HOÀN THÀNH" & vbCrLf
    HoiLoc = Hoi(t, "LỌC DỮ LIỆU", "1")
End Function

' ============================================================
' 3 NUT TREN SHEET
' ============================================================
Public Sub NutLoc()
    Dim ws As Worksheet, s As String, k As Long, t As String, ten As String
    Dim daMo As Boolean, coKhoa As Boolean, n As Long, c As Long
    On Error GoTo Loi
    Set ws = LaySheet()
    s = HoiLoc(ws)
    If Len(Trim$(s)) = 0 Then Exit Sub
    If Not IsNumeric(s) Then
        Hop "Chỉ được gõ số từ 1 đến 6.", vbExclamation, "GÕ SAI"
        Exit Sub
    End If
    k = CLng(s)
    If k < 1 Or k > 6 Then
        Hop "Chỉ được gõ số từ 1 đến 6.", vbExclamation, "GÕ SAI"
        Exit Sub
    End If
    coKhoa = ws.ProtectContents
    If Not MoKhoa(ws) Then Exit Sub
    daMo = True
    Application.ScreenUpdating = False
    LocCore ws, k
    n = DemDong(ws, True)
    If k = 6 Then
        ten = "CHƯA HOÀN THÀNH"
    Else
        ten = TenCot(ws, COT_DAU_TT + k - 1)
    End If
    Application.ScreenUpdating = True
    Hop "ĐÃ LỌC:  " & ten & vbCrLf & vbCrLf & "Đang hiện " & n & " dòng." & vbCrLf & vbCrLf & _
           "Muốn xem lại tất cả: bấm nút BỎ LỌC & SẮP XẾP.", vbInformation, "LỌC XONG"
Xong:
    Application.ScreenUpdating = True
    If daMo And coKhoa Then KhoaLai ws
    Exit Sub
Loi:
    GhiLog "NutLoc loi " & Err.Number & ": " & Err.Description
    Hop "CÓ LỖI khi lọc." & vbCrLf & Err.Description & vbCrLf & vbCrLf & "Đã ghi vào file log.txt", _
           vbCritical, "LỖI"
    Resume Xong
End Sub

Public Sub NutBoLocSapXep()
    Dim ws As Worksheet, daMo As Boolean, coKhoa As Boolean, t As String
    On Error GoTo Loi
    Set ws = LaySheet()
    t = "SẮP LÀM 2 VIỆC:" & vbCrLf & vbCrLf
    t = t & "     1)  Bỏ hết lựa chọn lọc ở các cột (hiện lại tất cả các dòng)" & vbCrLf
    t = t & "     2)  Xếp lại thứ tự theo NGÀY, từ cũ đến mới" & vbCrLf & vbCrLf
    t = t & "SỐ LIỆU KHÔNG BỊ XÓA." & vbCrLf & vbCrLf
    t = t & "Bấm  Yes  =  LÀM NGAY" & vbCrLf & "Bấm  No   =  HỦY, không đổi gì"
    If Hop(t, vbYesNo + vbQuestion + vbDefaultButton2, "XÁC NHẬN - BỎ LỌC & SẮP XẾP") <> vbYes Then Exit Sub
    coKhoa = ws.ProtectContents
    If Not MoKhoa(ws) Then Exit Sub
    daMo = True
    Application.ScreenUpdating = False
    BoLocCore ws
    SapXepCore ws
    Application.ScreenUpdating = True
    Hop "XONG." & vbCrLf & vbCrLf & "Đã bỏ lọc và xếp lại theo ngày." & vbCrLf & _
           "Đang có " & DemDong(ws, False) & " dòng.", vbInformation, "HOÀN TẤT"
Xong:
    Application.ScreenUpdating = True
    If daMo And coKhoa Then KhoaLai ws
    Exit Sub
Loi:
    GhiLog "NutBoLocSapXep loi " & Err.Number & ": " & Err.Description
    Hop "CÓ LỖI khi sắp xếp." & vbCrLf & Err.Description & vbCrLf & vbCrLf & "Đã ghi vào file log.txt", _
           vbCritical, "LỖI"
    Resume Xong
End Sub

Public Sub NutXoaHoanThanh()
    Dim ws As Worksheet, daMo As Boolean, coKhoa As Boolean, t As String
    Dim r As Long, n As Long, dem As Long, tenBanSao As String, daXoa As Long
    Dim dong As String
    On Error GoTo Loi
    Set ws = LaySheet()
    ' dem va liet ke cac dong Hoan Thanh (khong doi gi o buoc nay)
    For r = HANG_DAU To HANG_CUOI
        If CoSo(ws.Cells(r, COT_HOAN_THANH).Value) Then
            n = n + 1
            If n <= 8 Then
                dong = n & ")  "
                If IsDate(ws.Cells(r, COT_NGAY).Value) Then dong = dong & Format$(ws.Cells(r, COT_NGAY).Value, "dd/mm") & "  |  "
                dong = dong & ws.Cells(r, COT_NGAY + 1).Value & "  |  " & ws.Cells(r, COT_NGAY + 2).Value
                t = t & "     " & Left$(dong, 55) & vbCrLf
            End If
        End If
    Next r
    If n = 0 Then
        Hop "KHÔNG CÓ DÒNG NÀO HOÀN THÀNH." & vbCrLf & vbCrLf & _
               "(Cột " & TenCot(ws, COT_HOAN_THANH) & " chưa có số nào.)", vbInformation, "KHÔNG CÓ GÌ ĐỂ XÓA"
        Exit Sub
    End If
    If n > 8 Then t = t & "     ... và " & (n - 8) & " dòng nữa" & vbCrLf
    t = "SẼ XÓA " & n & " DÒNG ĐÃ HOÀN THÀNH:" & vbCrLf & vbCrLf & t & vbCrLf
    t = t & "Dữ liệu các dòng này sẽ MẤT khỏi bảng." & vbCrLf
    t = t & "Các dòng còn lại dồn lên cho liền nhau." & vbCrLf
    t = t & "Trước khi xóa, máy tự lưu 1 bản sao lưu file." & vbCrLf & vbCrLf
    t = t & "Bấm  Yes  =  XÓA" & vbCrLf & "Bấm  No   =  HỦY, không xóa gì"
    If Hop(t, vbYesNo + vbExclamation + vbDefaultButton2, "XÁC NHẬN XÓA DÒNG HOÀN THÀNH") <> vbYes Then Exit Sub
    If Not TaoBanSao(tenBanSao) Then
        Hop "KHÔNG LƯU ĐƯỢC BẢN SAO LƯU." & vbCrLf & vbCrLf & "ĐÃ HỦY - CHƯA XÓA GÌ." & vbCrLf & _
               "(File phải được lưu ở 1 thư mục trước.)", vbCritical, "KHÔNG XÓA"
        Exit Sub
    End If
    coKhoa = ws.ProtectContents
    If Not MoKhoa(ws) Then Exit Sub
    daMo = True
    Application.ScreenUpdating = False
    BoLocCore ws
    daXoa = XoaHoanThanhCore(ws)
    SapXepCore ws
    Application.ScreenUpdating = True
    Hop "ĐÃ XÓA " & daXoa & " DÒNG HOÀN THÀNH." & vbCrLf & vbCrLf & _
           "Còn lại " & DemDong(ws, False) & " dòng đang xử lý." & vbCrLf & vbCrLf & _
           "Bản sao lưu:" & vbCrLf & tenBanSao, vbInformation, "XÓA XONG"
Xong:
    Application.ScreenUpdating = True
    If daMo And coKhoa Then KhoaLai ws
    Exit Sub
Loi:
    GhiLog "NutXoaHoanThanh loi " & Err.Number & ": " & Err.Description
    Hop "CÓ LỖI khi xóa." & vbCrLf & Err.Description & vbCrLf & vbCrLf & _
           "Đã ghi vào file log.txt." & vbCrLf & "Kiểm tra lại bảng, có bản sao lưu trong thư mục Sao_luu.", _
           vbCritical, "LỖI"
    Resume Xong
End Sub
