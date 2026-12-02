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
Private Const HANG_CUOI As Long = 1007    ' gia tri du phong, xem CuoiBang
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

' hang cuoi cua bang = hang cuoi cua vung bo loc (A7:J...). Tu dong dung khi Thi xoa/chen dong.
' Neu khong co bo loc: lay theo UsedRange; cuoi cung moi dung HANG_CUOI.
Private Function CuoiBang(ws As Worksheet) As Long
    Dim rg As Range, r As Long
    On Error Resume Next
    Set rg = ws.AutoFilter.Range
    If Not rg Is Nothing Then r = rg.Row + rg.Rows.Count - 1
    If r < HANG_DAU Then r = ws.UsedRange.Row + ws.UsedRange.Rows.Count - 1
    On Error GoTo 0
    If r < HANG_DAU Then r = HANG_CUOI
    CuoiBang = r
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
    For r = HANG_DAU To CuoiBang(ws)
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
    ws.Rows(HANG_DAU & ":" & CuoiBang(ws)).Hidden = False
End Sub

Public Sub SapXepCore(ws As Worksheet)
    ws.Range(ws.Cells(HANG_DAU, COT_NGAY), ws.Cells(CuoiBang(ws), COT_CUOI)).Sort _
        Key1:=ws.Cells(HANG_DAU, COT_NGAY), Order1:=xlAscending, Header:=xlNo
End Sub

' kieu 1..5 = cot tinh trang co so (1 Dua ky, 2 Chua Fast, 3 KH chua ky, 4 BB chua co chu ky, 5 Hoan Thanh) ; kieu 6 = chua hoan thanh
Public Sub LocCore(ws As Worksheet, ByVal kieu As Long)
    Dim rg As Range
    Set rg = ws.Range(ws.Cells(HANG_TIEU_DE, 1), ws.Cells(CuoiBang(ws), COT_CUOI))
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
    For r = HANG_DAU To CuoiBang(ws)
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
Private Function MoForm(ByVal ten As String) As Object
    On Error Resume Next
    Set MoForm = UserForms.Add(ten)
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

' tao 1 UserForm bang code. dsCtl: "L:ten,O:ten,B:ten,K:ten,T:ten"
' (L nhan, O o chon, B nut, K o tick, T danh sach). ma: ma lenh cua form.
Private Function TaoFormChung(ByVal tenForm As String, ByVal dsCtl As String, ByVal ma As String) As Boolean
    Dim vbc As Object, d As Object, daThem As Boolean
    Dim mang() As String, kv() As String, i As Long, progId As String
    TaoFormChung = False
    On Error GoTo Loi
    Set vbc = ThisWorkbook.VBProject.VBComponents.Add(3)
    daThem = True
    vbc.Name = tenForm
    Set d = vbc.Designer
    mang = Split(dsCtl, ",")
    For i = LBound(mang) To UBound(mang)
        kv = Split(mang(i), ":")
        Select Case kv(0)
            Case "L": progId = "Forms.Label.1"
            Case "O": progId = "Forms.OptionButton.1"
            Case "B": progId = "Forms.CommandButton.1"
            Case "K": progId = "Forms.CheckBox.1"
            Case "T": progId = "Forms.ListBox.1"
        End Select
        d.Controls.Add progId, kv(1), True
    Next i
    vbc.CodeModule.AddFromString ma
    TaoFormChung = True
    Exit Function
Loi:
    GhiLog "TaoFormChung(" & tenForm & ") loi " & Err.Number & ": " & Err.Description
    If daThem Then
        On Error Resume Next
        ThisWorkbook.VBProject.VBComponents.Remove vbc
    End If
    TaoFormChung = False
End Function

Private Function TaoFormLoc() As Boolean
    Dim t As String, ds As String, i As Long
    ds = "L:lblNen,L:lblTieuDe,L:lblHuongDan"
    For i = 1 To 6
        ds = ds & ",O:opt" & i
    Next i
    ds = ds & ",B:cmdLoc,B:cmdHuy"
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
    TaoFormLoc = TaoFormChung("frmLoc", ds, t)
End Function

Private Function TaoFormXoa() As Boolean
    Dim t As String, ds As String, i As Long
    ds = "L:lblNen,L:lblTieuDe,L:lblCanhBao"
    For i = 1 To 5
        ds = ds & ",L:lblC" & i
    Next i
    ds = ds & ",T:lstDong,L:lblLuuY,K:chkOK,B:cmdXoa,B:cmdHuy"
    t = "Private Sub chkOK_Click()" & vbCrLf
    t = t & "    cmdXoa.Enabled = (chkOK.Value = True)" & vbCrLf
    t = t & "End Sub" & vbCrLf & vbCrLf
    t = t & "Private Sub cmdXoa_Click()" & vbCrLf
    t = t & "    If chkOK.Value = True Then Me.Tag = ""XOA"" Else Me.Tag = """"" & vbCrLf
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
    TaoFormXoa = TaoFormChung("frmXoa", ds, t)
End Function

' dat vi tri, chu, mau luc hien form (chay luc nao cung duoc, khong can quyen dac biet)
Private Sub DatGiaoDienLoc(f As Object, ws As Worksheet)
    Dim i As Long, dw As Single, dh As Single
    On Error Resume Next
    dw = f.Width - f.InsideWidth
    dh = f.Height - f.InsideHeight
    f.Caption = "LỌC DỮ LIỆU"
    f.BackColor = RGB(255, 255, 255)
    f.Width = 520 + dw
    f.Height = 296 + dh
    f.StartUpPosition = 1
    With f.Controls("lblNen")
        .Left = 0: .Top = 0: .Width = 520: .Height = 38
        .BackStyle = 1: .BackColor = RGB(31, 56, 100): .Caption = ""
    End With
    With f.Controls("lblTieuDe")
        .Left = 0: .Top = 7: .Width = 520: .Height = 26
        .BackStyle = 0: .ForeColor = RGB(255, 255, 255): .TextAlign = 2
        .Font.Name = "Times New Roman": .Font.Size = 16: .Font.Bold = True
        .Caption = "LỌC DỮ LIỆU"
    End With
    With f.Controls("lblHuongDan")
        .Left = 16: .Top = 48: .Width = 330: .Height = 22
        .BackStyle = 0: .ForeColor = RGB(89, 89, 89)
        .Font.Name = "Times New Roman": .Font.Size = 14: .Font.Italic = True
        .Caption = "Chọn 1 cách lọc, rồi bấm nút LỌC"
    End With
    For i = 1 To 6
        With f.Controls("opt" & i)
            .Left = 20: .Top = 78 + (i - 1) * 34: .Width = 330: .Height = 28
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
        .Left = 364: .Top = 78: .Width = 140: .Height = 56
        .BackColor = RGB(31, 111, 178): .ForeColor = RGB(255, 255, 255)
        .Font.Name = "Times New Roman": .Font.Size = 16: .Font.Bold = True
        .Caption = "LỌC": .Default = True
    End With
    With f.Controls("cmdHuy")
        .Left = 364: .Top = 146: .Width = 140: .Height = 56
        .BackColor = RGB(108, 117, 125): .ForeColor = RGB(255, 255, 255)
        .Font.Name = "Times New Roman": .Font.Size = 16: .Font.Bold = True
        .Caption = "HỦY": .Cancel = True
    End With
End Sub

' hien Form. Tra ve True neu form hien duoc (kq = "1".."6" hoac "" khi huy)
Private Function DungForm(ws As Worksheet, ByRef kq As String) As Boolean
    Dim f As Object
    DungForm = False
    Set f = MoForm("frmLoc")
    If f Is Nothing Then
        If Not TaoFormLoc() Then
            BaoCanBatQuyen
            Exit Function
        End If
        Set f = MoForm("frmLoc")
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

' dat giao dien form xoa (vi tri, chu, mau, do du lieu vao danh sach)
Private Sub DatGiaoDienXoa(f As Object, ws As Worksheet, ByVal dsHang As Collection)
    Dim i As Long, k As Long, r As Long, dw As Single, dh As Single, x As Single
    Dim rong As Variant, tieuDeCot As Variant
    On Error Resume Next
    dw = f.Width - f.InsideWidth
    dh = f.Height - f.InsideHeight
    f.Caption = "XÁC NHẬN XÓA DÒNG HOÀN THÀNH"
    f.BackColor = RGB(255, 255, 255)
    f.Width = 818 + dw
    f.Height = 430 + dh
    f.StartUpPosition = 1
    With f.Controls("lblNen")
        .Left = 0: .Top = 0: .Width = 818: .Height = 38
        .BackStyle = 1: .BackColor = RGB(192, 57, 43): .Caption = ""
    End With
    With f.Controls("lblTieuDe")
        .Left = 0: .Top = 7: .Width = 818: .Height = 26
        .BackStyle = 0: .ForeColor = RGB(255, 255, 255): .TextAlign = 2
        .Font.Name = "Times New Roman": .Font.Size = 16: .Font.Bold = True
        .Caption = "XÓA DÒNG HOÀN THÀNH"
    End With
    With f.Controls("lblCanhBao")
        .Left = 16: .Top = 46: .Width = 636: .Height = 22
        .BackStyle = 0: .ForeColor = RGB(192, 57, 43): .TextAlign = 1
        .Font.Name = "Times New Roman": .Font.Size = 15: .Font.Bold = True
        .Caption = "SẼ XÓA " & dsHang.Count & " DÒNG ĐÃ HOÀN THÀNH:"
    End With
    rong = Array(45, 95, 190, 190, 80)
    tieuDeCot = Array(TenCot(ws, 1), TenCot(ws, COT_NGAY), TenCot(ws, COT_NGAY + 1), TenCot(ws, COT_NGAY + 2), TenCot(ws, COT_HOAN_THANH))
    x = 16
    For i = 1 To 5
        With f.Controls("lblC" & i)
            .Left = x: .Top = 74: .Width = rong(i - 1): .Height = 24
            .BackStyle = 1: .BackColor = RGB(31, 56, 100): .ForeColor = RGB(255, 255, 255)
            .TextAlign = 2
            .Font.Name = "Times New Roman": .Font.Size = 14: .Font.Bold = True
            .Caption = tieuDeCot(i - 1)
        End With
        x = x + rong(i - 1)
    Next i
    With f.Controls("lstDong")
        .Left = 16: .Top = 98: .Width = 636: .Height = 220
        .Font.Name = "Times New Roman": .Font.Size = 15
        .BackColor = RGB(255, 255, 255): .ForeColor = RGB(0, 0, 0)
        .ColumnCount = 5
        .ColumnWidths = "45;95;190;190;80"
        .Clear
        For k = 1 To dsHang.Count
            r = dsHang(k)
            .AddItem CStr(ws.Cells(r, 1).Value)
            If IsDate(ws.Cells(r, COT_NGAY).Value) Then
                .List(k - 1, 1) = Format$(ws.Cells(r, COT_NGAY).Value, "dd/mm/yyyy")
            Else
                .List(k - 1, 1) = CStr(ws.Cells(r, COT_NGAY).Value)
            End If
            .List(k - 1, 2) = CStr(ws.Cells(r, COT_NGAY + 1).Value)
            .List(k - 1, 3) = CStr(ws.Cells(r, COT_NGAY + 2).Value)
            .List(k - 1, 4) = CStr(ws.Cells(r, COT_HOAN_THANH).Value)
        Next k
    End With
    With f.Controls("lblLuuY")
        .Left = 16: .Top = 326: .Width = 636: .Height = 58
        .BackStyle = 1: .BackColor = RGB(255, 243, 205): .ForeColor = RGB(102, 77, 3)
        .TextAlign = 1: .BorderStyle = 1: .BorderColor = RGB(255, 193, 7)
        .Font.Name = "Times New Roman": .Font.Size = 13
        .Caption = "LƯU Ý:  dữ liệu các dòng này sẽ MẤT khỏi bảng." & vbCrLf & _
                   "•  Các dòng còn lại dồn lên cho liền nhau." & vbCrLf & _
                   "•  Trước khi xóa, máy tự lưu 1 bản sao lưu file."
    End With
    With f.Controls("chkOK")
        .Left = 16: .Top = 392: .Width = 636: .Height = 26
        .BackStyle = 0: .BackColor = RGB(255, 255, 255): .ForeColor = RGB(0, 0, 0)
        .Font.Name = "Times New Roman": .Font.Size = 15: .Font.Bold = True
        .Caption = "Tôi đã xem danh sách và đồng ý xóa"
        .Value = False
    End With
    With f.Controls("cmdXoa")
        .Left = 668: .Top = 98: .Width = 134: .Height = 60
        .BackColor = RGB(192, 57, 43): .ForeColor = RGB(255, 255, 255)
        .Font.Name = "Times New Roman": .Font.Size = 16: .Font.Bold = True
        .Caption = "XÓA": .Enabled = False
    End With
    With f.Controls("cmdHuy")
        .Left = 668: .Top = 168: .Width = 134: .Height = 60
        .BackColor = RGB(108, 117, 125): .ForeColor = RGB(255, 255, 255)
        .Font.Name = "Times New Roman": .Font.Size = 16: .Font.Bold = True
        .Caption = "HỦY": .Default = True: .Cancel = True
    End With
End Sub

' hien form xoa. Tra ve True neu form hien duoc (kq = "XOA" hoac "" khi huy)
Private Function DungFormXoa(ws As Worksheet, ByVal dsHang As Collection, ByRef kq As String) As Boolean
    Dim f As Object
    DungFormXoa = False
    Set f = MoForm("frmXoa")
    If f Is Nothing Then
        If Not TaoFormXoa() Then
            BaoCanBatQuyen
            Exit Function
        End If
        Set f = MoForm("frmXoa")
        If f Is Nothing Then
            BaoCanBatQuyen
            Exit Function
        End If
    End If
    DatGiaoDienXoa f, ws, dsHang
    f.Tag = ""
    f.Show
    kq = CStr(f.Tag)
    Unload f
    DungFormXoa = True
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
    Dim r As Long, n As Long, k As Long, tenBanSao As String, daXoa As Long
    Dim dong As String, kq As String, daHoi As Boolean, dsHang As Collection
    On Error GoTo Loi
    Set ws = LaySheet()
    Set dsHang = New Collection
    ' liet ke cac dong Hoan Thanh (khong doi gi o buoc nay)
    For r = HANG_DAU To CuoiBang(ws)
        If CoSo(ws.Cells(r, COT_HOAN_THANH).Value) Then dsHang.Add r
    Next r
    n = dsHang.Count
    If n = 0 Then
        Hop "KHÔNG CÓ DÒNG NÀO HOÀN THÀNH." & vbCrLf & vbCrLf & _
               "(Cột " & TenCot(ws, COT_HOAN_THANH) & " chưa có số nào.)", vbInformation, "KHÔNG CÓ GÌ ĐỂ XÓA"
        Exit Sub
    End If
    ' uu tien Form dep; khong duoc thi dung hop Yes/No
    If Not mTuTraLoi Then
        If DungFormXoa(ws, dsHang, kq) Then
            If kq <> "XOA" Then Exit Sub
            daHoi = True
        End If
    End If
    If Not daHoi Then
        For k = 1 To dsHang.Count
            If k > 8 Then Exit For
            r = dsHang(k)
            dong = k & ")  "
            If IsDate(ws.Cells(r, COT_NGAY).Value) Then dong = dong & Format$(ws.Cells(r, COT_NGAY).Value, "dd/mm") & "  |  "
            dong = dong & ws.Cells(r, COT_NGAY + 1).Value & "  |  " & ws.Cells(r, COT_NGAY + 2).Value
            t = t & "     " & Left$(dong, 55) & vbCrLf
        Next k
        If n > 8 Then t = t & "     ... và " & (n - 8) & " dòng nữa" & vbCrLf
        t = "SẼ XÓA " & n & " DÒNG ĐÃ HOÀN THÀNH:" & vbCrLf & vbCrLf & t & vbCrLf
        t = t & "Dữ liệu các dòng này sẽ MẤT khỏi bảng." & vbCrLf
        t = t & "Các dòng còn lại dồn lên cho liền nhau." & vbCrLf
        t = t & "Trước khi xóa, máy tự lưu 1 bản sao lưu file." & vbCrLf & vbCrLf
        t = t & "Bấm  Yes  =  XÓA" & vbCrLf & "Bấm  No   =  HỦY, không xóa gì"
        If Hop(t, vbYesNo + vbExclamation + vbDefaultButton2, "XÁC NHẬN XÓA DÒNG HOÀN THÀNH") <> vbYes Then Exit Sub
    End If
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
