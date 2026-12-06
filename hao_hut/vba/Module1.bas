Attribute VB_Name = "Module1"
Option Explicit
' ============================================================
' HAO HUT TTKD / TUAN HOA / KIEU ANH - macro v1.2
' 2 nut tren sheet "Thong ke thang": NutThemKhach, NutXoaKhach
' Chu Viet trong dau "..." duoc build.py doi sang VN("\uXXXX"). Comment viet khong dau.
' ============================================================

' ---- bien dung chung (VBA bat buoc khai bao o DAU file, truoc moi Sub/Function) ----
Private mTuTraLoi As Boolean      ' chi dung khi kiem tra tu dong, luc dung that = False
Private mDapAn As Long            ' tra loi Yes/No khi kiem tra (6 = Yes, 7 = No)
Private mHangDoi As String        ' tra loi cho cac hop nhap, cach nhau bang |
Private mNhatKy As String
Private mMatKhau As String
Private mPwWb As String           ' mat khau khoa cau truc file (nho de khoa lai)
Private mPwTk As String           ' mat khau khoa sheet thong ke
Private mWbKhoa As Boolean        ' luc bat dau: cau truc workbook co khoa
Private mTkKhoa As Boolean        ' luc bat dau: sheet thong ke co khoa
Private mDangSua As Boolean       ' dang trong luc sua (da mo khoa)
Private mLoiMau As Boolean        ' to mau tu dong cho khoi moi bi loi

Private Const SO_COT_KHOI As Long = 6          ' moi khach hang chiem 6 cot o sheet thong ke
Private Const COT_KHOI_DAU As Long = 2         ' khach dau tien bat dau o cot B
Private Const HANG_DAU_TK As Long = 5
Private Const HANG_CUOI_TK As Long = 17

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

Private Function LayDapAn() As String
    Dim p As Long
    p = InStr(mHangDoi, "|")
    If p = 0 Then
        LayDapAn = mHangDoi
        mHangDoi = ""
    Else
        LayDapAn = Left$(mHangDoi, p - 1)
        mHangDoi = Mid$(mHangDoi, p + 1)
    End If
End Function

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
        Hoi = LayDapAn()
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

Private Sub GhiLog(ByVal noiDung As String)
    Dim f As Integer
    On Error Resume Next
    If Len(ThisWorkbook.Path) = 0 Then Exit Sub
    f = FreeFile
    Open ThisWorkbook.Path & Application.PathSeparator & "log.txt" For Append As #f
    Print #f, Format$(Now, "yyyy-mm-dd hh:nn:ss") & "  " & noiDung
    Close #f
End Sub

Private Function TenThongKe() As String
    TenThongKe = "Thống kê tháng"
End Function

Private Function TenMau() As String
    TenMau = "MAU"
End Function

' viet hoa chu Viet (VBA UCase khong chac xu ly dung chu co dau tren moi may)
Private Function HoaChu(ByVal s As String) As String
    Dim i As Long, c As Long, r As String
    For i = 1 To Len(s)
        c = AscW(Mid$(s, i, 1))
        If c < 0 Then c = c + 65536
        If c >= 97 And c <= 122 Then
            c = c - 32
        ElseIf c >= 224 And c <= 254 And c <> 247 Then
            c = c - 32
        ElseIf c = 259 Or c = 273 Or c = 297 Or c = 361 Or c = 417 Or c = 432 Then
            c = c - 1
        ElseIf c >= 7840 And c <= 7929 Then
            If (c Mod 2) = 1 Then c = c - 1
        End If
        r = r & ChrW(c)
    Next i
    HoaChu = r
End Function

' doc so (chap nhan dau , hoac .) ; tra ve False neu khong phai so
Private Function DocSo(ByVal s As String, ByRef kq As Double) As Boolean
    Dim i As Long, ch As String, daCham As Boolean, daSo As Boolean
    s = Trim$(Replace(s, ",", "."))
    If Len(s) = 0 Then Exit Function
    For i = 1 To Len(s)
        ch = Mid$(s, i, 1)
        If ch = "." Then
            If daCham Then Exit Function
            daCham = True
        ElseIf ch >= "0" And ch <= "9" Then
            daSo = True
        Else
            Exit Function
        End If
    Next i
    If Not daSo Then Exit Function
    kq = Val(s)
    DocSo = True
End Function

' ---------- ten cot / khoi ----------
Private Function TenCot(ws As Worksheet, ByVal c As Long) As String
    TenCot = Split(ws.Cells(1, c).Address(True, False), "$")(0)
End Function

' so khach hang dang co o sheet thong ke (dem tieu de cot "Thang" hang 4)
Private Function SoKhoi(ws As Worksheet) As Long
    Dim c As Long
    c = COT_KHOI_DAU
    Do While Len(CStr(ws.Cells(4, c).Value)) > 0
        c = c + 1
        If c > 400 Then Exit Do
    Loop
    If ((c - COT_KHOI_DAU) Mod SO_COT_KHOI) <> 0 Then
        SoKhoi = -1       ' cau truc bi thay doi
    Else
        SoKhoi = (c - COT_KHOI_DAU) \ SO_COT_KHOI
    End If
End Function

Private Function CotDauKhoi(ByVal k As Long) As Long
    CotDauKhoi = COT_KHOI_DAU + (k - 1) * SO_COT_KHOI
End Function

' ten sheet lay tu cong thuc o khoi k (o hang 2, cot thu 4 cua khoi: ='Ten sheet'!J1)
Private Function TenSheetKhoi(ws As Worksheet, ByVal k As Long) As String
    Dim f As String, p As Long
    f = ws.Cells(2, CotDauKhoi(k) + 3).Formula
    If Left$(f, 1) = "=" Then f = Mid$(f, 2)
    p = InStrRev(f, "!")
    If p = 0 Then Exit Function
    f = Left$(f, p - 1)
    If Left$(f, 1) = "'" And Right$(f, 1) = "'" Then
        f = Mid$(f, 2, Len(f) - 2)
        f = Replace(f, "''", "'")
    End If
    TenSheetKhoi = f
End Function

Private Function CoSheet(ByVal ten As String) As Boolean
    Dim ws As Worksheet
    For Each ws In ThisWorkbook.Worksheets
        If StrComp(ws.Name, ten, vbTextCompare) = 0 Then CoSheet = True: Exit Function
    Next ws
End Function

' kiem tra ten sheet moi ; tra ve "" neu hop le, nguoc lai tra ve ly do
Private Function KiemTraTen(ByVal ten As String) As String
    Dim i As Long
    If Len(ten) = 0 Then KiemTraTen = VN("Tên đang để trống."): Exit Function
    If Len(ten) > 31 Then KiemTraTen = VN("Tên dài quá 31 ký tự (Excel không cho)."): Exit Function
    For i = 1 To Len(ten)
        If InStr("\/?*[]:", Mid$(ten, i, 1)) > 0 Then
            KiemTraTen = VN("Tên không được có các ký tự  \ / ? * [ ] :"): Exit Function
        End If
    Next i
    If Left$(ten, 1) = "'" Or Right$(ten, 1) = "'" Then KiemTraTen = VN("Tên không được bắt đầu hoặc kết thúc bằng dấu '."): Exit Function
    If InStr(ten, """") > 0 Then KiemTraTen = VN("Tên không được có dấu nháy kép."): Exit Function
    If CoSheet(ten) Then KiemTraTen = VN("Đã có sheet tên này rồi."): Exit Function
End Function

' ---------- sao luu ----------
Private Function TaoBanSao(ByRef tenFile As String) As Boolean
    Dim thuMuc As String, ten As String, goc As String, sep As String
    TaoBanSao = False
    On Error GoTo Loi
    If mTuTraLoi Then
        tenFile = "(thu)"
        TaoBanSao = True
        Exit Function
    End If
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

' ---------- khoa / mo khoa ----------
' thu mo 1 doi tuong (loai 1 = cau truc file, loai 2 = sheet thong ke) bang mat khau mk
Private Function ThuMot(ByVal loai As Long, ws As Worksheet, ByVal mk As String) As Boolean
    On Error Resume Next
    If loai = 1 Then
        If ThisWorkbook.ProtectStructure Then ThisWorkbook.Unprotect mk
        ThuMot = Not ThisWorkbook.ProtectStructure
    Else
        If ws.ProtectContents Then ws.Unprotect mk
        ThuMot = Not ws.ProtectContents
    End If
    On Error GoTo 0
End Function

' mo khoa 1 doi tuong: thu mat khau da nho, mat khau doi tuong kia, mat khau rong; roi hoi toi da 3 lan
Private Function MoMot(ByVal loai As Long, ws As Worksheet, ByRef pw As String) As Boolean
    Dim i As Long, s As String, ten As String
    If ThuMot(loai, ws, pw) Then MoMot = True: Exit Function
    If ThuMot(loai, ws, mMatKhau) Then pw = mMatKhau: MoMot = True: Exit Function
    If ThuMot(loai, ws, "") Then pw = "": MoMot = True: Exit Function
    If loai = 1 Then ten = "cấu trúc file (không cho thêm/xóa sheet)" Else ten = "sheet Thống kê tháng"
    For i = 1 To 3
        s = Hoi("Gõ MẬT KHẨU để mở khóa " & ten & ", rồi bấm OK." & vbCrLf & "(Chỉ hỏi khi chưa nhớ mật khẩu)", "NHẬP MẬT KHẨU")
        If Len(s) = 0 Then Exit Function
        If ThuMot(loai, ws, s) Then pw = s: MoMot = True: Exit Function
        Hop "MẬT KHẨU CHƯA ĐÚNG (lần " & i & "/3)." & vbCrLf & "Gõ lại cho đúng.", vbExclamation, "SAI MẬT KHẨU"
    Next i
End Function

' mo khoa cau truc file + sheet thong ke (neu dang khoa). That bai thi khoa lai nhu cu.
Private Function MoKhoaTatCa(ws As Worksheet) As Boolean
    Dim ok As Boolean
    mWbKhoa = ThisWorkbook.ProtectStructure
    mTkKhoa = ws.ProtectContents
    ok = True
    If mWbKhoa Then ok = MoMot(1, ws, mPwWb)
    If ok And mWbKhoa Then mMatKhau = mPwWb          ' thu lai mat khau nay cho sheet
    If ok And mTkKhoa Then ok = MoMot(2, ws, mPwTk)
    If Not ok Then
        KhoaLaiTatCa ws
        MoKhoaTatCa = False
        Exit Function
    End If
    If mTkKhoa Then mMatKhau = mPwTk Else mMatKhau = mPwWb
    mDangSua = True
    MoKhoaTatCa = True
End Function

Private Sub KhoaSheetKhach(ws As Worksheet)
    On Error Resume Next
    ws.Protect Password:=mMatKhau, DrawingObjects:=True, Contents:=True, Scenarios:=True, AllowFiltering:=True
End Sub

' khoa lai nhu luc dau (goi ca khi co loi)
Private Sub KhoaLaiTatCa(ws As Worksheet)
    On Error Resume Next
    If mTkKhoa Then
        If Not ws.ProtectContents Then
            ws.Protect Password:=mPwTk, DrawingObjects:=True, Contents:=True, Scenarios:=True, AllowFiltering:=True
        End If
    End If
    If mWbKhoa Then
        If Not ThisWorkbook.ProtectStructure Then
            ThisWorkbook.Protect Password:=mPwWb, Structure:=True, Windows:=False
        End If
    End If
    Application.DisplayAlerts = True
    Application.ScreenUpdating = True
    Application.CutCopyMode = False
    mDangSua = False
End Sub

' ---------- sheet thong ke: them / xoa khoi ----------
Private Sub ThemKhoi(ws As Worksheet, ByVal tenSheet As String, ByVal tenHienThi As String)
    Dim cuoi As Long, c0 As Long, r As Long, i As Long
    Dim q As String, rngA As String, dk As String, a As String
    Dim vq As String

    vq = Chr(34) & Chr(34)         ' hai dau nhay kep = chuoi rong trong cong thuc

    cuoi = COT_KHOI_DAU + SoKhoi(ws) * SO_COT_KHOI - 1    ' cot cuoi cua khoi cuoi cung
    c0 = cuoi + 1
    ' dinh dang (mau, vien, gop o) lay tu khoi cuoi cung: chep ca khoi, cac o se duoc ghi de ben duoi
    ws.Range(ws.Cells(2, cuoi - SO_COT_KHOI + 1), ws.Cells(HANG_CUOI_TK, cuoi)).Copy Destination:=ws.Cells(2, c0)
    Application.CutCopyMode = False
    For i = 0 To SO_COT_KHOI - 1
        ws.Columns(c0 + i).ColumnWidth = ws.Columns(cuoi - SO_COT_KHOI + 1 + i).ColumnWidth
    Next i

    q = "'" & Replace(tenSheet, "'", "''") & "'!"
    rngA = q & "$A$4:$A$199809"
    ws.Cells(2, c0 + 1).Value = "Khoảng chấp nhận – " & tenSheet & " (%)"
    ws.Cells(2, c0 + 3).Formula = "=" & q & "J1"
    ws.Cells(2, c0 + 4).Formula = "=" & q & "J2"
    ws.Cells(3, c0).Value = tenHienThi
    For i = 0 To SO_COT_KHOI - 1
        ws.Cells(4, c0 + i).Value = ws.Cells(4, cuoi - SO_COT_KHOI + 1 + i).Value
    Next i

    For r = HANG_DAU_TK To HANG_CUOI_TK - 1
        dk = rngA & ","">=""&DATE($A$3,$A" & r & ",1)," & rngA & ",""<""&DATE($A$3,$A" & r & "+1,1)"
        ws.Cells(r, c0).Formula = "=SUMIFS(" & q & "$B$4:$B$199809," & dk & ")"
        ws.Cells(r, c0 + 1).Formula = "=SUMIFS(" & q & "$C$4:$C$199809," & dk & ")"
        ws.Cells(r, c0 + 2).Formula = "=SUMIFS(" & q & "$D$4:$D$199809," & dk & ")"
        ws.Cells(r, c0 + 3).Formula = "=SUMIFS(" & q & "$F$4:$F$199809," & dk & ")"
        ws.Cells(r, c0 + 4).Formula = "=IF(" & ws.Cells(r, c0 + 1).Address(False, False) & "=0," & vq & "," _
            & ws.Cells(r, c0 + 3).Address(False, False) & "/" & ws.Cells(r, c0 + 1).Address(False, False) & "*100)"
        ws.Cells(r, c0 + 5).Formula = "=COUNTIFS(" & q & "$G$4:$G$199809,""<""&" & q & "$J$1-0.005," _
            & q & "$C$4:$C$199809,"">0""," & q & "$D$4:$D$199809,"">0""," & dk & ")" _
            & "+COUNTIFS(" & q & "$G$4:$G$199809,"">=""&" & q & "$J$2+0.005," _
            & q & "$C$4:$C$199809,"">0""," & q & "$D$4:$D$199809,"">0""," & dk & ")"
    Next r
    ' dong "Ca nam"
    For i = 0 To 3
        ws.Cells(HANG_CUOI_TK, c0 + i).Formula = "=SUM(" & ws.Cells(HANG_DAU_TK, c0 + i).Address(False, False) & ":" _
            & ws.Cells(HANG_CUOI_TK - 1, c0 + i).Address(False, False) & ")"
    Next i
    ws.Cells(HANG_CUOI_TK, c0 + 4).Formula = "=IF(" & ws.Cells(HANG_CUOI_TK, c0 + 1).Address(False, False) & "=0," & vq & "," _
        & ws.Cells(HANG_CUOI_TK, c0 + 3).Address(False, False) & "/" & ws.Cells(HANG_CUOI_TK, c0 + 1).Address(False, False) & "*100)"
    ws.Cells(HANG_CUOI_TK, c0 + 5).Formula = "=SUM(" & ws.Cells(HANG_DAU_TK, c0 + 5).Address(False, False) & ":" _
        & ws.Cells(HANG_CUOI_TK - 1, c0 + 5).Address(False, False) & ")"

    mLoiMau = Not DatMauKhoi(ws, c0)
End Sub

' to mau tu dong: o ty le ngoai khoang chap nhan (do), o so ngay do > 0 (hong). Tra ve False neu loi.
Private Function DatMauKhoi(ws As Worksheet, ByVal c0 As Long) As Boolean
    Dim colMin As String, colMax As String, a As String
    Dim fc As Object, rg As Range
    On Error GoTo Loi
    ws.Range(ws.Cells(HANG_DAU_TK, c0), ws.Cells(HANG_CUOI_TK, c0 + SO_COT_KHOI - 1)).FormatConditions.Delete
    colMin = TenCot(ws, c0 + 3)
    colMax = TenCot(ws, c0 + 4)
    a = ws.Cells(HANG_DAU_TK, c0 + 4).Address(False, False)
    ws.Activate                                 ' cong thuc to mau tinh theo o dang chon
    ws.Cells(HANG_DAU_TK, c0 + 4).Select
    Set rg = ws.Range(ws.Cells(HANG_DAU_TK, c0 + 4), ws.Cells(HANG_CUOI_TK, c0 + 4))
    Set fc = rg.FormatConditions.Add(Type:=2, Formula1:="=AND(ISNUMBER(" & a & "),OR(" & a & "<$" & colMin & "$2-0.005," & a & ">=$" & colMax & "$2+0.005))")
    fc.Font.Bold = True
    fc.Font.Color = RGB(255, 255, 255)
    fc.Interior.Color = RGB(255, 0, 0)
    ' to do o so ngay do > 0
    Set rg = ws.Range(ws.Cells(HANG_DAU_TK, c0 + 5), ws.Cells(HANG_CUOI_TK, c0 + 5))
    ws.Cells(HANG_DAU_TK, c0 + 5).Select
    Set fc = rg.FormatConditions.Add(Type:=1, Operator:=5, Formula1:="=0")
    fc.Font.Bold = True
    fc.Font.Color = RGB(156, 0, 6)
    fc.Interior.Color = RGB(255, 199, 206)
    ws.Cells(HANG_DAU_TK, c0).Select
    DatMauKhoi = True
    Exit Function
Loi:
    GhiLog "DatMauKhoi loi " & Err.Number & ": " & Err.Description
    DatMauKhoi = False
End Function


' ---------- THEM KHACH HANG ----------
Public Sub NutThemKhach()
    Dim wsTK As Worksheet, wsMau As Worksheet, wsMoi As Worksheet
    Dim ten As String, tieuDe As String, ly As String, s As String, saoLuu As String
    Dim tMin As Double, tMax As Double, kq As Long, i As Long, n As Long
    On Error GoTo Loi
    mDangSua = False
    mWbKhoa = False
    mTkKhoa = False
    Set wsTK = ThisWorkbook.Worksheets(TenThongKe())
    Set wsMau = ThisWorkbook.Worksheets(TenMau())
    n = SoKhoi(wsTK)
    If n < 1 Then
        Hop "Bảng thống kê đã bị thay đổi cấu trúc, macro không dám làm.", vbExclamation, "KHÔNG THỰC HIỆN ĐƯỢC"
        Exit Sub
    End If

    ' 1) hoi ten
    For i = 1 To 3
        ten = Trim$(Hoi("Gõ TÊN NGẮN của khách hàng mới." & vbCrLf & "Tên này đặt cho sheet (tối đa 31 ký tự), ví dụ: VISSAN 2", "THÊM KHÁCH HÀNG (1/4)"))
        If Len(ten) = 0 Then Exit Sub
        ly = KiemTraTen(ten)
        If Len(ly) = 0 Then Exit For
        Hop ly & vbCrLf & "Gõ lại tên khác.", vbExclamation, "TÊN CHƯA DÙNG ĐƯỢC"
        ten = ""
    Next i
    If Len(ten) = 0 Then Exit Sub
    tieuDe = Trim$(Hoi("Gõ TÊN ĐẦY ĐỦ ghi ở đầu sheet." & vbCrLf & "Ví dụ: CÔNG TY TNHH ABC ( KH001234 )" & vbCrLf & "(Để trống = lấy luôn tên ngắn)", "THÊM KHÁCH HÀNG (2/4)", ten))
    If Len(tieuDe) = 0 Then tieuDe = ten
    s = Hoi("Tỷ lệ hao hụt TỐI THIỂU (%).  Thấp hơn mức này sẽ bị tô đỏ." & vbCrLf & "Ví dụ: 1", "THÊM KHÁCH HÀNG (3/4)", "1")
    If Len(s) = 0 Then Exit Sub
    If Not DocSo(s, tMin) Then
        Hop "Gõ sai. Phải gõ số, ví dụ 1 hoặc 0.5", vbExclamation, "GÕ SAI"
        Exit Sub
    End If
    s = Hoi("Tỷ lệ hao hụt TỐI ĐA (%).  Cao hơn mức này sẽ bị tô đỏ." & vbCrLf & "Ví dụ: 1.9", "THÊM KHÁCH HÀNG (4/4)", "1.9")
    If Len(s) = 0 Then Exit Sub
    If Not DocSo(s, tMax) Then
        Hop "Gõ sai. Phải gõ số, ví dụ 1.9 hoặc 0.9", vbExclamation, "GÕ SAI"
        Exit Sub
    End If
    If tMin >= tMax Or tMax > 100 Then
        Hop "Mức tối thiểu phải NHỎ HƠN mức tối đa (và tối đa không quá 100).", vbExclamation, "GÕ SAI"
        Exit Sub
    End If

    ' 2) xac nhan
    kq = Hop("SẼ THÊM KHÁCH HÀNG MỚI:" & vbCrLf & vbCrLf & _
             "  Sheet:  " & ten & vbCrLf & _
             "  Tiêu đề:  " & HoaChu(tieuDe) & vbCrLf & _
             "  Khoảng chấp nhận:  " & tMin & " % đến " & tMax & " %" & vbCrLf & vbCrLf & _
             "Chương trình tự lưu bản sao lưu trước. Bấm YES để thêm, NO để hủy.", _
             vbYesNo + vbQuestion + vbDefaultButton2, "XÁC NHẬN - THÊM KHÁCH HÀNG")
    If kq <> vbYes Then Exit Sub

    ' 3) sao luu + mo khoa
    If Not TaoBanSao(saoLuu) Then
        Hop "Không lưu được bản sao lưu." & vbCrLf & "Hãy bấm LƯU file (Ctrl+S) vào một thư mục rồi làm lại." & vbCrLf & "Chưa thay đổi gì.", vbExclamation, "KHÔNG SAO LƯU ĐƯỢC"
        Exit Sub
    End If
    If Not MoKhoaTatCa(wsTK) Then
        Hop "Không mở khóa được nên chưa thay đổi gì.", vbExclamation, "KHÔNG MỞ KHÓA ĐƯỢC"
        Exit Sub
    End If
    Application.ScreenUpdating = False

    ' 4) sheet moi (copy tu sheet MAU an)
    wsMau.Copy Before:=wsTK
    Set wsMoi = ThisWorkbook.Worksheets(wsTK.Index - 1)
    wsMoi.Visible = xlSheetVisible
    wsMoi.Name = ten
    wsMoi.Range("A1").Value = HoaChu(tieuDe)
    wsMoi.Range("J1").Value = tMin
    wsMoi.Range("J2").Value = tMax
    If mWbKhoa Or mTkKhoa Then KhoaSheetKhach wsMoi

    ' 5) khoi thong ke moi
    ThemKhoi wsTK, ten, HoaChu(ten)

    KhoaLaiTatCa wsTK
    wsTK.Activate
    Application.Calculate
    Hop "ĐÃ THÊM KHÁCH HÀNG: " & ten & vbCrLf & vbCrLf & _
        "- Sheet mới nằm trước sheet Thống kê tháng." & vbCrLf & _
        "- Bảng thống kê có thêm 6 cột mới ở bên phải (màn hình đã chuyển tới đó)." & vbCrLf & _
        "- Bản sao lưu: " & saoLuu & vbCrLf & vbCrLf & _
        IIf(mLoiMau, "LƯU Ý: chưa tự cài được màu đỏ cho các cột mới (số liệu vẫn đúng)." & vbCrLf & vbCrLf, "") & _
        "NHỚ BẤM LƯU FILE (Ctrl+S).", vbInformation, "HOÀN TẤT"
    Exit Sub
Loi:
    GhiLog "NutThemKhach loi " & Err.Number & ": " & Err.Description
    ly = Err.Number & " - " & Err.Description
    If mDangSua Then
        ' lam do: bo sheet vua tao (neu co) de khong de lai sheet thua
        On Error Resume Next
        Application.DisplayAlerts = False
        If Not wsMoi Is Nothing Then
            If wsMoi.Name = ten Then wsMoi.Delete
        End If
        Application.DisplayAlerts = True
        On Error GoTo 0
    End If
    KhoaLaiTatCa wsTK
    Hop "CÓ LỖI nên dừng lại." & vbCrLf & ly & vbCrLf & vbCrLf & _
        "Hãy ĐÓNG file KHÔNG LƯU rồi mở lại, hoặc lấy bản trong thư mục Sao_luu." & vbCrLf & _
        "Gửi file log.txt cho người hỗ trợ.", vbCritical, "LỖI"
End Sub

' ---------- XOA KHACH HANG ----------
Public Sub NutXoaKhach()
    Dim wsTK As Worksheet, wsXoa As Worksheet
    Dim n As Long, i As Long, k As Long, soDong As Long, kq As Long, c0 As Long
    Dim ds As String, s As String, ten As String, saoLuu As String, ly As String
    On Error GoTo Loi
    mDangSua = False
    mWbKhoa = False
    mTkKhoa = False
    Set wsTK = ThisWorkbook.Worksheets(TenThongKe())
    n = SoKhoi(wsTK)
    If n < 1 Then
        Hop "Không thấy khách hàng nào ở bảng thống kê.", vbExclamation, "KHÔNG THỰC HIỆN ĐƯỢC"
        Exit Sub
    End If
    If n = 1 Then
        Hop "Chỉ còn 1 khách hàng, không xóa được nữa (phải còn ít nhất 1).", vbExclamation, "KHÔNG XÓA ĐƯỢC"
        Exit Sub
    End If
    For i = 1 To n
        ten = TenSheetKhoi(wsTK, i)
        If Len(ten) = 0 Or Not CoSheet(ten) Then
            Hop "Bảng thống kê khối số " & i & " không khớp với sheet nào." & vbCrLf & "Macro không dám xóa. Hãy báo người hỗ trợ.", vbExclamation, "KHÔNG THỰC HIỆN ĐƯỢC"
            Exit Sub
        End If
        ds = ds & i & ".  " & ten & vbCrLf
    Next i

    Hop "DANH SÁCH KHÁCH HÀNG HIỆN CÓ:" & vbCrLf & vbCrLf & ds & vbCrLf & "Bấm OK, rồi gõ SỐ của khách hàng muốn XÓA.", vbInformation, "XÓA KHÁCH HÀNG (1/2)"
    s = Hoi("Gõ SỐ của khách hàng muốn XÓA (từ 1 đến " & n & ")." & vbCrLf & "Xem danh sách ở hộp trước.", "XÓA KHÁCH HÀNG (2/2)")
    If Len(s) = 0 Then Exit Sub
    If Not IsNumeric(s) Then
        Hop "Gõ sai. Phải gõ 1 số từ 1 đến " & n & ".", vbExclamation, "GÕ SAI"
        Exit Sub
    End If
    k = CLng(Val(s))
    If k < 1 Or k > n Or CStr(k) <> Trim$(s) Then
        Hop "Gõ sai. Phải gõ 1 số từ 1 đến " & n & ".", vbExclamation, "GÕ SAI"
        Exit Sub
    End If
    ten = TenSheetKhoi(wsTK, k)
    Set wsXoa = ThisWorkbook.Worksheets(ten)
    soDong = Application.WorksheetFunction.Count(wsXoa.Range("A4:A199809"))

    kq = Hop("SẼ XÓA HẲN KHÁCH HÀNG:  " & ten & vbCrLf & vbCrLf & _
             "  - Xóa sheet """ & ten & """ (đang có " & soDong & " ngày số liệu)" & vbCrLf & _
             "  - Xóa 6 cột thống kê của khách này ở sheet Thống kê tháng" & vbCrLf & vbCrLf & _
             "Chương trình tự lưu bản sao lưu trước khi xóa." & vbCrLf & _
             "Bấm YES để xóa, NO để hủy.", _
             vbYesNo + vbExclamation + vbDefaultButton2, "XÁC NHẬN - XÓA KHÁCH HÀNG")
    If kq <> vbYes Then Exit Sub

    If Not TaoBanSao(saoLuu) Then
        Hop "Không lưu được bản sao lưu." & vbCrLf & "Hãy bấm LƯU file (Ctrl+S) vào một thư mục rồi làm lại." & vbCrLf & "Chưa xóa gì.", vbExclamation, "KHÔNG SAO LƯU ĐƯỢC"
        Exit Sub
    End If
    If Not MoKhoaTatCa(wsTK) Then
        Hop "Không mở khóa được nên chưa xóa gì.", vbExclamation, "KHÔNG MỞ KHÓA ĐƯỢC"
        Exit Sub
    End If
    Application.ScreenUpdating = False
    Application.DisplayAlerts = False
    c0 = CotDauKhoi(k)
    ' xoa cot thong ke truoc (de cong thuc khong bi loi #REF!), roi xoa sheet
    wsTK.Range(wsTK.Cells(1, c0), wsTK.Cells(1, c0 + SO_COT_KHOI - 1)).EntireColumn.Delete
    wsXoa.Delete
    KhoaLaiTatCa wsTK
    wsTK.Activate
    Application.Calculate
    Hop "ĐÃ XÓA KHÁCH HÀNG: " & ten & vbCrLf & vbCrLf & _
        "- Bản sao lưu: " & saoLuu & vbCrLf & vbCrLf & _
        "NHỚ BẤM LƯU FILE (Ctrl+S).", vbInformation, "HOÀN TẤT"
    Exit Sub
Loi:
    GhiLog "NutXoaKhach loi " & Err.Number & ": " & Err.Description
    ly = Err.Number & " - " & Err.Description
    KhoaLaiTatCa wsTK
    Hop "CÓ LỖI nên dừng lại." & vbCrLf & ly & vbCrLf & vbCrLf & _
        "Hãy ĐÓNG file KHÔNG LƯU rồi mở lại, hoặc lấy bản trong thư mục Sao_luu." & vbCrLf & _
        "Gửi file log.txt cho người hỗ trợ.", vbCritical, "LỖI"
End Sub
