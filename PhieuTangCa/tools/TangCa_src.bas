Option Explicit
' ===== PHIEU TANG CA - TO TUOI SONG - macro v2.1 =====
' File nguon UTF-8. Chu co dau chi viet trong "..." va boc bang V("...") -> luc tao file doi sang \uXXXX.
' Thong bao dung MessageBoxW (hien du chu tieng Viet co dau). Nhap dung Application.InputBox.

#If VBA7 Then
Private Declare PtrSafe Function MessageBoxW Lib "user32" (ByVal hWnd As LongPtr, ByVal lpText As LongPtr, ByVal lpCaption As LongPtr, ByVal uType As Long) As Long
#Else
Private Declare Function MessageBoxW Lib "user32" (ByVal hWnd As Long, ByVal lpText As Long, ByVal lpCaption As Long, ByVal uType As Long) As Long
#End If
#If VBA7 Then
Private Declare PtrSafe Function TaskDialogIndirect Lib "comctl32.dll" (ByVal pTaskConfig As LongPtr, ByRef pnButton As Long, ByVal pnRadioButton As LongPtr, ByVal pfVerificationFlagChecked As LongPtr) As Long
Private Declare PtrSafe Sub CopyMemory Lib "kernel32" Alias "RtlMoveMemory" (ByVal Destination As LongPtr, ByVal Source As LongPtr, ByVal Length As LongPtr)
#Else
Private Declare Function TaskDialogIndirect Lib "comctl32.dll" (ByVal pTaskConfig As Long, ByRef pnButton As Long, ByVal pnRadioButton As Long, ByVal pfVerificationFlagChecked As Long) As Long
Private Declare Sub CopyMemory Lib "kernel32" Alias "RtlMoveMemory" (ByVal Destination As Long, ByVal Source As Long, ByVal Length As Long)
#End If

Private Const MK As String = "@@MK@@"        ' mat khau khoa sheet - dien luc tao file, khong luu trong ma nguon
Private Const CT_RA As String = "@@CTRA@@"   ' cong thuc gio ra (gio vao + 9 tieng, kieu gio.phut)

Private Const SH_DS As String = "DANH SACH"
Private Const DS0 As Long = 5        ' dong dau bang nhan su
Private Const DS1 As Long = 154      ' dong cuoi bang nhan su (150 nguoi)
Private Const C_TEN As Long = 2      ' B: Ten goi
Private Const C_HT As Long = 3       ' C: Ho va ten
Private Const C_TT As Long = 4       ' D: Trang thai
Private Const C_GC As Long = 5       ' E: Ghi chu

Private Const SH_PH As String = "PHIEU TANG CA"
Private Const SH_SO As String = "SO TANG CA"
Private Const P0 As Long = 11        ' dong dau phieu
Private Const P1 As Long = 25        ' dong cuoi phieu (15 dong)
Private Const O_NGAY As String = "A5"
Private Const GC0 As Long = 27       ' 3 dong ghi chu: D27, B28, B29
Private Const SO0 As Long = 5        ' dong dau so tang ca
Private Const SH_TH As String = "TONG HOP THANG"
Private gCao(0 To 14) As Double      ' chieu cao dong phieu truoc khi in

Private Const MB_OK As Long = 0
Private Const MB_YESNOCANCEL As Long = 3
Private Const MB_YESNO As Long = 4
Private Const MB_ICONERROR As Long = 16
Private Const MB_ICONQUESTION As Long = 32
Private Const MB_ICONWARNING As Long = 48
Private Const MB_ICONINFO As Long = 64
Private Const MB_DEFBUTTON2 As Long = 256
Private Const MB_DEFBUTTON3 As Long = 512
Private Const IDYES As Long = 6
Private Const IDNO As Long = 7

' ---------- ham phu ----------
Private Function Hex4(ByVal h As String) As Long
    Dim k As Long, n As Long, d As Long
    For k = 1 To Len(h)
        d = InStr(1, "0123456789ABCDEF", UCase$(Mid$(h, k, 1))) - 1
        If d < 0 Then d = 0
        n = n * 16 + d
    Next k
    If n > 32767 Then n = n - 65536
    Hex4 = n
End Function

Private Function V(ByVal s As String) As String
    Dim i As Long, kq As String, c As String
    i = 1
    Do While i <= Len(s)
        c = Mid$(s, i, 1)
        If c = "\" And Mid$(s, i + 1, 1) = "u" Then
            kq = kq & ChrW(Hex4(Mid$(s, i + 2, 4)))
            i = i + 6
        ElseIf c = "\" And Mid$(s, i + 1, 1) = "n" Then
            kq = kq & vbCrLf
            i = i + 2
        Else
            kq = kq & c
            i = i + 1
        End If
    Loop
    V = kq
End Function

Private Function SS(ByVal x As Variant) As String
    If IsError(x) Then
        SS = ""
    ElseIf IsEmpty(x) Or IsNull(x) Then
        SS = ""
    Else
        SS = CStr(x)
    End If
End Function

' Bo khoang trang dau/cuoi va khoang trang doi o giua
Private Function Gon(ByVal s As String) As String
    s = Replace(s, vbTab, " ")
    s = Replace(s, ChrW(160), " ")
    s = Trim$(s)
    Do While InStr(1, s, "  ") > 0
        s = Replace(s, "  ", " ")
    Loop
    Gon = s
End Function

Private Function Giong(ByVal a As String, ByVal b As String) As Boolean
    Giong = (StrComp(Gon(a), Gon(b), vbTextCompare) = 0)
End Function

Private Sub MoKhoa(ByVal ws As Worksheet)
    If ws.ProtectContents Then ws.Unprotect Password:=MK
End Sub

Private Sub Khoa(ByVal ws As Worksheet)
    If ws.Name = SH_SO Then
        ' so: van cho loc (Excel). May nao khong nhan AllowFiltering thi khoa thuong
        On Error Resume Next
        ws.Protect Password:=MK, DrawingObjects:=True, Contents:=True, Scenarios:=True, AllowFiltering:=True
        If Err.Number <> 0 Then
            Err.Clear
            If Not ws.ProtectContents Then ws.Protect Password:=MK, DrawingObjects:=True, Contents:=True, Scenarios:=True
        End If
        Err.Clear
        On Error GoTo 0
    Else
        ws.Protect Password:=MK, DrawingObjects:=True, Contents:=True, Scenarios:=True
    End If
End Sub

Private Function CongThucRa(ByVal r As Long) As String
    CongThucRa = Replace(CT_RA, "{r}", CStr(r))
End Function

' Gio kieu gio.phut (19.30) <-> gia tri gio that cua Excel
Private Function HM2T(ByVal v As Variant) As Double
    Dim h As Long, m As Long
    h = Int(CDbl(v))
    m = CLng(Round((CDbl(v) - h) * 100, 0))
    HM2T = (h * 60 + m) / 1440
End Function

Private Function T2HM(ByVal t As Variant) As Double
    Dim m As Long
    m = CLng(Round(CDbl(t) * 1440, 0)) Mod 1440
    If m < 0 Then m = m + 1440
    T2HM = Int(m / 60) + (m Mod 60) / 100
End Function

' Tach dong "YES = ...  NO = ...  CANCEL = ..." thanh chu tren nut
Private Function TachNut(ByVal dong As String, ByRef nhan() As String) As Boolean
    Dim t As String, seg() As String, i As Long, cur As Long, x As String, k As Long
    t = Trim$(dong)
    TachNut = False
    If InStr(1, t, "=") = 0 Then Exit Function
    If Not (t Like "YES[ =]*" Or t Like "NO[ =]*" Or t Like "CANCEL[ =]*") Then Exit Function
    Do While InStr(1, t, "   ") > 0
        t = Replace(t, "   ", "  ")
    Loop
    seg = Split(t, "  ")
    cur = -1
    For i = 0 To UBound(seg)
        x = Trim$(seg(i))
        k = -1
        If x Like "YES" Or x Like "YES[ =]*" Then
            k = 0: x = Mid$(x, 4)
        ElseIf x Like "NO" Or x Like "NO[ =]*" Then
            k = 1: x = Mid$(x, 3)
        ElseIf x Like "CANCEL" Or x Like "CANCEL[ =]*" Then
            k = 2: x = Mid$(x, 7)
        End If
        If k >= 0 Then cur = k
        x = Trim$(x)
        If Left$(x, 1) = "=" Then x = Trim$(Mid$(x, 2))
        If cur >= 0 And x <> "" Then
            If nhan(cur) <> "" Then nhan(cur) = nhan(cur) & " "
            nhan(cur) = nhan(cur) & x
        End If
    Next i
    TachNut = (cur >= 0)
End Function

'@@HOI_BEGIN
Private Function KieuCu() As Boolean
    On Error Resume Next
    KieuCu = (Trim$(SS(ThisWorkbook.Worksheets("LY DO").Range("E4").Value)) = V("Cũ"))
    On Error GoTo 0
End Function

Private Function HoiCu(ByVal noiDung As String, ByVal tieuDe As String, ByVal kieu As Long) As Long
    HoiCu = MessageBoxW(Application.hWnd, StrPtr(noiDung), StrPtr(tieuDe), kieu Or &H40000)
End Function

' Hop hoi: kieu MOI (TaskDialog, nut ghi ro viec) - loi thi tu ve kieu CU (MessageBox)
Private Function Hoi(ByVal noiDung As String, ByVal tieuDe As String, ByVal kieu As Long) As Long
    Dim kq As Long
    kq = 0
    If Not KieuCu() Then
        On Error Resume Next
        kq = HoiMoi(noiDung, tieuDe, kieu)
        If Err.Number <> 0 Then kq = 0
        Err.Clear
        On Error GoTo 0
    End If
    If kq = 0 Then kq = HoiCu(noiDung, tieuDe, kieu)
    Hoi = kq
End Function

Private Sub PutL(ByRef b() As Byte, ByVal off As Long, ByVal v As Long)
    CopyMemory VarPtr(b(off)), VarPtr(v), 4
End Sub

#If VBA7 Then
Private Sub PutP(ByRef b() As Byte, ByVal off As Long, ByVal v As LongPtr)
#Else
Private Sub PutP(ByRef b() As Byte, ByVal off As Long, ByVal v As Long)
#End If
#If Win64 Then
    CopyMemory VarPtr(b(off)), VarPtr(v), 8
#Else
    CopyMemory VarPtr(b(off)), VarPtr(v), 4
#End If
End Sub

Private Function HoiMoi(ByVal noiDung As String, ByVal tieuDe As String, ByVal kieu As Long) As Long
    Dim dong() As String, i As Long, chinh As String, phu As String, daXongChinh As Boolean
    Dim nhan(0 To 2) As String, coNhan As Boolean, nut As Long, nutMacDinh As Long, ico As Long
    Dim cfg() As Byte, btn() As Byte, nb As Long, ids(0 To 2) As Long, lbl(0 To 2) As String, res As Long, hr As Long
    Dim SZ As Long, PS As Long, BS As Long, o As Long, coDong As Long
    Dim hwndCha As LongPtr

    dong = Split(Replace(noiDung, vbCrLf, vbLf), vbLf)
    For i = 0 To UBound(dong)
        If TachNut(dong(i), nhan) Then
            coNhan = True
        ElseIf Not daXongChinh Then
            If Trim$(dong(i)) = "" Then
                If chinh <> "" Then daXongChinh = True
            Else
                chinh = chinh & IIf(chinh = "", "", vbLf) & Trim$(dong(i))
            End If
        Else
            phu = phu & dong(i) & vbLf
        End If
    Next i
    Do While Right$(phu, 1) = vbLf
        phu = Left$(phu, Len(phu) - 1)
    Loop

    ' nut
    nut = kieu And 7
    If nut = MB_YESNO Or nut = MB_YESNOCANCEL Then
        If coNhan Then
            If nhan(0) = "" Then nhan(0) = V("Đồng ý")
            If nhan(1) = "" Then nhan(1) = V("Không")
            ids(0) = IDYES: lbl(0) = nhan(0)
            ids(1) = IDNO: lbl(1) = nhan(1)
            nb = 2
            If nut = MB_YESNOCANCEL Then
                If nhan(2) = "" Then nhan(2) = V("Thôi")
                ids(2) = 2: lbl(2) = nhan(2)
                nb = 3
            End If
        End If
    End If
    nutMacDinh = IIf(nut = MB_OK, 1, IDYES)
    If (kieu And MB_DEFBUTTON2) <> 0 Then nutMacDinh = IDNO
    If (kieu And MB_DEFBUTTON3) <> 0 Then nutMacDinh = 2

    Select Case (kieu And &H70)
        Case MB_ICONERROR: ico = &HFFFE&
        Case MB_ICONWARNING: ico = &HFFFF&
        Case Else: ico = &HFFFD&
    End Select

#If Win64 Then
    PS = 8: SZ = 160: BS = 12
#Else
    PS = 4: SZ = 96: BS = 8
#End If
    ReDim cfg(0 To SZ - 1)
    hwndCha = Application.hWnd
    o = 0
    PutL cfg, o, SZ: o = o + 4                          ' cbSize
    PutP cfg, o, hwndCha: o = o + PS                    ' hwndParent
    o = o + PS                                          ' hInstance
    PutL cfg, o, &H1008& Or IIf(nb > 0, &H10&, 0): o = o + 4  ' dwFlags: cho phep Esc, giua cua so, nut dang lien ket
    If nb = 0 Then
        Select Case nut
            Case MB_YESNO: PutL cfg, o, 2 Or 4
            Case MB_YESNOCANCEL: PutL cfg, o, 2 Or 4 Or 8
            Case Else: PutL cfg, o, 1
        End Select
    End If
    o = o + 4                                           ' dwCommonButtons
    PutP cfg, o, StrPtr(tieuDe): o = o + PS             ' pszWindowTitle
    PutP cfg, o, ico: o = o + PS                        ' pszMainIcon
    PutP cfg, o, StrPtr(chinh): o = o + PS              ' pszMainInstruction
    PutP cfg, o, StrPtr(phu): o = o + PS                ' pszContent
    PutL cfg, o, nb: o = o + 4                          ' cButtons
    If nb > 0 Then
        ReDim btn(0 To nb * BS - 1)
        For i = 0 To nb - 1
            PutL btn, i * BS, ids(i)
            PutP btn, i * BS + 4, StrPtr(lbl(i))
        Next i
        PutP cfg, o, VarPtr(btn(0))
    End If
    o = o + PS                                          ' pButtons
    PutL cfg, o, nutMacDinh: o = o + 4                  ' nDefaultButton
    ' cac truong con lai = 0

    hr = TaskDialogIndirect(VarPtr(cfg(0)), res, 0, 0)
    If hr <> 0 Or res = 0 Then
        HoiMoi = 0
    Else
        HoiMoi = res
    End If
End Function
'@@HOI_END

'@@NHAP_BEGIN
' Tra ve chu da nhap; bam Cancel -> tra ve ChrW(1)
Private Function Nhap(ByVal noiDung As String, ByVal tieuDe As String, ByVal macDinh As String) As String
    Dim r As Variant
    r = Application.InputBox(Prompt:=noiDung, Title:=tieuDe, Default:=macDinh, Type:=2)
    If VarType(r) = vbBoolean Then
        Nhap = ChrW(1)
    Else
        Nhap = CStr(r)
    End If
End Function
'@@NHAP_END

Private Function DongCuoi(ByVal ws As Worksheet) As Long
    Dim i As Long, cuoi As Long
    cuoi = DS0 - 1
    For i = DS0 To DS1
        If Gon(SS(ws.Cells(i, C_TEN).Value)) <> "" Or Gon(SS(ws.Cells(i, C_HT).Value)) <> "" Then cuoi = i
    Next i
    DongCuoi = cuoi
End Function

' Tim dong co ten goi (bo qua dong boQua). Khong co -> 0
Private Function TimTenGoi(ByVal ws As Worksheet, ByVal ten As String, ByVal boQua As Long) As Long
    Dim i As Long
    For i = DS0 To DS1
        If i <> boQua Then
            If Giong(SS(ws.Cells(i, C_TEN).Value), ten) Then TimTenGoi = i: Exit Function
        End If
    Next i
    TimTenGoi = 0
End Function

Private Function TimHoTen(ByVal ws As Worksheet, ByVal ht As String) As Long
    Dim i As Long
    For i = DS0 To DS1
        If Giong(SS(ws.Cells(i, C_HT).Value), ht) Then TimHoTen = i: Exit Function
    Next i
    TimHoTen = 0
End Function

' ---------- THEM NHAN SU ----------
Private Sub ThemNhanSu_()
    Dim ws As Worksheet, r As Long, ten As String, ht As String, gc As String, k As Long, tieuDe As String
    Set ws = ThisWorkbook.Worksheets(SH_DS)
    tieuDe = V("THÊM NHÂN SỰ")
    r = DongCuoi(ws) + 1
    If r > DS1 Then
        Hoi V("Danh sách đã đủ 150 người, không còn dòng trống.\n\nHãy xóa bớt người không còn dùng."), tieuDe, MB_OK Or MB_ICONWARNING
        Exit Sub
    End If

    ' Buoc 1: ten goi
    ten = ""
    Do
        ten = Nhap(V("Bước 1/3:  Gõ TÊN GỌI  (tên ngắn để chọn ở phiếu)\n\nVí dụ:  Tân,  Vũ 4,  Phúc 3\nKhông được trùng tên gọi đã có."), tieuDe, ten)
        If ten = ChrW(1) Then Exit Sub
        ten = Gon(ten)
        If ten = "" Then
            Hoi V("Chưa gõ TÊN GỌI.\nHãy gõ lại (hoặc bấm Cancel để thôi)."), tieuDe, MB_OK Or MB_ICONWARNING
        Else
            k = TimTenGoi(ws, ten, 0)
            If k = 0 Then Exit Do
            Hoi V("Tên gọi """) & ten & V(""" ĐÃ CÓ trong danh sách:\n\n     STT ") & (k - DS0 + 1) & ":   " & SS(ws.Cells(k, C_HT).Value) & _
                V("\n\nHãy đặt tên gọi khác, ví dụ:  ") & ten & " 2", tieuDe, MB_OK Or MB_ICONWARNING
        End If
    Loop

    ' Buoc 2: ho va ten
    ht = ""
    Do
        ht = Nhap(V("Bước 2/3:  Gõ HỌ VÀ TÊN đầy đủ của """) & ten & V("""\n\nVí dụ:  Nguyễn Ngọc Tân"), tieuDe, ht)
        If ht = ChrW(1) Then Exit Sub
        ht = Gon(ht)
        If ht = "" Then
            Hoi V("Chưa gõ HỌ VÀ TÊN.\nHãy gõ lại (hoặc bấm Cancel để thôi)."), tieuDe, MB_OK Or MB_ICONWARNING
        ElseIf InStr(1, ht, "?") > 0 Then
            Hoi V("Họ tên có dấu ""?"" - có thể máy gõ bị lỗi font.\nHãy gõ lại."), tieuDe, MB_OK Or MB_ICONWARNING
        Else
            k = TimHoTen(ws, ht)
            If k = 0 Then Exit Do
            If Hoi(V("Họ tên """) & ht & V(""" đã có ở STT ") & (k - DS0 + 1) & V(" (tên gọi: ") & SS(ws.Cells(k, C_TEN).Value) & V(").\n\nĐây là 2 người KHÁC NHAU trùng họ tên?\n\nYES = Vẫn thêm        NO = Gõ lại"), _
                   tieuDe, MB_YESNO Or MB_ICONQUESTION Or MB_DEFBUTTON2) = IDYES Then Exit Do
        End If
    Loop

    ' Buoc 3: ghi chu (khong bat buoc)
    gc = Nhap(V("Bước 3/3:  GHI CHÚ  (không bắt buộc)\n\nVí dụ:  Cung ứng,  Mới vào 06/12...\nĐể trống rồi bấm OK nếu không có."), tieuDe, "")
    If gc = ChrW(1) Then gc = ""
    gc = Gon(gc)

    MoKhoa ws
    ws.Cells(r, C_TEN).Value = ten
    ws.Cells(r, C_HT).Value = ht
    ws.Cells(r, C_TT).Value = V("Đang làm")
    ws.Cells(r, C_GC).Value = gc
    Khoa ws
    On Error Resume Next
    ws.Activate
    ws.Cells(r, C_TEN).Select
    On Error GoTo 0
    Hoi V("Đã thêm vào STT ") & (r - DS0 + 1) & V(":\n\n") & _
        V("     Tên gọi:     ") & ten & vbCrLf & _
        V("     Họ và tên:   ") & ht & vbCrLf & _
        V("     Trạng thái:  Đang làm") & IIf(gc <> "", vbCrLf & V("     Ghi chú:     ") & gc, ""), tieuDe, MB_OK Or MB_ICONINFO
End Sub

' ---------- XOA NHAN SU ----------
Private Sub XoaNhanSu_()
    Dim ws As Worksheet, r As Long
    Set ws = ThisWorkbook.Worksheets(SH_DS)
    If ActiveSheet.Name <> ws.Name Then
        ws.Activate
        Hoi V("Bấm chọn 1 ô trên DÒNG của người cần xóa,\nrồi bấm lại nút XÓA NHÂN SỰ."), V("XÓA NHÂN SỰ"), MB_OK Or MB_ICONINFO
        Exit Sub
    End If
    r = ActiveCell.Row
    If r < DS0 Or r > DS1 Then
        Hoi V("Hãy bấm chọn 1 ô trên DÒNG của người cần xóa (trong bảng),\nrồi bấm lại nút XÓA NHÂN SỰ."), V("XÓA NHÂN SỰ"), MB_OK Or MB_ICONINFO
        Exit Sub
    End If
    XoaDong r
End Sub

' Tach rieng de test duoc (khong can ActiveCell)
Public Sub XoaDong(ByVal r As Long)
    Dim ws As Worksheet, ten As String, ht As String, tt As String, msg As String, tl As Long, cuoi As Long, tieuDe As String
    Set ws = ThisWorkbook.Worksheets(SH_DS)
    tieuDe = V("XÓA NHÂN SỰ")
    ten = Gon(SS(ws.Cells(r, C_TEN).Value))
    ht = Gon(SS(ws.Cells(r, C_HT).Value))
    tt = Gon(SS(ws.Cells(r, C_TT).Value))
    If ten = "" And ht = "" Then
        Hoi V("Dòng này đang trống, không có gì để xóa."), tieuDe, MB_OK Or MB_ICONINFO
        Exit Sub
    End If
    msg = V("XÓA NGƯỜI NÀY?\n\n") & _
          V("     STT:           ") & (r - DS0 + 1) & vbCrLf & _
          V("     Tên gọi:       ") & ten & vbCrLf & _
          V("     Họ và tên:     ") & ht & vbCrLf & _
          V("     Trạng thái:    ") & tt & vbCrLf & vbCrLf
    If Giong(tt, V("Nghỉ việc")) Then
        msg = msg & V("YES = Xóa hẳn khỏi danh sách\nNO   = Thôi, không xóa")
        tl = Hoi(msg, tieuDe, MB_YESNO Or MB_ICONWARNING Or MB_DEFBUTTON2)
        If tl <> IDYES Then Exit Sub
    Else
        msg = msg & V("YES       = Xóa hẳn khỏi danh sách\nNO        = Chỉ chuyển sang NGHỈ VIỆC (giữ tên, không hiện ở phiếu)\nCANCEL  = Thôi, không làm gì")
        tl = Hoi(msg, tieuDe, MB_YESNOCANCEL Or MB_ICONWARNING Or MB_DEFBUTTON3)
        If tl = IDNO Then
            MoKhoa ws
            ws.Cells(r, C_TT).Value = V("Nghỉ việc")
            Khoa ws
            Hoi V("Đã chuyển """) & ten & V(""" sang NGHỈ VIỆC.\nMuốn làm lại: chọn ô Trạng thái = Đang làm."), tieuDe, MB_OK Or MB_ICONINFO
            Exit Sub
        End If
        If tl <> IDYES Then Exit Sub
    End If

    cuoi = DongCuoi(ws)
    If cuoi < r Then cuoi = r
    MoKhoa ws
    If cuoi > r Then
        ws.Range(ws.Cells(r, C_TEN), ws.Cells(cuoi - 1, C_GC)).Value = ws.Range(ws.Cells(r + 1, C_TEN), ws.Cells(cuoi, C_GC)).Value
    End If
    ws.Range(ws.Cells(cuoi, C_TEN), ws.Cells(cuoi, C_GC)).ClearContents
    Khoa ws
    Hoi V("Đã xóa """) & ten & " - " & ht & V(""".\nCác dòng bên dưới đã dồn lên."), tieuDe, MB_OK Or MB_ICONINFO
End Sub

' ======================================================================
' ---------- PHIEU TANG CA ----------
' ======================================================================
Private Function Ph() As Worksheet
    Set Ph = ThisWorkbook.Worksheets(SH_PH)
End Function

Private Function So() As Worksheet
    Set So = ThisWorkbook.Worksheets(SH_SO)
End Function

Private Function NgayPhieu() As Variant
    Dim v As Variant
    v = Ph.Range(O_NGAY).Value
    If IsDate(v) And Not IsEmpty(v) Then
        NgayPhieu = CDate(v)
    Else
        NgayPhieu = Empty
    End If
End Function

Private Function NgayChu(ByVal d As Date) As String
    NgayChu = Format$(Day(d), "00") & "/" & Format$(Month(d), "00") & "/" & Year(d)
End Function

Private Function TrongO(ByVal c As Range) As Boolean
    TrongO = (Gon(SS(c.Value)) = "")
End Function

Private Function DemTen() As Long
    Dim r As Long, n As Long
    For r = P0 To P1
        If Not TrongO(Ph.Cells(r, 1)) Then n = n + 1
    Next r
    DemTen = n
End Function

' Kiem tra phieu. loi = loi phai sua (khong in/luu duoc), canh = nhac nho (van in duoc)
Private Sub KiemTraPhieu(ByRef loi As String, ByRef canh As String)
    Dim ws As Worksheet, r As Long, k As Long, ten As String, stt As String, ds As Worksheet, dsr As Long
    Set ws = Ph
    Set ds = ThisWorkbook.Worksheets(SH_DS)
    loi = "": canh = ""
    If IsEmpty(NgayPhieu()) Then loi = loi & V("  • Chưa có NGÀY TĂNG CA (ô vàng A5).\n")
    If DemTen() = 0 Then loi = loi & V("  • Chưa chọn tên nhân viên nào.\n")
    For r = P0 To P1
        ten = Gon(SS(ws.Cells(r, 1).Value))
        If ten <> "" Then
            stt = V("  • Dòng ") & (r - P0 + 1) & " (" & ten & "): "
            dsr = TimTenGoi(ds, ten, 0)
            If dsr = 0 Then
                loi = loi & stt & V("tên không có trong DANH SÁCH.\n")
            ElseIf Giong(SS(ds.Cells(dsr, C_TT).Value), V("Nghỉ việc")) Then
                canh = canh & stt & V("người này đang để NGHỈ VIỆC.\n")
            End If
            For k = P0 To r - 1
                If Giong(SS(ws.Cells(k, 1).Value), ten) Then
                    loi = loi & stt & V("TRÙNG tên với dòng ") & (k - P0 + 1) & ".\n"
                    Exit For
                End If
            Next k
            If TrongO(ws.Cells(r, 4)) Or TrongO(ws.Cells(r, 5)) Then canh = canh & stt & V("thiếu giờ làm việc.\n")
            If TrongO(ws.Cells(r, 6)) Or TrongO(ws.Cells(r, 7)) Then
                canh = canh & stt & V("thiếu giờ tăng ca.\n")
            ElseIf ws.Cells(r, 6).Value = ws.Cells(r, 7).Value Then
                canh = canh & stt & V("giờ tăng ca Từ = Đến.\n")
            End If
            If Gon(SS(ws.Cells(r, 10).Value)) = "" Then canh = canh & stt & V("thiếu lý do tăng ca.\n")
        End If
    Next r
End Sub

' Tra ve True neu duoc phep lam tiep
Private Function QuaKiemTra(ByVal tieuDe As String, ByVal viec As String) As Boolean
    Dim loi As String, canh As String
    Application.Calculate
    KiemTraPhieu loi, canh
    If loi <> "" Then
        Hoi V("CHƯA ") & viec & V(" ĐƯỢC - PHIẾU CÒN LỖI:\n\n") & loi & _
            IIf(canh <> "", V("\nNhắc thêm:\n") & canh, "") & V("\nHãy sửa rồi bấm lại."), tieuDe, MB_OK Or MB_ICONERROR
        QuaKiemTra = False
        Exit Function
    End If
    If canh <> "" Then
        QuaKiemTra = (Hoi(V("PHIẾU CÓ CHỖ CẦN XEM LẠI:\n\n") & canh & _
            V("\nYES = Vẫn ") & viec & V("        NO = Quay lại sửa"), tieuDe, MB_YESNO Or MB_ICONWARNING Or MB_DEFBUTTON2) = IDYES)
        Exit Function
    End If
    QuaKiemTra = True
End Function

' ---------- gop o ly do khi in ----------
Private Function SoDongChu(ByVal t As String) As Long
    ' uoc luong so dong khi xuong dong trong o ly do (khoang 32 chu / dong)
    Dim p() As String, i As Long, n As Long
    p = Split(Replace(t, vbCrLf, vbLf), vbLf)
    For i = 0 To UBound(p)
        n = n + Int((Len(p(i)) + 31) / 32)
        If Len(p(i)) = 0 Then n = n + 1
    Next i
    If n < 1 Then n = 1
    SoDongChu = n
End Function

' Dong co ly do dai: tang chieu cao cho du chu (s..e la 1 nhom gop)
Private Sub DuChoChu(ByVal ws As Worksheet, ByVal s As Long, ByVal e As Long)
    Dim t As String, can As Double, co As Double, r As Long
    t = SS(ws.Cells(s, 8).Value)
    If t = "" Then Exit Sub
    If s = e Then
        ' 1 dong: de Excel tu do chieu cao chinh xac, khong thap hon cu
        co = ws.Rows(s).RowHeight
        ws.Rows(s).AutoFit
        If ws.Rows(s).RowHeight < co Then ws.Rows(s).RowHeight = co
        Exit Sub
    End If
    can = SoDongChu(t) * 17 + 6
    For r = s To e
        co = co + ws.Rows(r).RowHeight
    Next r
    If can > co Then ws.Rows(e).RowHeight = ws.Rows(e).RowHeight + (can - co)
End Sub

Private Sub GopLyDo(ByRef luu As Variant)
    Dim ws As Worksheet, r As Long, s As Long
    Set ws = Ph
    luu = ws.Range(ws.Cells(P0, 8), ws.Cells(P1, 8)).Value
    For r = P0 To P1
        gCao(r - P0) = ws.Rows(r).RowHeight
    Next r
    Application.DisplayAlerts = False
    ws.Range(ws.Cells(P0, 8), ws.Cells(P1, 8)).UnMerge   ' phong khi lan in truoc bi ngat giua chung
    Application.DisplayAlerts = True
    Application.DisplayAlerts = False
    r = P0
    Do While r <= P1
        s = r
        If Not TrongO(ws.Cells(r, 1)) Then
            Do While r + 1 <= P1
                If TrongO(ws.Cells(r + 1, 1)) Then Exit Do
                If SS(ws.Cells(r + 1, 10).Value) <> SS(ws.Cells(s, 10).Value) Or SS(ws.Cells(s, 10).Value) = "" Then Exit Do
                r = r + 1
            Loop
        End If
        If r > s Then
            ws.Range(ws.Cells(s + 1, 8), ws.Cells(r, 8)).ClearContents
            With ws.Range(ws.Cells(s, 8), ws.Cells(r, 8))
                .Merge
                .WrapText = True
                .ShrinkToFit = False
                .VerticalAlignment = -4108
            End With
        End If
        DuChoChu ws, s, r
        r = r + 1
    Loop
    Application.DisplayAlerts = True
End Sub

Private Sub BoGopLyDo(ByVal luu As Variant)
    Dim ws As Worksheet, r As Long
    Set ws = Ph
    For r = P0 To P1
        If gCao(r - P0) > 0 Then ws.Rows(r).RowHeight = gCao(r - P0)
    Next r
    Application.DisplayAlerts = False
    With ws.Range(ws.Cells(P0, 8), ws.Cells(P1, 8))
        .UnMerge
        .WrapText = True
        .ShrinkToFit = False
        .VerticalAlignment = -4108
        .Value = luu
    End With
    Application.DisplayAlerts = True
End Sub

'@@PRINT_BEGIN
Private Sub InThat(ByVal ws As Worksheet, ByVal xemTruoc As Boolean)
    ws.PrintOut Copies:=1, Preview:=xemTruoc
End Sub
'@@PRINT_END

' ---------- NUT: IN PHIEU ----------
Private Sub InPhieu_()
    Dim ws As Worksheet, tl As Long, luu As Variant, tieuDe As String
    Set ws = Ph
    tieuDe = V("IN PHIẾU")
    If Not QuaKiemTra(tieuDe, V("IN")) Then Exit Sub
    tl = Hoi(V("Phiếu ngày ") & NgayChu(NgayPhieu()) & " - " & DemTen() & V(" người.\n\nYES       = IN NGAY\nNO        = XEM TRƯỚC (rồi bấm Print trong màn xem)\nCANCEL  = Thôi"), _
             tieuDe, MB_YESNOCANCEL Or MB_ICONQUESTION)
    If tl <> IDYES And tl <> IDNO Then Exit Sub
    Dim loiIn As String
    luu = ws.Range(ws.Cells(P0, 8), ws.Cells(P1, 8)).Value
    MoKhoa ws
    On Error Resume Next
    GopLyDo luu
    If Err.Number = 0 Then InThat ws, (tl = IDNO)
    If Err.Number <> 0 Then loiIn = Err.Description
    Err.Clear
    On Error GoTo 0
    BoGopLyDo luu
    Khoa ws
    If loiIn <> "" Then
        Hoi V("Lỗi khi in: ") & loiIn, tieuDe, MB_OK Or MB_ICONERROR
        Exit Sub
    End If
    If Not DaLuu(NgayPhieu()) Then
        If Hoi(V("Phiếu ngày ") & NgayChu(NgayPhieu()) & V(" CHƯA LƯU vào SỔ TĂNG CA.\n\nYES = Lưu luôn        NO = Để sau"), tieuDe, MB_YESNO Or MB_ICONQUESTION) = IDYES Then
            GhiSo False
        End If
    End If
End Sub

' ---------- SO TANG CA ----------
Private Function SoCuoi() As Long
    Dim r As Long
    ' dong cuoi co du lieu o cot A (do tu duoi len trong vung da dung)
    Dim ws As Worksheet
    Set ws = So
    r = ws.UsedRange.Row + ws.UsedRange.Rows.Count - 1
    Do While r >= SO0
        If Gon(SS(ws.Cells(r, 1).Value)) <> "" Then Exit Do
        r = r - 1
    Loop
    If r < SO0 Then r = SO0 - 1
    SoCuoi = r
End Function

Private Function DaLuu(ByVal d As Variant) As Boolean
    Dim r As Long, v As Variant
    DaLuu = False
    If IsEmpty(d) Then Exit Function
    For r = SO0 To SoCuoi()
        v = So.Cells(r, 1).Value
        If IsDate(v) Then
            If CLng(CDate(v)) = CLng(d) Then DaLuu = True: Exit Function
        End If
    Next r
End Function

Private Function XoaNgayTrongSo(ByVal d As Date) As Long
    Dim r As Long, v As Variant, n As Long
    For r = SoCuoi() To SO0 Step -1
        v = So.Cells(r, 1).Value
        If IsDate(v) Then
            If CLng(CDate(v)) = CLng(d) Then So.Rows(r).Delete: n = n + 1
        End If
    Next r
    XoaNgayTrongSo = n
End Function

Private Function ThuChu(ByVal d As Date) As String
    Select Case Weekday(d)
        Case 1: ThuChu = V("Chủ nhật")
        Case 2: ThuChu = V("Thứ Hai")
        Case 3: ThuChu = V("Thứ Ba")
        Case 4: ThuChu = V("Thứ Tư")
        Case 5: ThuChu = V("Thứ Năm")
        Case 6: ThuChu = V("Thứ Sáu")
        Case Else: ThuChu = V("Thứ Bảy")
    End Select
End Function

Private Function GioSo(ByVal tu As Variant, ByVal den As Variant) As Variant
    Dim x As Double
    If Not LaGio(tu) Or Not LaGio(den) Then GioSo = "": Exit Function
    x = HM2T(den) - HM2T(tu)
    If x < 0 Then x = x + 1
    GioSo = Round(x * 24, 2)
End Function

Private Function LaGio(ByVal x As Variant) As Boolean
    LaGio = False
    If IsEmpty(x) Or IsError(x) Then Exit Function
    If VarType(x) = vbDate Or VarType(x) = vbDouble Or VarType(x) = vbSingle Or VarType(x) = vbLong Or VarType(x) = vbInteger Or VarType(x) = vbCurrency Then LaGio = True
End Function

' hoiTruoc=True: hoi xac nhan truoc khi luu (nut LUU PHIEU)
Private Function GhiSo(ByVal hoiTruoc As Boolean) As Boolean
    Dim ws As Worksheet, so_ As Worksheet, d As Date, r As Long, w As Long, n As Long, gc As String, tieuDe As String, cu As Long, k As Long
    Set ws = Ph: Set so_ = So
    tieuDe = V("LƯU PHIẾU")
    GhiSo = False
    d = NgayPhieu()
    If DaLuu(d) Then
        If Hoi(V("Sổ đã có phiếu ngày ") & NgayChu(d) & V(".\n\nYES = Thay bằng phiếu đang mở (xóa bản cũ trong sổ)\nNO   = Thôi, không lưu"), _
               tieuDe, MB_YESNO Or MB_ICONWARNING Or MB_DEFBUTTON2) <> IDYES Then Exit Function
    ElseIf hoiTruoc Then
        If Hoi(V("Lưu phiếu ngày ") & NgayChu(d) & " (" & DemTen() & V(" người) vào SỔ TĂNG CA?\n\nYES = Lưu        NO = Thôi"), _
               tieuDe, MB_YESNO Or MB_ICONQUESTION) <> IDYES Then Exit Function
    End If
    gc = Gon(SS(ws.Cells(GC0, 4).Value) & " " & SS(ws.Cells(GC0 + 1, 2).Value) & " " & SS(ws.Cells(GC0 + 2, 2).Value))
    MoKhoa so_
    cu = XoaNgayTrongSo(d)
    w = SoCuoi() + 1
    For r = P0 To P1
        If Not TrongO(ws.Cells(r, 1)) Then
            n = n + 1
            so_.Cells(w, 1).Value = d
            so_.Cells(w, 2).Value = ThuChu(d)
            so_.Cells(w, 3).Value = n
            so_.Cells(w, 4).Value = Gon(SS(ws.Cells(r, 1).Value))
            so_.Cells(w, 5).Value = SS(ws.Cells(r, 3).Value)
            For k = 4 To 7
                If LaGio(ws.Cells(r, k).Value) Then so_.Cells(w, k + 2).Value = HM2T(ws.Cells(r, k).Value)
            Next k
            so_.Cells(w, 10).Value = GioSo(ws.Cells(r, 6).Value, ws.Cells(r, 7).Value)
            so_.Cells(w, 11).Value = SS(ws.Cells(r, 10).Value)
            so_.Cells(w, 12).Value = gc
            so_.Cells(w, 13).Value = Now
            w = w + 1
        End If
    Next r
    ' sap xep theo ngay, roi STT
    If w - 1 > SO0 Then
        so_.Range(so_.Cells(SO0, 1), so_.Cells(w - 1, 13)).Sort Key1:=so_.Cells(SO0, 1), Order1:=1, Key2:=so_.Cells(SO0, 3), Order2:=1, Header:=2
    End If
    Khoa so_
    GhiSo = True
    Hoi V("Đã lưu ") & n & V(" người - phiếu ngày ") & NgayChu(d) & V(" vào SỔ TĂNG CA.") & _
        IIf(cu > 0, V("\n(Đã thay ") & cu & V(" dòng cũ của ngày này.)"), ""), tieuDe, MB_OK Or MB_ICONINFO
End Function

' ---------- NUT: LUU PHIEU ----------
Private Sub LuuPhieu_()
    If Not QuaKiemTra(V("LƯU PHIẾU"), V("LƯU")) Then Exit Sub
    GhiSo True
End Sub

' ---------- NUT: PHIEU MOI ----------
Private Sub PhieuMoi_()
    Dim ws As Worksheet, tieuDe As String
    Set ws = Ph
    tieuDe = V("PHIẾU MỚI")
    If Not ChoXoaPhieu(tieuDe, V("làm phiếu mới")) Then Exit Sub
    MoKhoa ws
    XoaNhap ws
    ws.Range(O_NGAY).Value = Date
    Khoa ws
    On Error Resume Next
    ws.Activate
    ws.Cells(P0, 1).Select
    On Error GoTo 0
    Hoi V("Đã tạo phiếu mới, ngày ") & NgayChu(Date) & V(" (hôm nay).\n\nNgày khác thì gõ lại ở ô vàng A5.\nChọn tên ở cột A (ô vàng)."), tieuDe, MB_OK Or MB_ICONINFO
End Sub

' Phieu dang mo co the bi xoa? (hoi luu neu chua luu). viec = "lam phieu moi" / "mo phieu cu"
Private Function ChoXoaPhieu(ByVal tieuDe As String, ByVal viec As String) As Boolean
    Dim tl As Long, d As Variant
    ChoXoaPhieu = False
    d = NgayPhieu()
    If DemTen() > 0 Then
        If Not DaLuu(d) Then
            tl = Hoi(V("Phiếu đang mở") & IIf(IsEmpty(d), "", V(" (ngày ") & NgayChu(CDate(d)) & ")") & V(" CHƯA LƯU vào sổ.\n\nYES       = Lưu rồi ") & viec & V("\nNO        = Bỏ phiếu này, ") & viec & V(" luôn\nCANCEL  = Thôi"), _
                     tieuDe, MB_YESNOCANCEL Or MB_ICONWARNING Or MB_DEFBUTTON3)
            If tl = IDYES Then
                If Not QuaKiemTra(V("LƯU PHIẾU"), V("LƯU")) Then Exit Function
                If Not GhiSo(False) Then Exit Function
            ElseIf tl <> IDNO Then
                Exit Function
            End If
        Else
            If Hoi(V("Xóa phiếu đang mở để ") & viec & V("?\n(Phiếu này đã lưu trong sổ.)\n\nYES = Đồng ý        NO = Thôi"), tieuDe, MB_YESNO Or MB_ICONQUESTION) <> IDYES Then Exit Function
        End If
    End If
    ChoXoaPhieu = True
End Function

Private Sub XoaNhap(ByVal ws As Worksheet)
    Dim r As Long
    Application.DisplayAlerts = False
    ws.Range(ws.Cells(P0, 8), ws.Cells(P1, 8)).UnMerge
    Application.DisplayAlerts = True
    For r = P0 To P1
        ws.Cells(r, 1).ClearContents
        ws.Cells(r, 4).ClearContents
        ws.Cells(r, 5).Formula = CongThucRa(r)
        ws.Range(ws.Cells(r, 6), ws.Cells(r, 8)).ClearContents
    Next r
    ' o ghi chu la o gop: phai xoa ca vung gop (Excel khong cho xoa le)
    ws.Cells(GC0, 4).MergeArea.ClearContents
    ws.Cells(GC0 + 1, 2).MergeArea.ClearContents
    ws.Cells(GC0 + 2, 2).MergeArea.ClearContents
End Sub

' Doc ngay kieu ngay/thang/nam (khong phu thuoc cai dat may). Sai -> Empty
Private Function DocNgay(ByVal s As String) As Variant
    Dim p() As String, dd As Long, mm As Long, yy As Long, i As Long
    DocNgay = Empty
    s = Gon(s)
    s = Replace(Replace(Replace(s, "-", "/"), ".", "/"), " ", "/")
    p = Split(s, "/")
    If UBound(p) < 1 Or UBound(p) > 2 Then Exit Function
    For i = 0 To UBound(p)
        If Len(p(i)) = 0 Or Len(p(i)) > 4 Then Exit Function
        If Not ChiSo(p(i)) Then Exit Function
    Next i
    dd = CLng(p(0)): mm = CLng(p(1))
    If UBound(p) = 2 Then yy = CLng(p(2)) Else yy = Year(Date)
    If yy < 100 Then yy = yy + 2000
    If mm < 1 Or mm > 12 Or dd < 1 Or dd > 31 Or yy < 2000 Or yy > 2100 Then Exit Function
    If Day(DateSerial(yy, mm, dd)) <> dd Then Exit Function
    DocNgay = DateSerial(yy, mm, dd)
End Function

Private Function ChiSo(ByVal s As String) As Boolean
    Dim i As Long
    ChiSo = False
    For i = 1 To Len(s)
        If InStr(1, "0123456789", Mid$(s, i, 1)) = 0 Then Exit Function
    Next i
    ChiSo = True
End Function

' Liet ke cac ngay da luu gan nhat (toi da n ngay)
Private Function NgayDaLuu(ByVal n As Long) As String
    Dim r As Long, v As Variant, t As String, dem As Long, truoc As Long
    truoc = -1
    For r = SoCuoi() To SO0 Step -1
        v = So.Cells(r, 1).Value
        If IsDate(v) Then
            If CLng(CDate(v)) <> truoc Then
                truoc = CLng(CDate(v))
                t = t & "   " & NgayChu(CDate(v)) & vbCrLf
                dem = dem + 1
                If dem >= n Then Exit For
            End If
        End If
    Next r
    NgayDaLuu = t
End Function

' ---------- NUT: MO LAI PHIEU CU ----------
Private Sub MoPhieuCu_()
    Dim ws As Worksheet, so_ As Worksheet, s As String, d As Variant, tieuDe As String
    Dim r As Long, w As Long, n As Long, ld As String, ldTruoc As String, vao As Variant, ra As Variant, gc As String, v_ As Variant
    Set ws = Ph: Set so_ = So
    tieuDe = V("MỞ LẠI PHIẾU CŨ")
    If SoCuoi() < SO0 Then
        Hoi V("SỔ TĂNG CA chưa có phiếu nào."), tieuDe, MB_OK Or MB_ICONINFO
        Exit Sub
    End If
    s = ""
    Do
        s = Nhap(V("Gõ NGÀY của phiếu cần mở (ngày/tháng/năm)\nVí dụ:  06/12/2026   hoặc   6/12\n\nCác ngày đã lưu gần nhất:\n") & NgayDaLuu(8), tieuDe, s)
        If s = ChrW(1) Then Exit Sub
        d = DocNgay(s)
        If IsEmpty(d) Then
            Hoi V("Ngày """) & s & V(""" không đúng.\nGõ theo kiểu ngày/tháng/năm, ví dụ 06/12/2026."), tieuDe, MB_OK Or MB_ICONWARNING
        ElseIf Not DaLuu(d) Then
            Hoi V("Sổ KHÔNG CÓ phiếu ngày ") & NgayChu(CDate(d)) & V(".\n\nCác ngày đã lưu gần nhất:\n") & NgayDaLuu(8), tieuDe, MB_OK Or MB_ICONWARNING
        Else
            Exit Do
        End If
    Loop
    If Not ChoXoaPhieu(tieuDe, V("mở phiếu cũ")) Then Exit Sub
    MoKhoa ws
    XoaNhap ws
    ws.Range(O_NGAY).Value = CDate(d)
    w = P0
    For r = SO0 To SoCuoi()
        v_ = so_.Cells(r, 1).Value
        If IsDate(v_) Then
            If CLng(CDate(v_)) = CLng(d) Then
                If w > P1 Then n = n + 1: GoTo TIEP
                ws.Cells(w, 1).Value = SS(so_.Cells(r, 4).Value)
                vao = so_.Cells(r, 6).Value
                ra = so_.Cells(r, 7).Value
                If LaGio(vao) Then ws.Cells(w, 4).Value = T2HM(vao)
                If LaGio(vao) And LaGio(ra) Then
                    If Abs(T2HM(ra) - T2HM(CDbl(vao) + 9 / 24)) > 0.001 Then ws.Cells(w, 5).Value = T2HM(ra)
                ElseIf LaGio(ra) Then
                    ws.Cells(w, 5).Value = T2HM(ra)
                End If
                If LaGio(so_.Cells(r, 8).Value) Then ws.Cells(w, 6).Value = T2HM(so_.Cells(r, 8).Value)
                If LaGio(so_.Cells(r, 9).Value) Then ws.Cells(w, 7).Value = T2HM(so_.Cells(r, 9).Value)
                ld = SS(so_.Cells(r, 11).Value)
                If ld <> ldTruoc Or w = P0 Then ws.Cells(w, 8).Value = ld
                ldTruoc = ld
                If gc = "" Then gc = SS(so_.Cells(r, 12).Value)
                w = w + 1
            End If
        End If
TIEP:
    Next r
    ws.Cells(GC0, 4).Value = gc
    Khoa ws
    Application.Calculate
    On Error Resume Next
    ws.Activate
    ws.Cells(P0, 1).Select
    On Error GoTo 0
    Hoi V("Đã mở lại phiếu ngày ") & NgayChu(CDate(d)) & " - " & (w - P0) & V(" người.") & _
        IIf(n > 0, V("\n⚠ Còn ") & n & V(" người không đủ chỗ (phiếu chỉ có 15 dòng)."), "") & _
        V("\n\nSửa xong bấm LƯU PHIẾU để cập nhật sổ, hoặc IN PHIẾU."), tieuDe, MB_OK Or MB_ICONINFO
End Sub

' ---------- NUT: IN TONG HOP THANG ----------
Private Sub InTongHop_()
    Dim ws As Worksheet, tl As Long, tieuDe As String, n As Long
    Set ws = ThisWorkbook.Worksheets(SH_TH)
    tieuDe = V("IN TỔNG HỢP")
    Application.Calculate
    Dim r As Long
    For r = 10 To 49
        If IsNumeric(ws.Cells(r, 4).Value) And Not IsEmpty(ws.Cells(r, 4).Value) And SS(ws.Cells(r, 4).Value) <> "" Then n = n + 1
    Next r
    If n = 0 Then
        Hoi V("Tháng ") & SS(ws.Range("A4").Value) & "/" & SS(ws.Range("A7").Value) & V(" chưa có ai tăng ca trong SỔ.\nKiểm tra lại tháng/năm ở ô vàng."), tieuDe, MB_OK Or MB_ICONWARNING
        Exit Sub
    End If
    tl = Hoi(V("Tổng hợp tháng ") & SS(ws.Range("A4").Value) & "/" & SS(ws.Range("A7").Value) & " - " & n & V(" người.\n") & _
             IIf(Left$(SS(ws.Range("H50").Value), 1) <> ChrW(10003), vbCrLf & SS(ws.Range("H50").Value) & vbCrLf, "") & _
             V("\nYES       = IN NGAY\nNO        = XEM TRƯỚC\nCANCEL  = Thôi"), tieuDe, MB_YESNOCANCEL Or MB_ICONQUESTION)
    If tl <> IDYES And tl <> IDNO Then Exit Sub
    On Error Resume Next
    InThat ws, (tl = IDNO)
    If Err.Number <> 0 Then Hoi V("Lỗi khi in: ") & Err.Description, tieuDe, MB_OK Or MB_ICONERROR
    On Error GoTo 0
End Sub

Public Sub ThemNhanSu()
    On Error GoTo LOI
    ThemNhanSu_
    Exit Sub
LOI:
    BaoLoi Err.Number, Err.Description
End Sub

Public Sub XoaNhanSu()
    On Error GoTo LOI
    XoaNhanSu_
    Exit Sub
LOI:
    BaoLoi Err.Number, Err.Description
End Sub

Public Sub InPhieu()
    On Error GoTo LOI
    InPhieu_
    Exit Sub
LOI:
    BaoLoi Err.Number, Err.Description
End Sub

Public Sub LuuPhieu()
    On Error GoTo LOI
    LuuPhieu_
    Exit Sub
LOI:
    BaoLoi Err.Number, Err.Description
End Sub

Public Sub PhieuMoi()
    On Error GoTo LOI
    PhieuMoi_
    Exit Sub
LOI:
    BaoLoi Err.Number, Err.Description
End Sub

Public Sub MoPhieuCu()
    On Error GoTo LOI
    MoPhieuCu_
    Exit Sub
LOI:
    BaoLoi Err.Number, Err.Description
End Sub

Public Sub InTongHop()
    On Error GoTo LOI
    InTongHop_
    Exit Sub
LOI:
    BaoLoi Err.Number, Err.Description
End Sub

' Loi bat ngo: bao tieng Viet, tra lai trang thai an toan (khoa sheet, bat lai canh bao)
Private Sub BaoLoi(ByVal so_loi As Long, ByVal mo_ta As String)
    Dim nm As Variant
    On Error Resume Next
    Application.DisplayAlerts = True
    Application.ScreenUpdating = True
    For Each nm In Array(SH_DS, SH_PH, SH_SO, SH_TH)
        If Not ThisWorkbook.Worksheets(nm).ProtectContents Then Khoa ThisWorkbook.Worksheets(nm)
    Next nm
    Hoi V("Có lỗi, việc vừa rồi chưa làm xong.\n\nMã lỗi: ") & so_loi & vbCrLf & mo_ta & _
        V("\n\nCác sheet đã được khóa lại an toàn.\nHãy chụp màn hình này gửi Claude để sửa."), V("CÓ LỖI"), MB_OK Or MB_ICONERROR
End Sub
