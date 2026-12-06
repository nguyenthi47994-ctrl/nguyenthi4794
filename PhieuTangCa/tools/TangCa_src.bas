Option Explicit
' ===== PHIEU TANG CA - TO TUOI SONG - macro v1.0 =====
' File nguon UTF-8. Chu co dau chi viet trong "..." va boc bang V("...") -> luc tao file doi sang \uXXXX.
' Thong bao dung MessageBoxW (hien du chu tieng Viet co dau). Nhap dung Application.InputBox.

#If VBA7 Then
Private Declare PtrSafe Function MessageBoxW Lib "user32" (ByVal hWnd As LongPtr, ByVal lpText As LongPtr, ByVal lpCaption As LongPtr, ByVal uType As Long) As Long
#Else
Private Declare Function MessageBoxW Lib "user32" (ByVal hWnd As Long, ByVal lpText As Long, ByVal lpCaption As Long, ByVal uType As Long) As Long
#End If

Private Const SH_DS As String = "DANH SACH"
Private Const DS0 As Long = 5        ' dong dau bang nhan su
Private Const DS1 As Long = 154      ' dong cuoi bang nhan su (150 nguoi)
Private Const C_TEN As Long = 2      ' B: Ten goi
Private Const C_HT As Long = 3       ' C: Ho va ten
Private Const C_TT As Long = 4       ' D: Trang thai
Private Const C_GC As Long = 5       ' E: Ghi chu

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
    If ws.ProtectContents Then ws.Unprotect
End Sub

Private Sub Khoa(ByVal ws As Worksheet)
    ws.Protect DrawingObjects:=True, Contents:=True, Scenarios:=True
End Sub

'@@HOI_BEGIN
Private Function Hoi(ByVal noiDung As String, ByVal tieuDe As String, ByVal kieu As Long) As Long
    Hoi = MessageBoxW(Application.hWnd, StrPtr(noiDung), StrPtr(tieuDe), kieu Or &H40000)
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
Public Sub ThemNhanSu()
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
Public Sub XoaNhanSu()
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
    msg = V("XÓA NGƯỜI NÀY?\n────────────────────────\n\n") & _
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
