' ===== Module6 - v1.3 : FORM GIAY NGUON =====
' Form nam ngay DUOI phieu tren sheet "." (dong 61-112), an san.
' Bam "IN GIAY NGUON" -> hien form. Moi bang luc dau chi 1 dong, go xong Enter -> hien them dong.
' IN NGAY -> do so lieu sang sheet an "Giay Nguon" (chi dong co noi dung) roi in thang.

#If VBA7 Then
    Private Declare PtrSafe Function MessageBoxW Lib "user32" (ByVal hWnd As LongPtr, ByVal lpText As LongPtr, ByVal lpCaption As LongPtr, ByVal uType As Long) As Long
#Else
    Private Declare Function MessageBoxW Lib "user32" (ByVal hWnd As Long, ByVal lpText As Long, ByVal lpCaption As Long, ByVal uType As Long) As Long
#End If

Private Const MK As String = "tots"

' --- Vi tri form tren sheet "." ---
Private Const DONG_FORM As String = "61:112"
Private Const DONG_DAU As Long = 61
Private Const UT1 As Long = 66
Private Const UT2 As Long = 85
Private Const DP1 As Long = 88
Private Const DP2 As Long = 107
Private Const C_TEN As Long = 3          ' C (gop C:F)
Private Const C_QUE As Long = 7          ' G (gop G:H)
Private Const C_GC As Long = 9           ' I (gop I:M)
Private Const O_NGAY As String = "G63"
Private Const VUNG_NHAP_UT As String = "C66:M85"
Private Const VUNG_NHAP_DP As String = "C88:M107"
Private Const TIEN_TO_NUT As String = "frm_"
Private Const ZOOM_FORM As Long = 85
Private Const ZOOM_PHIEU As Long = 55

' --- Vi tri tren sheet in (an) ---
Private Const P_UT1 As Long = 6
Private Const P_UT2 As Long = 25
Private Const P_DP1 As Long = 29
Private Const P_DP2 As Long = 48
Private Const P_NGAY_SUA As String = "H2"
Private Const P_TONG As String = "D50"

Private ZoomTruoc As Long

' ================= NUT =================

' Nut "IN GIAY NGUON": hien form
Public Sub MoGiayNguon()
    Dim ws As Worksheet
    Set ws = ThisWorkbook.Worksheets(1)
    If Not (ActiveSheet Is ws) Then ws.Activate

    Application.ScreenUpdating = False
    ws.Unprotect Password:=MK
    ws.Rows(DONG_FORM).Hidden = False
    CapNhatDong ws
    HienNutForm ws, True
    ws.Protect Password:=MK

    If ActiveWindow.Zoom <> ZOOM_FORM Then
        ZoomTruoc = ActiveWindow.Zoom
        ActiveWindow.Zoom = ZOOM_FORM
    End If
    ActiveWindow.ScrollColumn = 1
    ActiveWindow.ScrollRow = DONG_DAU
    ws.Cells(DongTrongDau(ws, UT1, UT2), C_TEN).Select
    Application.ScreenUpdating = True
End Sub

' Nut "DONG": an form, quay ve phieu (giu so lieu)
Public Sub DongGiayNguon()
    Dim ws As Worksheet
    Set ws = ThisWorkbook.Worksheets(1)
    Application.ScreenUpdating = False
    AnForm
    If ZoomTruoc > 0 And ZoomTruoc <> ZOOM_FORM Then
        ActiveWindow.Zoom = ZoomTruoc
    Else
        ActiveWindow.Zoom = ZOOM_PHIEU
    End If
    ActiveWindow.ScrollRow = 1
    ActiveWindow.ScrollColumn = 1
    ws.Range("C11").Select
    Application.ScreenUpdating = True
End Sub

' An form (Module5 goi truoc khi tao file moi)
Public Sub AnForm()
    Dim ws As Worksheet
    Set ws = ThisWorkbook.Worksheets(1)
    ws.Unprotect Password:=MK
    HienNutForm ws, False
    ws.Rows(DONG_FORM).Hidden = True
    ws.Protect Password:=MK
End Sub

' Nut "SUA NGAY": go ngay khac; de trong = ve N+2
Public Sub SuaNgay()
    Dim ws As Worksheet, wsIn As Worksheet
    Dim KetQua As Variant
    Dim s As String
    Dim Ngay As Date

    Set ws = ThisWorkbook.Worksheets(1)
    Set wsIn = ThisWorkbook.Worksheets(2)

    KetQua = Application.InputBox("Nhập ngày quét (ngày/tháng/năm), ví dụ: 09/12/2026" & vbCrLf & _
                                  "Để trống rồi bấm OK = quay về N+2 tự động.", "Sửa ngày quét", _
                                  Format(ws.Range(O_NGAY).Value, "dd/mm/yyyy"), Type:=2)
    If VarType(KetQua) = vbBoolean Then Exit Sub
    s = Trim$(CStr(KetQua))

    If Len(s) > 0 Then
        If Not DocNgay(s, Ngay) Then
            HopThongBao "Ngày """ & s & """ không đúng." & vbCrLf & "Gõ theo kiểu ngày/tháng/năm, ví dụ: 09/12/2026", "Sai ngày", 48
            Exit Sub
        End If
    End If

    Application.EnableEvents = False
    wsIn.Unprotect Password:=MK
    If Len(s) = 0 Then
        wsIn.Range(P_NGAY_SUA).ClearContents
    Else
        wsIn.Range(P_NGAY_SUA).Value = Ngay
    End If
    wsIn.Protect Password:=MK

    ws.Unprotect Password:=MK
    With ws.Range(O_NGAY).MergeArea.Interior
        If Len(s) = 0 Then
            .Color = RGB(255, 255, 255)
        Else
            .Color = RGB(255, 204, 153)      ' cam nhat = da sua tay
        End If
    End With
    ws.Protect Password:=MK
    Application.EnableEvents = True
    ws.Calculate
End Sub

' Nut "XOA": xoa ten nguon + so que + ghi chu
Public Sub XoaGiayNguon()
    Dim ws As Worksheet
    If HopThongBao("Xóa hết nguồn, số que và ghi chú trên Giấy Nguồn?" & vbCrLf & vbCrLf & _
                   "Chọn Yes để XÓA, No để giữ lại.", "Xóa Số Liệu", 32 + 4 + 256) <> 6 Then Exit Sub
    Set ws = ThisWorkbook.Worksheets(1)
    Application.EnableEvents = False
    Application.ScreenUpdating = False
    ws.Unprotect Password:=MK
    ws.Range(VUNG_NHAP_UT).ClearContents
    ws.Range(VUNG_NHAP_DP).ClearContents
    CapNhatDong ws
    ws.Protect Password:=MK
    Application.ScreenUpdating = True
    Application.EnableEvents = True
    ws.Cells(UT1, C_TEN).Select
End Sub

' Nut "IN NGAY": in thang ra may in mac dinh
Public Sub InNgay()
    Dim ws As Worksheet, wsIn As Worksheet
    Dim nUT As Long, nDP As Long
    Dim Tong As Double

    Set ws = ThisWorkbook.Worksheets(1)
    Set wsIn = ThisWorkbook.Worksheets(2)
    ws.Calculate

    If DemDong(ws, UT1, UT2) + DemDong(ws, DP1, DP2) = 0 Then
        HopThongBao "Chưa nhập nguồn nào.", "Giấy Nguồn", 48
        Exit Sub
    End If

    Application.ScreenUpdating = False
    Application.EnableEvents = False

    wsIn.Unprotect Password:=MK
    wsIn.Rows("1:50").Hidden = False
    wsIn.Range("B" & P_UT1 & ":E" & P_UT2).ClearContents
    wsIn.Range("B" & P_DP1 & ":E" & P_DP2).ClearContents

    nUT = ChepBang(ws, UT1, UT2, wsIn, P_UT1, Tong)
    nDP = ChepBang(ws, DP1, DP2, wsIn, P_DP1, Tong)

    ' An dong trong
    If nUT = 0 Then
        wsIn.Rows("4:" & P_UT2).Hidden = True
    ElseIf nUT < (P_UT2 - P_UT1 + 1) Then
        wsIn.Rows((P_UT1 + nUT) & ":" & P_UT2).Hidden = True
    End If
    If nDP = 0 Then
        wsIn.Rows("26:" & P_DP2).Hidden = True
    ElseIf nDP < (P_DP2 - P_DP1 + 1) Then
        wsIn.Rows((P_DP1 + nDP) & ":" & P_DP2).Hidden = True
    End If
    wsIn.Range(P_TONG).Value = Tong
    wsIn.Calculate
    wsIn.Protect Password:=MK
    Application.EnableEvents = True

    ' In: phai mo tam sheet an (khoa cau truc file) roi an lai
    On Error GoTo LoiIn
    If ThisWorkbook.ProtectStructure Then ThisWorkbook.Unprotect Password:=MK
    wsIn.Visible = xlSheetVisible
    wsIn.PrintOut Copies:=1
    wsIn.Visible = xlSheetVeryHidden
    ThisWorkbook.Protect MK, True
    On Error GoTo 0

    ws.Activate
    Application.ScreenUpdating = True
    DongGiayNguon
    Exit Sub

LoiIn:
    Dim SoLoi As Long, MoTa As String
    SoLoi = Err.Number: MoTa = Err.Description
    On Error Resume Next
    wsIn.Visible = xlSheetVeryHidden
    ThisWorkbook.Protect MK, True
    ws.Activate
    On Error GoTo 0
    Application.ScreenUpdating = True
    HopThongBao "Không in được. Kiểm tra máy in mặc định." & vbCrLf & "(" & SoLoi & ": " & MoTa & ")", "Lỗi In", 16
End Sub

' ================= GOI TU Sheet1 (Worksheet_Change) =================
' Go xong 1 o trong form -> hien dong moi + nhay o: Nguon -> So que -> Ghi chu -> dong sau
Public Sub FormThayDoi(ByVal Target As Range)
    Dim ws As Worksheet
    Dim r As Long, c As Long, CuoiBang As Long

    Set ws = Target.Worksheet
    r = Target.Cells(1, 1).Row
    c = Target.Cells(1, 1).Column

    If r >= UT1 And r <= UT2 Then
        CuoiBang = UT2
    ElseIf r >= DP1 And r <= DP2 Then
        CuoiBang = DP2
    Else
        Exit Sub
    End If

    On Error GoTo Xong
    Application.EnableEvents = False
    ws.Unprotect Password:=MK
    CapNhatDong ws
    ws.Protect Password:=MK

    ' Chi nhay o khi go vao 1 o (khong phai dan/xoa nhieu o)
    If Target.Address = Target.Cells(1, 1).MergeArea.Address And Len(CStr(Target.Cells(1, 1).Value)) > 0 Then
        Select Case c
            Case C_TEN: ws.Cells(r, C_QUE).Select
            Case C_QUE: ws.Cells(r, C_GC).Select
            Case C_GC
                If r < CuoiBang Then ws.Cells(r + 1, C_TEN).Select
        End Select
    End If
Xong:
    Application.EnableEvents = True
End Sub

' ================= HAM PHU =================

' Hien dong 1..(dong co du lieu cuoi + 1) cua moi bang, an phan con lai (sheet phai dang mo khoa)
Private Sub CapNhatDong(ws As Worksheet)
    HienDongBang ws, UT1, UT2
    HienDongBang ws, DP1, DP2
End Sub

Private Sub HienDongBang(ws As Worksheet, ByVal r1 As Long, ByVal r2 As Long)
    Dim r As Long, Cuoi As Long, HienDen As Long
    Cuoi = r1 - 1
    For r = r1 To r2
        If CoDuLieu(ws, r) Then Cuoi = r
    Next r
    HienDen = Cuoi + 1
    If HienDen < r1 Then HienDen = r1
    If HienDen > r2 Then HienDen = r2
    ws.Rows(r1 & ":" & HienDen).Hidden = False
    If HienDen < r2 Then ws.Rows((HienDen + 1) & ":" & r2).Hidden = True
End Sub

Private Function CoDuLieu(ws As Worksheet, ByVal r As Long) As Boolean
    CoDuLieu = Len(Trim$(CStr(ws.Cells(r, C_TEN).Value))) > 0 Or _
               Len(Trim$(CStr(ws.Cells(r, C_QUE).Value))) > 0 Or _
               Len(Trim$(CStr(ws.Cells(r, C_GC).Value))) > 0
End Function

Private Function DemDong(ws As Worksheet, ByVal r1 As Long, ByVal r2 As Long) As Long
    Dim r As Long
    For r = r1 To r2
        If CoDuLieu(ws, r) Then DemDong = DemDong + 1
    Next r
End Function

' Dong dau tien con trong cua bang (de dat con tro khi mo form)
Private Function DongTrongDau(ws As Worksheet, ByVal r1 As Long, ByVal r2 As Long) As Long
    Dim r As Long
    For r = r1 To r2
        If Not CoDuLieu(ws, r) Then
            DongTrongDau = r
            Exit Function
        End If
    Next r
    DongTrongDau = r2
End Function

' Chep cac dong co du lieu sang sheet in (danh lai STT 1,2,3...). Tra ve so dong da chep.
Private Function ChepBang(ws As Worksheet, ByVal r1 As Long, ByVal r2 As Long, _
                          wsIn As Worksheet, ByVal pDau As Long, ByRef Tong As Double) As Long
    Dim r As Long, k As Long, Que As Variant
    For r = r1 To r2
        If CoDuLieu(ws, r) Then
            wsIn.Cells(pDau + k, 2).Value = k + 1
            wsIn.Cells(pDau + k, 3).Value = ws.Cells(r, C_TEN).Value
            Que = ws.Cells(r, C_QUE).Value
            If IsNumeric(Que) And Len(CStr(Que)) > 0 Then
                wsIn.Cells(pDau + k, 4).Value = CDbl(Que)
                Tong = Tong + CDbl(Que)
            End If
            wsIn.Cells(pDau + k, 5).Value = ws.Cells(r, C_GC).Value
            k = k + 1
        End If
    Next r
    ChepBang = k
End Function

Private Sub HienNutForm(ws As Worksheet, ByVal Hien As Boolean)
    Dim i As Long
    For i = 1 To ws.Shapes.Count
        If Left$(ws.Shapes(i).Name, Len(TIEN_TO_NUT)) = TIEN_TO_NUT Then ws.Shapes(i).Visible = Hien
    Next i
End Sub

' Doc "dd/mm/yyyy" (cung nhan dau - hoac .). Nam 2 so -> 20xx.
Private Function DocNgay(ByVal s As String, ByRef Ngay As Date) As Boolean
    Dim p() As String
    Dim d As Long, m As Long, y As Long
    s = Replace(Replace(s, "-", "/"), ".", "/")
    p = Split(s, "/")
    If UBound(p) <> 2 Then Exit Function
    If Not (IsNumeric(p(0)) And IsNumeric(p(1)) And IsNumeric(p(2))) Then Exit Function
    d = CLng(p(0)): m = CLng(p(1)): y = CLng(p(2))
    If y < 100 Then y = y + 2000
    If m < 1 Or m > 12 Or d < 1 Or d > 31 Or y < 2000 Or y > 2100 Then Exit Function
    Ngay = DateSerial(y, m, d)
    If Day(Ngay) <> d Then Exit Function       ' vd 31/02 -> sai
    DocNgay = True
End Function

Private Function HopThongBao(ByVal NoiDung As String, ByVal TieuDe As String, ByVal Kieu As Long) As Long
    HopThongBao = MessageBoxW(Application.hWnd, StrPtr(NoiDung), StrPtr(TieuDe), Kieu)
End Function
