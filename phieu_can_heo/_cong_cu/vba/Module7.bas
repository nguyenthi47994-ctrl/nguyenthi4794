' ===== Module7 - v1.4 : CANH BAO KG TO =====
' Sheet1 goi HoiCanhBaoKg khi so kg ngoai khoang.
' Ve bang do to o nua tren man hinh (de nhin ro) + hop Yes/No nho (giu phim Enter = No, Y/N nhu cu).
' Tra ve 6 = Yes (giu so), 7 = No (xoa).

#If VBA7 Then
    Private Declare PtrSafe Function MessageBoxW Lib "user32" (ByVal hWnd As LongPtr, ByVal lpText As LongPtr, ByVal lpCaption As LongPtr, ByVal uType As Long) As Long
#Else
    Private Declare Function MessageBoxW Lib "user32" (ByVal hWnd As Long, ByVal lpText As Long, ByVal lpCaption As Long, ByVal uType As Long) As Long
#End If

Private Const MK As String = "tots"
Private Const TIEN_TO As String = "cbKg_"
' Chi de hien chu (cach kiem that nam o Sheet1: duoi 20.1 hoac tren 60.1)
Private Const CHU_KHOANG As String = "20.1 - 60.1 kg"

Public Function HoiCanhBaoKg(ByVal Target As Range, ByVal Kg As Double) As Long
    Dim ws As Worksheet
    Dim CapNhatCu As Boolean
    Dim Msg As String

    Set ws = Target.Worksheet
    CapNhatCu = Application.ScreenUpdating

    On Error Resume Next
    VeBang ws, Target, Kg
    Application.ScreenUpdating = True
    DoEvents
    On Error GoTo 0

    Msg = "Yes = GIỮ SỐ " & Kg & "          No = XÓA, NHẬP LẠI"
    HoiCanhBaoKg = MessageBoxW(Application.hWnd, StrPtr(Msg), StrPtr("CẢNH BÁO SỐ KG"), 48 + 4 + 256)

    On Error Resume Next
    XoaBang ws
    If Not ws.ProtectContents Then ws.Protect Password:=MK     ' phong khi ve bang bi loi giua chung
    On Error GoTo 0
    Application.ScreenUpdating = CapNhatCu
End Function

Private Sub VeBang(ws As Worksheet, ByVal Target As Range, ByVal Kg As Double)
    Dim vr As Range
    Dim L As Double, T As Double, W As Double, H As Double, y As Double
    Dim s As Shape
    Dim ThongTinO As String

    XoaBang ws
    Set vr = ActiveWindow.VisibleRange
    ' Bang nam nua tren man hinh (hop Yes/No cua Windows hien o giua, ngay duoi bang)
    H = vr.Height * 0.44
    W = H * 1.4
    If W > vr.Width * 0.85 Then W = vr.Width * 0.85
    L = vr.Left + (vr.Width - W) / 2
    T = vr.Top + vr.Height * 0.03

    ThongTinO = "Ô: " & Replace(Target.Cells(1, 1).Address, "$", "")
    If Target.Column >= 3 And Target.Column <= 25 And Target.Column <> 14 Then
        ThongTinO = ThongTinO & "   (Dây " & ws.Cells(10, Target.Column).Value & _
                    " – STT " & ws.Cells(Target.Row, IIf(Target.Column <= 13, 2, 14)).Value & ")"
    End If

    ws.Unprotect Password:=MK

    Set s = ws.Shapes.AddShape(5, L, T, W, H)
    s.Name = TIEN_TO & "Nen"
    s.Adjustments.Item(1) = 0.05
    s.Fill.ForeColor.RGB = RGB(255, 255, 255)
    s.Line.ForeColor.RGB = RGB(198, 40, 40)
    s.Line.Weight = H * 0.012 + 2
    s.Shadow.Visible = True

    y = T
    VeChu ws, "TieuDe", "CẢNH BÁO SỐ KG", L, y, W, H * 0.17, H * 0.095, RGB(198, 40, 40), RGB(255, 255, 255), True
    y = y + H * 0.2
    VeChu ws, "Nhan", "Số kg vừa nhập:", L, y, W, H * 0.1, H * 0.06, -1, RGB(0, 0, 0), True
    y = y + H * 0.1
    VeChu ws, "So", CStr(Kg), L, y, W, H * 0.36, H * 0.28, -1, RGB(198, 40, 40), True
    y = y + H * 0.36
    VeChu ws, "Khoang", "NGOÀI KHOẢNG " & CHU_KHOANG, L, y, W, H * 0.11, H * 0.06, -1, RGB(0, 0, 0), True
    y = y + H * 0.11
    VeChu ws, "O", ThongTinO, L, y, W, H * 0.09, H * 0.045, -1, RGB(60, 60, 60), False

    ws.Protect Password:=MK
End Sub

' 1 o chu (MauNen = -1 -> trong suot)
Private Sub VeChu(ws As Worksheet, ByVal Ma As String, ByVal Chu As String, ByVal L As Double, ByVal T As Double, _
              ByVal W As Double, ByVal H As Double, ByVal CoChu As Double, ByVal MauNen As Long, _
              ByVal MauChu As Long, ByVal Dam As Boolean)
    Dim s As Shape
    If CoChu > 400 Then CoChu = 400
    If CoChu < 8 Then CoChu = 8
    Set s = ws.Shapes.AddShape(1, L, T, W, H)
    s.Name = TIEN_TO & Ma
    If MauNen = -1 Then
        s.Fill.Visible = False
    Else
        s.Fill.ForeColor.RGB = MauNen
    End If
    s.Line.Visible = False
    With s.TextFrame2
        .VerticalAnchor = 3
        .WordWrap = False
        .MarginLeft = 0: .MarginRight = 0: .MarginTop = 0: .MarginBottom = 0
        With .TextRange
            .Text = Chu
            .Font.Name = "Arial"
            .Font.Size = CoChu
            .Font.Bold = Dam
            .Font.Fill.ForeColor.RGB = MauChu
            .ParagraphFormat.Alignment = 2
        End With
    End With
End Sub

Private Sub XoaBang(ws As Worksheet)
    Dim i As Long
    Dim DaMo As Boolean
    For i = ws.Shapes.Count To 1 Step -1
        If Left$(ws.Shapes(i).Name, Len(TIEN_TO)) = TIEN_TO Then
            If Not DaMo Then
                ws.Unprotect Password:=MK
                DaMo = True
            End If
            ws.Shapes(i).Delete
        End If
    Next i
    If DaMo Then ws.Protect Password:=MK
End Sub
