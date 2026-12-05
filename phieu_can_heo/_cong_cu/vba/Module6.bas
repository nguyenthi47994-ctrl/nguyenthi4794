' ===== Module6 - v1.2 : GIAY NGUON =====
' Sheet 2 "Giay Nguon": nhap thang ten nguon + so que, bam IN de xem truoc roi in A4.

#If VBA7 Then
    Private Declare PtrSafe Function MessageBoxW Lib "user32" (ByVal hWnd As LongPtr, ByVal lpText As LongPtr, ByVal lpCaption As LongPtr, ByVal uType As Long) As Long
#Else
    Private Declare Function MessageBoxW Lib "user32" (ByVal hWnd As Long, ByVal lpText As Long, ByVal lpCaption As Long, ByVal uType As Long) As Long
#End If

Private Const MK_SHEET As String = "TOTS"
Private Const VUNG_NHAP As String = "C8:D17,C20:D29"
Private Const VUNG_QUE As String = "D8:D17,D20:D29"

' Nut "IN GIAY NGUON" o sheet phieu
Public Sub MoGiayNguon()
    With SheetNguon
        .Activate
        .Range("C8").Select
    End With
End Sub

' Nut "QUAY LAI PHIEU"
Public Sub QuayLaiPhieu()
    ThisWorkbook.Worksheets(1).Activate
End Sub

' Nut "IN": xem truoc roi in
Public Sub InGiayNguon()
    Dim ws As Worksheet
    Dim Tong As Double

    Set ws = SheetNguon
    ws.Calculate
    Tong = Application.WorksheetFunction.Sum(ws.Range(VUNG_QUE))
    If Tong = 0 Then
        If HopThongBao("Chưa nhập số que nào." & vbCrLf & vbCrLf & "Vẫn muốn in không?", _
                       "Giấy Nguồn", 48 + 4 + 256) <> 6 Then Exit Sub
    End If
    ws.Activate
    ws.PrintPreview
End Sub

' Nut "XOA SO LIEU"
Public Sub XoaGiayNguon()
    Dim ws As Worksheet

    If HopThongBao("Xóa hết tên nguồn và số que trên Giấy Nguồn?" & vbCrLf & vbCrLf & _
                   "Chọn Yes để XÓA, No để giữ lại.", "Xóa Số Liệu", 32 + 4 + 256) <> 6 Then Exit Sub

    Set ws = SheetNguon
    ws.Unprotect Password:=MK_SHEET
    ws.Range(VUNG_NHAP).ClearContents
    ws.Protect Password:=MK_SHEET
    ws.Activate
    ws.Range("C8").Select
End Sub

Private Function SheetNguon() As Worksheet
    Set SheetNguon = ThisWorkbook.Worksheets(2)
End Function

Private Function HopThongBao(ByVal NoiDung As String, ByVal TieuDe As String, ByVal Kieu As Long) As Long
    HopThongBao = MessageBoxW(Application.hWnd, StrPtr(NoiDung), StrPtr(TieuDe), Kieu)
End Function
