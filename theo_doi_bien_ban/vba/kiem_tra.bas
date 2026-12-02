' --- CHI DUNG KHI KIEM TRA BANG LIBREOFFICE (build.py --test). KHONG dua cho Thi ---
Public Sub T_Bat(ByVal dapAn As Long, ByVal dapAnChu As String, ByVal matKhau As String, ByVal coMK As Boolean)
    mTuTraLoi = True
    mDapAn = dapAn
    mDapAnChu = dapAnChu
    mMatKhau = matKhau
    mCoMatKhau = coMK
    mNhatKy = ""
End Sub

Public Function T_NhatKy() As String
    T_NhatKy = mNhatKy
End Function

Public Function T_Dong(ByVal r As Long) As String
    Dim ws As Worksheet, c As Long, s As String
    Set ws = LaySheet()
    For c = 1 To 10
        s = s & CStr(ws.Cells(r, c).Value) & "|"
    Next c
    T_Dong = s
End Function

Public Function T_An() As String
    Dim ws As Worksheet, r As Long, s As String
    Set ws = LaySheet()
    For r = HANG_DAU To HANG_CUOI
        If ws.Rows(r).Hidden Then s = s & r & ","
    Next r
    T_An = s
End Function

Public Function T_KhoaSheet() As Boolean
    T_KhoaSheet = LaySheet().ProtectContents
End Function

Public Function T_Cuoi() As Long
    T_Cuoi = CuoiBang(LaySheet())
End Function
