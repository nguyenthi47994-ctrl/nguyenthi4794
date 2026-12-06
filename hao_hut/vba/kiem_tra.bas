' --- CHI DUNG KHI KIEM TRA BANG LIBREOFFICE (build.py --test). KHONG dua cho Thi ---
Public Sub T_Bat(ByVal dapAn As Long, ByVal hangDoi As String, ByVal matKhau As String)
    mTuTraLoi = True
    mDapAn = dapAn
    mHangDoi = hangDoi
    mMatKhau = matKhau
    mPwWb = matKhau
    mPwTk = matKhau
    mNhatKy = ""
End Sub

Public Function T_NhatKy() As String
    T_NhatKy = mNhatKy
End Function

Public Function T_SoKhoi() As Long
    T_SoKhoi = SoKhoi(ThisWorkbook.Worksheets(TenThongKe()))
End Function

Public Function T_TenKhoi(ByVal k As Long) As String
    T_TenKhoi = TenSheetKhoi(ThisWorkbook.Worksheets(TenThongKe()), k)
End Function

Public Function T_Hoa(ByVal s As String) As String
    T_Hoa = HoaChu(s)
End Function
