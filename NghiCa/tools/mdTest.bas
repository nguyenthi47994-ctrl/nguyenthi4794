Attribute VB_Name = "mdTest"
Option Explicit
Public Sub ChayTest()
    Dim f As Integer, kq As String, ds As Worksheet, pc As Worksheet, r As Long, rHuy As Long, rTest As Long
    f = FreeFile
    Open ThisWorkbook.Path & Application.PathSeparator & "ketqua_test.txt" For Output As #f
    Set ds = ThisWorkbook.Worksheets(«Danh sách»)
    Set pc = ThisWorkbook.Worksheets(«Phân công tuần»)
    kq = ThemNguoi(True, «Nguyễn Văn Test», "Test", "3")
    Print #f, "T1 them: [" & kq & "]"
    Print #f, "T1c Tong hop dong moi: an=" & ThisWorkbook.Worksheets(«Tổng hợp»).Rows({TH_R1} + 20).Hidden & " ten=" & ThisWorkbook.Worksheets(«Tổng hợp»).Cells({TH_R1} + 20, {TH_CK}).Value
    Print #f, "T1b Lich dong moi: an=" & ThisWorkbook.Worksheets(«Lịch nghỉ ca»).Rows({L_K1} + 20).Hidden & " ten=" & ThisWorkbook.Worksheets(«Lịch nghỉ ca»).Cells({L_K1} + 20, {L_TEN}).Value
    kq = ThemNguoi(True, "X", «Bằng», "")
    Print #f, "T2 trung bao loi: " & (kq <> "")
    kq = ThemNguoi(False, "Y", "Zz", "9")
    Print #f, "T3 tuan sai bao loi: " & (kq <> "")
    For r = {DS_K1} To {DS_K2}
        If ds.Cells(r, 3).Value = "Test" Then rTest = r
        If ds.Cells(r, 3).Value = "Huy" Then rHuy = r
    Next r
    Print #f, "T4 dong Test=" & rTest & " tu=" & ds.Cells(rTest, 4).Value & " dongHuy=" & rHuy
    pc.Cells({TOP} + 6 * {BLOCK} + 3, 3).Value = "Test"
    pc.Cells({TOP} + 6 * {BLOCK} + 4, 3).Value = "Huy"
    Print #f, "T5 dem=" & DemTrongLich(rTest)
    kq = XoaNguoi(rTest, True, "")
    Print #f, "T6 xoa han: [" & kq & "] o1=" & pc.Cells({TOP} + 6 * {BLOCK} + 3, 3).Value & " o2=[" & pc.Cells({TOP} + 6 * {BLOCK} + 4, 3).Value & "] B26=[" & ds.Cells(rTest, 3).Value & "]"
    Print #f, "T6b Tong hop sau xoa: an=" & ThisWorkbook.Worksheets(«Tổng hợp»).Rows({TH_R1} + 20).Hidden
    kq = XoaNguoi(rHuy, False, "4")
    Print #f, "T7 nghi viec: [" & kq & "] den=" & ds.Cells(rHuy, 5).Value
    kq = XoaNguoi(rHuy, False, "9")
    Print #f, "T7b tuan sai bao loi: " & (kq <> "")
    Dim col As Collection
    On Error Resume Next
    DenTuanKe
    Print #f, "T0 den tuan ke loi=" & Err.Number & " " & Err.Description
    Err.Clear
    Print #f, "T0b o chon: " & Selection.Address & " loi=" & Err.Number
    Err.Clear
    On Error GoTo 0
    pc.Unprotect "040794"
    ds.Unprotect "040794"
    pc.Cells({TOP} + 5 * {BLOCK} + 3, 8).Interior.Color = RGB(255, 0, 0)
    pc.Cells({TOP} + 5 * {BLOCK} + 3, 8).Font.Strikethrough = True
    ds.Cells(6, 2).Interior.Color = RGB(255, 0, 0)
    Print #f, "T7c to mau thu: " & pc.Cells({TOP} + 5 * {BLOCK} + 3, 8).Interior.Color
    Set col = GomDuLieu(ThisWorkbook)
    Print #f, "T8 gom: " & col.Count & " ngay"
    On Error Resume Next
    ChuyenThang ThisWorkbook, col, 12, 2026, 5
    Print #f, "T8b loi chuyen thang: " & Err.Number & " " & Err.Description & " | dong loi " & Erl
    Err.Clear
    On Error GoTo 0
    Print #f, "T9 chuyen thang xong: C2=" & ThisWorkbook.Worksheets(«Phân công tuần»).Range("C2").Value
    Print #f, "T10 mau o tuan cu (237,237,237=" & RGB(237, 237, 237) & "): " & pc.Cells({TOP} + 3, 8).Interior.Color & " gach=" & pc.Cells({TOP} + 3, 8).Font.Strikethrough & " ten=" & pc.Cells({TOP} + 3, 8).Value
    Print #f, "T11 mau DS (" & RGB(255, 242, 204) & "): " & ds.Cells(6, 2).Interior.Color
    Print #f, "T12 khoa: PC=" & pc.ProtectContents & " DS=" & ds.ProtectContents & " Lich=" & ThisWorkbook.Worksheets(«Lịch nghỉ ca»).ProtectContents
    Close #f
End Sub
