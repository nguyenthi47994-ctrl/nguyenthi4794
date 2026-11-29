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
    Set col = GomDuLieu(ThisWorkbook)
    Print #f, "T8 gom: " & col.Count & " ngay"
    ChuyenThang ThisWorkbook, col, 12, 2026, 5
    Print #f, "T9 chuyen thang xong: C2=" & ThisWorkbook.Worksheets(«Phân công tuần»).Range("C2").Value
    Close #f
End Sub
