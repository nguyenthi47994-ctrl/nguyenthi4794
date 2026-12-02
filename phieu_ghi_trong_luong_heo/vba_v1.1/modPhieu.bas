Attribute VB_Name = "modPhieu"
Option Explicit
' ============================================================
' PHIEU GHI TRONG LUONG NHAP HEO - macro chinh
' Phien ban: v1.1
' ============================================================

Public Const PHIEN_BAN As String = "v1.1a"
Private Const MAT_KHAU As String = "TOTS"
Private Const TEN_FLAG As String = "LaFileMau"
Public Const KG_MIN As Double = 20.1
Public Const KG_MAX As Double = 60.1

' ---------- Mau sac dung chung ----------
Public Function MauCanhBao() As Long
    MauCanhBao = RGB(237, 125, 49)
End Function
Public Function MauThongTin() As Long
    MauThongTin = RGB(31, 78, 121)
End Function
Public Function MauLoi() As Long
    MauLoi = RGB(192, 0, 0)
End Function

' ---------- Ghi loi ra log.txt (cung thu muc voi file) ----------
Public Sub GhiLog(ByVal noiDung As String)
    Dim n As Integer
    On Error Resume Next
    n = FreeFile
    Open ThisWorkbook.Path & Application.PathSeparator & "log.txt" For Append As #n
    Print #n, Format(Now, "yyyy-mm-dd hh:nn:ss") & " | " & PHIEN_BAN & " | " & noiDung
    Close #n
End Sub

' ---------- Hop thoai dep (thay MsgBox) ----------
' Tra ve True neu bam nut thu nhat, False neu bam nut thu hai / dong
Public Function HoiXacNhan(ByVal tieuDe As String, ByVal noiDung As String, _
        ByVal nutCo As String, ByVal nutKhong As String, Optional ByVal mau As Long = -1) As Boolean
    Dim f As frmCanhBao
    If mau = -1 Then mau = MauThongTin()
    Set f = New frmCanhBao
    f.Cau tieuDe, noiDung, nutCo, nutKhong, mau
    f.Show
    HoiXacNhan = f.KetQua
    Unload f
End Function

Public Sub ThongBao(ByVal tieuDe As String, ByVal noiDung As String, Optional ByVal mau As Long = -1)
    Dim kq As Boolean
    kq = HoiXacNhan(tieuDe, noiDung, ChrW(272) & ChrW(211) & "NG", "", mau)
End Sub

' ---------- Lam sach ten file ----------
Private Function LamSachTen(ByVal s As String) As String
    Dim k As Variant
    s = Trim(s)
    For Each k In Array("\", "/", ":", "*", "?", """", "<", ">", "|")
        s = Replace(s, k, "")
    Next k
    s = Trim(s)
    If Len(s) > 60 Then s = Trim(Left(s, 60))
    LamSachTen = s
End Function

' ---------- Co danh dau "day la file mau" ----------
Public Function LaFileMau() As Boolean
    Dim n As Name
    On Error Resume Next
    Set n = ThisWorkbook.Names(TEN_FLAG)
    LaFileMau = (Not n Is Nothing)
End Function

' Chay 1 LAN tren file mau de danh dau (xem HUONG_DAN)
Public Sub DanhDauFileMau()
    On Error Resume Next
    ThisWorkbook.Names(TEN_FLAG).Delete
    On Error GoTo 0
    ThisWorkbook.Names.Add Name:=TEN_FLAG, RefersTo:="=TRUE", Visible:=False
    ThongBao ChrW(272) & ChrW(195) & " " & ChrW(272) & ChrW(193) & "NH D" & ChrW(7844) & "U FILE M" & ChrW(7850) & "U", "File n" & ChrW(224) & "y " & ChrW(273) & ChrW(227) & " " & ChrW(273) & ChrW(432) & ChrW(7907) & "c " & ChrW(273) & ChrW(225) & "nh d" & ChrW(7845) & "u l" & ChrW(224) & " FILE M" & ChrW(7850) & "U." & vbCrLf & _
        "H" & ChrW(227) & "y l" & ChrW(432) & "u file (Ctrl+S). T" & ChrW(7915) & " l" & ChrW(7847) & "n m" & ChrW(7903) & " sau, file s" & ChrW(7869) & " t" & ChrW(7921) & " h" & ChrW(7887) & "i ch" & ChrW(7885) & "n lo" & ChrW(7841) & "i h" & ChrW(224) & "ng."
End Sub

' Go danh dau (khi can sua file mau)
Public Sub BoDanhDauFileMau()
    On Error Resume Next
    ThisWorkbook.Names(TEN_FLAG).Delete
End Sub

' Workbook_Open goi vao day (tre 1 giay cho Excel mo xong)
Public Sub KhoiDongFileMau()
    If LaFileMau() Then TaoPhieuMoi
End Sub

' ---------- TAO PHIEU MOI ----------
Public Sub TaoPhieuMoi()
    Dim f As frmChonLoai
    Dim loai As String
    Dim ngayDem As Date, ngayRang As Date
    Dim chuoi As String, tenFile As String, duongDan As String, thuMucSL As String
    Dim ws As Worksheet, cuJ1 As Variant
    Dim daKhoa As Boolean, daKhoaWb As Boolean, daLuu As Boolean, coFlag As Boolean, dangSua As Boolean
    Dim wb As Workbook, wbMoi As Workbook
    Dim fso As Object
    Dim loiSo As Long, loiMo As String

    On Error GoTo Loi

    ' 1. Hoi chon loai hang
    Set f = New frmChonLoai
    f.Show
    loai = LamSachTen(f.KetQua)
    Unload f
    If loai = "" Then Exit Sub

    ' 2. Tao ten file
    ngayDem = Date
    ngayRang = ngayDem + 1
    chuoi = ChrW(272) & ChrW(234) & "m " & Format(ngayDem, "dd") & "   " & _
            "R" & ChrW(7841) & "ng " & Format(ngayRang, "dd") & " " & _
            "Th" & ChrW(225) & "ng " & Format(ngayRang, "mm") & " " & _
            "n" & ChrW(259) & "m " & Format(ngayRang, "yyyy")
    tenFile = ChrW(272) & ChrW(234) & "m " & Format(ngayDem, "dd") & " R" & ChrW(7841) & "ng " & Format(ngayRang, "dd") & " - " & loai & ".xlsm"
    duongDan = ThisWorkbook.Path & Application.PathSeparator & tenFile

    ' 3. File cung ten dang mo trong Excel?
    For Each wb In Workbooks
        If StrComp(wb.Name, tenFile, vbTextCompare) = 0 Then
            ThongBao "FILE " & ChrW(272) & "ANG M" & ChrW(7902), "File """ & tenFile & """ " & ChrW(273) & "ang m" & ChrW(7903) & " trong Excel." & vbCrLf & vbCrLf & _
                "H" & ChrW(227) & "y " & ChrW(273) & ChrW(243) & "ng file " & ChrW(273) & ChrW(243) & " r" & ChrW(7891) & "i ch" & ChrW(7841) & "y l" & ChrW(7841) & "i.", MauCanhBao()
            Exit Sub
        End If
    Next wb

    ' 4. Trung ten -> hoi ghi de (co sao luu truoc)
    Set fso = CreateObject("Scripting.FileSystemObject")
    If fso.FileExists(duongDan) Then
        If Not HoiXacNhan("TR" & ChrW(217) & "NG T" & ChrW(202) & "N FILE", "File """ & tenFile & """ " & ChrW(273) & ChrW(227) & " c" & ChrW(243) & " trong th" & ChrW(432) & " m" & ChrW(7909) & "c." & vbCrLf & vbCrLf & _
                "B" & ChrW(7841) & "n c" & ChrW(243) & " mu" & ChrW(7889) & "n ghi " & ChrW(273) & ChrW(232) & " l" & ChrW(234) & "n file " & ChrW(273) & ChrW(243) & " kh" & ChrW(244) & "ng?" & vbCrLf & "(File c" & ChrW(361) & " s" & ChrW(7869) & " " & ChrW(273) & ChrW(432) & ChrW(7907) & "c sao l" & ChrW(432) & "u v" & ChrW(224) & "o th" & ChrW(432) & " m" & ChrW(7909) & "c SaoLuu)", _
                "GHI " & ChrW(272) & ChrW(200), "H" & ChrW(7910) & "Y", MauCanhBao()) Then Exit Sub
        thuMucSL = ThisWorkbook.Path & Application.PathSeparator & "SaoLuu"
        If Not fso.FolderExists(thuMucSL) Then fso.CreateFolder thuMucSL
        fso.CopyFile duongDan, thuMucSL & Application.PathSeparator & Format(Now, "yymmdd_hhnnss") & "_" & tenFile, True
        fso.DeleteFile duongDan, True
    End If

    ' 5. Ghi ngay vao ban sao (file mau giu nguyen)
    Set ws = ThisWorkbook.Worksheets(1)
    daLuu = ThisWorkbook.Saved
    coFlag = LaFileMau()
    daKhoa = ws.ProtectContents
    daKhoaWb = ThisWorkbook.ProtectStructure
    cuJ1 = ws.Range("J1").Value
    dangSua = True
    If daKhoa Then ws.Unprotect MAT_KHAU
    If daKhoaWb Then ThisWorkbook.Unprotect MAT_KHAU
    ws.Range("J1").Value = chuoi
    If coFlag Then ThisWorkbook.Names(TEN_FLAG).Delete

    ThisWorkbook.SaveCopyAs duongDan

    If coFlag Then ThisWorkbook.Names.Add Name:=TEN_FLAG, RefersTo:="=TRUE", Visible:=False
    ws.Range("J1").Value = cuJ1
    If daKhoa Then ws.Protect MAT_KHAU
    If daKhoaWb Then ThisWorkbook.Protect MAT_KHAU, True, False
    ThisWorkbook.Saved = daLuu
    dangSua = False

    ' 6. Mo file moi, dong file mau (neu file mau chua bi sua)
    Set wbMoi = Workbooks.Open(duongDan)
    wbMoi.Activate
    ' File moi: mo khoa hoan toan (sheet + cau truc) de sua thoai mai
    On Error Resume Next
    wbMoi.Worksheets(1).Unprotect MAT_KHAU
    wbMoi.Unprotect MAT_KHAU
    wbMoi.Save
    On Error GoTo Loi
    GhiLog "Tao phieu: " & tenFile
    If coFlag And daLuu Then ThisWorkbook.Close SaveChanges:=False
    Exit Sub

Loi:
    loiSo = Err.Number
    loiMo = Err.Description
    If dangSua Then
        On Error Resume Next
        If coFlag Then ThisWorkbook.Names.Add Name:=TEN_FLAG, RefersTo:="=TRUE", Visible:=False
        ws.Range("J1").Value = cuJ1
        If daKhoa Then ws.Protect MAT_KHAU
        If daKhoaWb Then ThisWorkbook.Protect MAT_KHAU, True, False
        ThisWorkbook.Saved = daLuu
    End If
    GhiLog "LOI TaoPhieuMoi " & loiSo & ": " & loiMo
    ThongBao "L" & ChrW(7894) & "I T" & ChrW(7840) & "O FILE", "Kh" & ChrW(244) & "ng t" & ChrW(7841) & "o " & ChrW(273) & ChrW(432) & ChrW(7907) & "c file m" & ChrW(7899) & "i." & vbCrLf & _
        "Ki" & ChrW(7875) & "m tra " & ChrW(273) & ChrW(432) & ChrW(7901) & "ng d" & ChrW(7851) & "n / quy" & ChrW(7873) & "n ghi v" & ChrW(224) & "o th" & ChrW(432) & " m" & ChrW(7909) & "c:" & vbCrLf & duongDan & vbCrLf & vbCrLf & _
        "(" & loiSo & ": " & loiMo & ")", MauLoi()
End Sub

' ---------- KIEM TRA SO KG NHAP VAO (goi tu Sheet1) ----------
Public Sub XuLyNhap(ByVal Target As Range)
    Dim ws As Worksheet
    Dim giaTri As Double
    Dim giuLai As Boolean

    On Error GoTo Loi
    If Target.CountLarge > 1 Then Exit Sub
    Set ws = Target.Worksheet
    If Intersect(Target, ws.Range("C11:M46,O11:Y34")) Is Nothing Then Exit Sub
    If IsEmpty(Target.Value) Then Exit Sub
    If Not IsNumeric(Target.Value) Then Exit Sub

    Application.EnableEvents = False
    giaTri = CDbl(Target.Value)

    ' Nhap 325 -> 32.5
    If giaTri >= 200 And giaTri <= 999 Then
        giaTri = giaTri / 10
        Target.Value = giaTri
    End If

    If giaTri < KG_MIN Or giaTri > KG_MAX Then
        giuLai = HoiXacNhan("C" & ChrW(7842) & "NH B" & ChrW(193) & "O", _
            "S" & ChrW(7889) & " kg b" & ChrW(7841) & "n v" & ChrW(7915) & "a nh" & ChrW(7853) & "p (" & giaTri & ") ngo" & ChrW(224) & "i kho" & ChrW(7843) & "ng " & KG_MIN & " - " & KG_MAX & "!" & vbCrLf & vbCrLf & _
            "B" & ChrW(7845) & "m TI" & ChrW(7870) & "P T" & ChrW(7908) & "C " & ChrW(273) & ChrW(7875) & " gi" & ChrW(7919) & " s" & ChrW(7889) & " n" & ChrW(224) & "y." & vbCrLf & "B" & ChrW(7845) & "m X" & ChrW(211) & "A S" & ChrW(7888) & " N" & ChrW(192) & "Y " & ChrW(273) & ChrW(7875) & " nh" & ChrW(7853) & "p l" & ChrW(7841) & "i.", _
            "TI" & ChrW(7870) & "P T" & ChrW(7908) & "C", "X" & ChrW(211) & "A S" & ChrW(7888) & " N" & ChrW(192) & "Y", MauCanhBao())
        If Not giuLai Then
            Target.ClearContents
            Target.Select
        End If
    End If

    Application.EnableEvents = True
    Exit Sub

Loi:
    Application.EnableEvents = True
    GhiLog "LOI XuLyNhap " & Err.Number & ": " & Err.Description
End Sub
