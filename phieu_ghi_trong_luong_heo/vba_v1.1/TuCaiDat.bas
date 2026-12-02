Attribute VB_Name = "TuCaiDat"
Option Explicit
' ============================================================
' TU CAI DAT macro Phieu ghi trong luong nhap heo - v1.1
' Chay 1 LAN: Alt+F8 > TuCaiDat > Run
' Can bat: File > Options > Trust Center > Trust Center Settings >
'          Macro Settings > "Trust access to the VBA project object model"
' ============================================================

#If VBA7 Then
    Private Declare PtrSafe Function MessageBoxW Lib "user32" (ByVal hWnd As LongPtr, ByVal lpText As LongPtr, ByVal lpCaption As LongPtr, ByVal uType As Long) As Long
#Else
    Private Declare Function MessageBoxW Lib "user32" (ByVal hWnd As Long, ByVal lpText As Long, ByVal lpCaption As Long, ByVal uType As Long) As Long
#End If

Private Function Hop(ByVal noiDung As String, ByVal tieuDe As String, ByVal kieu As Long) As Long
    Hop = MessageBoxW(0, StrPtr(noiDung), StrPtr(tieuDe), kieu)
End Function

Private Sub A(ByRef s As String, ByVal t As String)
    s = s & t & vbCrLf
End Sub

Private Sub ThemCode(ByVal vbc As Object, ByVal code As String)
    Dim cm As Object
    Set cm = vbc.CodeModule
    If cm.CountOfLines > 0 Then cm.DeleteLines 1, cm.CountOfLines
    cm.AddFromString code
    If InStr(1, cm.Lines(1, cm.CountOfLines), "Option Explicit", vbTextCompare) = 0 Then
        cm.InsertLines 1, "Option Explicit"
    End If
End Sub

Private Function TimThanhPhan(ByVal ten As String) As Object
    Dim x As Object
    On Error Resume Next
    Set x = ThisWorkbook.VBProject.VBComponents(ten)
    On Error GoTo 0
    Set TimThanhPhan = x
End Function

' dsCtl dang "Label:lblA;CommandButton:btn1;TextBox:txtX"
' Neu form da co thi dung lai (khong xoa / tao lai de tranh loi 75)
Private Function TaoForm(ByVal ten As String, ByVal dsCtl As String) As Object
    Dim frm As Object, d As Object, p As Variant, kv As Variant, c As Object
    Set frm = TimThanhPhan(ten)
    If frm Is Nothing Then
        Set frm = ThisWorkbook.VBProject.VBComponents.Add(3)
        frm.Name = ten
        frm.Properties("Width") = 340
        frm.Properties("Height") = 300
        frm.Properties("StartUpPosition") = 1
    End If
    Set d = frm.Designer
    For Each p In Split(dsCtl, ";")
        kv = Split(p, ":")
        Set c = Nothing
        On Error Resume Next
        Set c = d.Controls(kv(1))
        On Error GoTo 0
        If c Is Nothing Then
            Set c = d.Controls.Add("Forms." & kv(0) & ".1", kv(1), True)
            c.Left = 10: c.Top = 10: c.Width = 100: c.Height = 20
        End If
    Next p
    Set TaoForm = frm
End Function

Public Sub TuCaiDat()
    Dim vbp As Object, vbc As Object, i As Long, frm As Object
    Dim ws As Object, kq As Long, buoc As String

    On Error GoTo LoiTruyCap
    Set vbp = ThisWorkbook.VBProject
    i = vbp.VBComponents.Count
    On Error GoTo Loi

    kq = Hop("S" & ChrW(7869) & " c" & ChrW(224) & "i macro v1.1b v" & ChrW(224) & "o file n" & ChrW(224) & "y:" & vbCrLf & "- X" & ChrW(243) & "a Module1-4 c" & ChrW(361) & " (n" & ChrW(7871) & "u c" & ChrW(242) & "n), th" & ChrW(234) & "m / c" & ChrW(7853) & "p nh" & ChrW(7853) & "t modPhieu, 2 c" & ChrW(7917) & "a s" & ChrW(7893) & " ch" & ChrW(7885) & "n lo" & ChrW(7841) & "i h" & ChrW(224) & "ng / c" & ChrW(7843) & "nh b" & ChrW(225) & "o" & vbCrLf & "- Thay code ThisWorkbook v" & ChrW(224) & " Sheet1" & vbCrLf & vbCrLf & "B" & ChrW(7841) & "n " & ChrW(273) & ChrW(227) & " sao l" & ChrW(432) & "u file g" & ChrW(7889) & "c ch" & ChrW(432) & "a? B" & ChrW(7845) & "m Yes " & ChrW(273) & ChrW(7875) & " c" & ChrW(224) & "i, No " & ChrW(273) & ChrW(7875) & " h" & ChrW(7911) & "y.", "C" & ChrW(224) & "i " & ChrW(273) & ChrW(7863) & "t macro v1.1", 4 + 32 + 256)
    If kq <> 6 Then Exit Sub

    buoc = "xoa module cu"
    For i = vbp.VBComponents.Count To 1 Step -1
        Set vbc = vbp.VBComponents(i)
        If vbc.Type = 1 Then
            If Left(vbc.Name, 8) <> "TuCaiDat" And vbc.Name <> "modPhieu" Then vbp.VBComponents.Remove vbc
        End If
    Next i

    buoc = "them modPhieu"
    Set vbc = TimThanhPhan("modPhieu")
    If vbc Is Nothing Then
        Set vbc = vbp.VBComponents.Add(1)
        vbc.Name = "modPhieu"
    End If
    ThemCode vbc, Src_modPhieu()

    buoc = "them frmCanhBao"
    Set frm = TaoForm("frmCanhBao", "Label:lblBanner;Label:lblNoiDung;CommandButton:btnCo;CommandButton:btnKhong")
    ThemCode frm, Src_frmCanhBao()

    buoc = "them frmChonLoai"
    Set frm = TaoForm("frmChonLoai", "Label:lblTieuDe;Label:lblPhu;CommandButton:btn1;CommandButton:btn2;CommandButton:btn3;CommandButton:btn4;CommandButton:btn5;Label:lblTen;TextBox:txtTen;CommandButton:btnTao;CommandButton:btnHuy")
    ThemCode frm, Src_frmChonLoai()

    buoc = "code ThisWorkbook"
    ThemCode vbp.VBComponents(ThisWorkbook.CodeName), Src_ThisWB()

    buoc = "code Sheet1"
    Set ws = ThisWorkbook.Worksheets(1)
    ThemCode vbp.VBComponents(ws.CodeName), Src_Sheet1()

    buoc = "danh dau file mau"
    On Error Resume Next
    ThisWorkbook.Names("LaFileMau").Delete
    On Error GoTo Loi
    ThisWorkbook.Names.Add Name:="LaFileMau", RefersTo:="=TRUE", Visible:=False

    kq = Hop("C" & ChrW(224) & "i " & ChrW(273) & ChrW(7863) & "t xong!" & vbCrLf & vbCrLf & "1. B" & ChrW(7845) & "m Ctrl+S " & ChrW(273) & ChrW(7875) & " l" & ChrW(432) & "u (gi" & ChrW(7919) & " d" & ChrW(7841) & "ng .xlsm)." & vbCrLf & "2. " & ChrW(272) & ChrW(243) & "ng Excel, m" & ChrW(7903) & " l" & ChrW(7841) & "i file " & ChrW(273) & ChrW(7875) & " th" & ChrW(7917) & " h" & ChrW(7897) & "p ch" & ChrW(7885) & "n lo" & ChrW(7841) & "i h" & ChrW(224) & "ng." & vbCrLf & vbCrLf & "(C" & ChrW(243) & " th" & ChrW(7875) & " x" & ChrW(243) & "a module TuCaiDat sau khi c" & ChrW(224) & "i xong.)", "Ho" & ChrW(224) & "n t" & ChrW(7845) & "t", 64)
    Exit Sub

LoiTruyCap:
    kq = Hop("Excel ch" & ChrW(432) & "a cho ph" & ChrW(233) & "p c" & ChrW(224) & "i macro t" & ChrW(7921) & " " & ChrW(273) & ChrW(7897) & "ng." & vbCrLf & vbCrLf & "H" & ChrW(227) & "y b" & ChrW(7853) & "t: File > Options > Trust Center > Trust Center Settings > Macro Settings" & vbCrLf & "r" & ChrW(7891) & "i tick v" & ChrW(224) & "o ""Trust access to the VBA project object model"", b" & ChrW(7845) & "m OK." & vbCrLf & "Sau " & ChrW(273) & ChrW(243) & " ch" & ChrW(7841) & "y l" & ChrW(7841) & "i TuCaiDat.", "L" & ChrW(7895) & "i c" & ChrW(224) & "i " & ChrW(273) & ChrW(7863) & "t", 48)
    Exit Sub

Loi:
    kq = Hop("C" & ChrW(224) & "i " & ChrW(273) & ChrW(7863) & "t b" & ChrW(7883) & " l" & ChrW(7895) & "i " & ChrW(7903) & " b" & ChrW(432) & ChrW(7899) & "c: " & buoc & vbCrLf & "(" & Err.Number & ": " & Err.Description & ")" & vbCrLf & vbCrLf & "H" & ChrW(227) & "y ch" & ChrW(7909) & "p " & ChrW(7843) & "nh g" & ChrW(7917) & "i Claude. C" & ChrW(243) & " th" & ChrW(7875) & " m" & ChrW(7903) & " l" & ChrW(7841) & "i file sao l" & ChrW(432) & "u v" & ChrW(224) & " l" & ChrW(224) & "m l" & ChrW(7841) & "i.", "L" & ChrW(7895) & "i c" & ChrW(224) & "i " & ChrW(273) & ChrW(7863) & "t", 16)
End Sub

' ===== Noi dung code se cai (tu dong tao) =====
Private Function S_modPhieu_1() As String
    Dim s As String
    A s, "' ============================================================"
    A s, "' PHIEU GHI TRONG LUONG NHAP HEO - macro chinh"
    A s, "' Phien ban: v1.1"
    A s, "' ============================================================"
    A s, ""
    A s, "Public Const PHIEN_BAN As String = ""v1.1b"""
    A s, "Private Const MAT_KHAU As String = ""TOTS"""
    A s, "Private Const TEN_FLAG As String = ""LaFileMau"""
    A s, "Public Const KG_MIN As Double = 20.1"
    A s, "Public Const KG_MAX As Double = 60.1"
    A s, ""
    A s, "' ---------- Mau sac dung chung ----------"
    A s, "Public Function MauCanhBao() As Long"
    A s, "    MauCanhBao = RGB(237, 125, 49)"
    A s, "End Function"
    A s, "Public Function MauThongTin() As Long"
    A s, "    MauThongTin = RGB(31, 78, 121)"
    A s, "End Function"
    A s, "Public Function MauLoi() As Long"
    A s, "    MauLoi = RGB(192, 0, 0)"
    A s, "End Function"
    A s, ""
    A s, "' ---------- Ghi loi ra log.txt (cung thu muc voi file) ----------"
    A s, "Public Sub GhiLog(ByVal noiDung As String)"
    A s, "    Dim n As Integer"
    A s, "    On Error Resume Next"
    A s, "    n = FreeFile"
    A s, "    Open ThisWorkbook.Path & Application.PathSeparator & ""log.txt"" For Append As #n"
    A s, "    Print #n, Format(Now, ""yyyy-mm-dd hh:nn:ss"") & "" | "" & PHIEN_BAN & "" | "" & noiDung"
    A s, "    Close #n"
    A s, "End Sub"
    A s, ""
    A s, "' ---------- Hop thoai dep (thay MsgBox) ----------"
    A s, "' Tra ve True neu bam nut thu nhat, False neu bam nut thu hai / dong"
    A s, "Public Function HoiXacNhan(ByVal tieuDe As String, ByVal noiDung As String, _"
    A s, "        ByVal nutCo As String, ByVal nutKhong As String, Optional ByVal mau As Long = -1) As Boolean"
    A s, "    Dim f As frmCanhBao"
    A s, "    If mau = -1 Then mau = MauThongTin()"
    A s, "    Set f = New frmCanhBao"
    A s, "    f.Cau tieuDe, noiDung, nutCo, nutKhong, mau"
    A s, "    f.Show"
    A s, "    HoiXacNhan = f.KetQua"
    A s, "    Unload f"
    A s, "End Function"
    A s, ""
    A s, "Public Sub ThongBao(ByVal tieuDe As String, ByVal noiDung As String, Optional ByVal mau As Long = -1)"
    A s, "    Dim kq As Boolean"
    A s, "    kq = HoiXacNhan(tieuDe, noiDung, ChrW(272) & ChrW(211) & ""NG"", """", mau)"
    A s, "End Sub"
    A s, ""
    A s, "' ---------- Lam sach ten file ----------"
    A s, "Private Function LamSachTen(ByVal s As String) As String"
    A s, "    Dim k As Variant"
    A s, "    s = Trim(s)"
    A s, "    For Each k In Array(""\"", ""/"", "":"", ""*"", ""?"", """""""", ""<"", "">"", ""|"")"
    A s, "        s = Replace(s, k, """")"
    A s, "    Next k"
    A s, "    s = Trim(s)"
    A s, "    If Len(s) > 60 Then s = Trim(Left(s, 60))"
    A s, "    LamSachTen = s"
    S_modPhieu_1 = s
End Function

Private Function S_modPhieu_2() As String
    Dim s As String
    A s, "End Function"
    A s, ""
    A s, "' ---------- Co danh dau ""day la file mau"" ----------"
    A s, "Public Function LaFileMau() As Boolean"
    A s, "    Dim n As Name"
    A s, "    On Error Resume Next"
    A s, "    Set n = ThisWorkbook.Names(TEN_FLAG)"
    A s, "    LaFileMau = (Not n Is Nothing)"
    A s, "End Function"
    A s, ""
    A s, "' Chay 1 LAN tren file mau de danh dau (xem HUONG_DAN)"
    A s, "Public Sub DanhDauFileMau()"
    A s, "    On Error Resume Next"
    A s, "    ThisWorkbook.Names(TEN_FLAG).Delete"
    A s, "    On Error GoTo 0"
    A s, "    ThisWorkbook.Names.Add Name:=TEN_FLAG, RefersTo:=""=TRUE"", Visible:=False"
    A s, "    ThongBao ChrW(272) & ChrW(195) & "" "" & ChrW(272) & ChrW(193) & ""NH D"" & ChrW(7844) & ""U FILE M"" & ChrW(7850) & ""U"", ""File n"" & ChrW(224) & ""y "" & ChrW(273) & ChrW(227) & "" "" & ChrW(273) & ChrW(432) & ChrW(7907) & ""c "" & ChrW(273) & ChrW(225) & ""nh d"" & ChrW(7845) & ""u l"" & ChrW(224) & "" FILE M"" & ChrW(7850) & ""U."" & vbCrLf & _"
    A s, "        ""H"" & ChrW(227) & ""y l"" & ChrW(432) & ""u file (Ctrl+S). T"" & ChrW(7915) & "" l"" & ChrW(7847) & ""n m"" & ChrW(7903) & "" sau, file s"" & ChrW(7869) & "" t"" & ChrW(7921) & "" h"" & ChrW(7887) & ""i ch"" & ChrW(7885) & ""n lo"" & ChrW(7841) & ""i h"" & ChrW(224) & ""ng."""
    A s, "End Sub"
    A s, ""
    A s, "' Go danh dau (khi can sua file mau)"
    A s, "Public Sub BoDanhDauFileMau()"
    A s, "    On Error Resume Next"
    A s, "    ThisWorkbook.Names(TEN_FLAG).Delete"
    A s, "End Sub"
    A s, ""
    A s, "' Workbook_Open goi vao day (tre 1 giay cho Excel mo xong)"
    A s, "Public Sub KhoiDongFileMau()"
    A s, "    If LaFileMau() Then TaoPhieuMoi"
    A s, "End Sub"
    A s, ""
    A s, "' ---------- TAO PHIEU MOI ----------"
    A s, "Public Sub TaoPhieuMoi()"
    A s, "    Dim f As frmChonLoai"
    A s, "    Dim loai As String"
    A s, "    Dim ngayDem As Date, ngayRang As Date"
    A s, "    Dim chuoi As String, tenFile As String, duongDan As String, thuMucSL As String"
    A s, "    Dim ws As Worksheet, cuJ1 As Variant"
    A s, "    Dim daKhoa As Boolean, daKhoaWb As Boolean, daLuu As Boolean, coFlag As Boolean, dangSua As Boolean"
    A s, "    Dim wb As Workbook, wbMoi As Workbook"
    A s, "    Dim fso As Object"
    A s, "    Dim loiSo As Long, loiMo As String"
    A s, ""
    A s, "    On Error GoTo Loi"
    A s, ""
    A s, "    ' 1. Hoi chon loai hang"
    A s, "    Set f = New frmChonLoai"
    A s, "    f.Show"
    A s, "    loai = LamSachTen(f.KetQua)"
    A s, "    Unload f"
    A s, "    If loai = """" Then Exit Sub"
    A s, ""
    A s, "    ' 2. Tao ten file"
    A s, "    ngayDem = Date"
    A s, "    ngayRang = ngayDem + 1"
    A s, "    chuoi = ChrW(272) & ChrW(234) & ""m "" & Format(ngayDem, ""dd"") & ""   "" & _"
    A s, "            ""R"" & ChrW(7841) & ""ng "" & Format(ngayRang, ""dd"") & "" "" & _"
    A s, "            ""Th"" & ChrW(225) & ""ng "" & Format(ngayRang, ""mm"") & "" "" & _"
    A s, "            ""n"" & ChrW(259) & ""m "" & Format(ngayRang, ""yyyy"")"
    A s, "    tenFile = ChrW(272) & ChrW(234) & ""m "" & Format(ngayDem, ""dd"") & "" R"" & ChrW(7841) & ""ng "" & Format(ngayRang, ""dd"") & "" - "" & loai & "".xlsm"""
    S_modPhieu_2 = s
End Function

Private Function S_modPhieu_3() As String
    Dim s As String
    A s, "    duongDan = ThisWorkbook.Path & Application.PathSeparator & tenFile"
    A s, ""
    A s, "    ' 3. File cung ten dang mo trong Excel?"
    A s, "    For Each wb In Workbooks"
    A s, "        If StrComp(wb.Name, tenFile, vbTextCompare) = 0 Then"
    A s, "            ThongBao ""FILE "" & ChrW(272) & ""ANG M"" & ChrW(7902), ""File """""" & tenFile & """""" "" & ChrW(273) & ""ang m"" & ChrW(7903) & "" trong Excel."" & vbCrLf & vbCrLf & _"
    A s, "                ""H"" & ChrW(227) & ""y "" & ChrW(273) & ChrW(243) & ""ng file "" & ChrW(273) & ChrW(243) & "" r"" & ChrW(7891) & ""i ch"" & ChrW(7841) & ""y l"" & ChrW(7841) & ""i."", MauCanhBao()"
    A s, "            Exit Sub"
    A s, "        End If"
    A s, "    Next wb"
    A s, ""
    A s, "    ' 4. Trung ten -> hoi ghi de (co sao luu truoc)"
    A s, "    Set fso = CreateObject(""Scripting.FileSystemObject"")"
    A s, "    If fso.FileExists(duongDan) Then"
    A s, "        If Not HoiXacNhan(""TR"" & ChrW(217) & ""NG T"" & ChrW(202) & ""N FILE"", ""File """""" & tenFile & """""" "" & ChrW(273) & ChrW(227) & "" c"" & ChrW(243) & "" trong th"" & ChrW(432) & "" m"" & ChrW(7909) & ""c."" & vbCrLf & vbCrLf & _"
    A s, "                ""B"" & ChrW(7841) & ""n c"" & ChrW(243) & "" mu"" & ChrW(7889) & ""n ghi "" & ChrW(273) & ChrW(232) & "" l"" & ChrW(234) & ""n file "" & ChrW(273) & ChrW(243) & "" kh"" & ChrW(244) & ""ng?"" & vbCrLf & ""(File c"" & ChrW(361) & "" s"" & ChrW(7869) & "" "" & ChrW(273) & ChrW(432) & ChrW(7907) & ""c sao l"" & ChrW(432) & ""u v"" & ChrW(224) & ""o th"" & ChrW(432) & "" m"" & ChrW(7909) & ""c SaoLuu)"", _"
    A s, "                ""GHI "" & ChrW(272) & ChrW(200), ""H"" & ChrW(7910) & ""Y"", MauCanhBao()) Then Exit Sub"
    A s, "        thuMucSL = ThisWorkbook.Path & Application.PathSeparator & ""SaoLuu"""
    A s, "        If Not fso.FolderExists(thuMucSL) Then fso.CreateFolder thuMucSL"
    A s, "        fso.CopyFile duongDan, thuMucSL & Application.PathSeparator & Format(Now, ""yymmdd_hhnnss"") & ""_"" & tenFile, True"
    A s, "        fso.DeleteFile duongDan, True"
    A s, "    End If"
    A s, ""
    A s, "    ' 5. Ghi ngay vao ban sao (file mau giu nguyen)"
    A s, "    Set ws = ThisWorkbook.Worksheets(1)"
    A s, "    daLuu = ThisWorkbook.Saved"
    A s, "    coFlag = LaFileMau()"
    A s, "    daKhoa = ws.ProtectContents"
    A s, "    daKhoaWb = ThisWorkbook.ProtectStructure"
    A s, "    cuJ1 = ws.Range(""J1"").Value"
    A s, "    dangSua = True"
    A s, "    If daKhoa Then ws.Unprotect MAT_KHAU"
    A s, "    If daKhoaWb Then ThisWorkbook.Unprotect MAT_KHAU"
    A s, "    ws.Range(""J1"").Value = chuoi"
    A s, "    If coFlag Then ThisWorkbook.Names(TEN_FLAG).Delete"
    A s, ""
    A s, "    ThisWorkbook.SaveCopyAs duongDan"
    A s, ""
    A s, "    If coFlag Then ThisWorkbook.Names.Add Name:=TEN_FLAG, RefersTo:=""=TRUE"", Visible:=False"
    A s, "    ws.Range(""J1"").Value = cuJ1"
    A s, "    If daKhoa Then ws.Protect MAT_KHAU"
    A s, "    If daKhoaWb Then ThisWorkbook.Protect MAT_KHAU, True, False"
    A s, "    ThisWorkbook.Saved = daLuu"
    A s, "    dangSua = False"
    A s, ""
    A s, "    ' 6. Mo file moi, dong file mau (neu file mau chua bi sua)"
    A s, "    Set wbMoi = Workbooks.Open(duongDan)"
    A s, "    wbMoi.Activate"
    A s, "    ' File moi: mo khoa hoan toan (sheet + cau truc) de sua thoai mai"
    A s, "    On Error Resume Next"
    A s, "    wbMoi.Worksheets(1).Unprotect MAT_KHAU"
    A s, "    wbMoi.Unprotect MAT_KHAU"
    A s, "    wbMoi.Save"
    A s, "    On Error GoTo Loi"
    A s, "    GhiLog ""Tao phieu: "" & tenFile"
    A s, "    If coFlag And daLuu Then ThisWorkbook.Close SaveChanges:=False"
    A s, "    Exit Sub"
    A s, ""
    A s, "Loi:"
    A s, "    loiSo = Err.Number"
    S_modPhieu_3 = s
End Function

Private Function S_modPhieu_4() As String
    Dim s As String
    A s, "    loiMo = Err.Description"
    A s, "    If dangSua Then"
    A s, "        On Error Resume Next"
    A s, "        If coFlag Then ThisWorkbook.Names.Add Name:=TEN_FLAG, RefersTo:=""=TRUE"", Visible:=False"
    A s, "        ws.Range(""J1"").Value = cuJ1"
    A s, "        If daKhoa Then ws.Protect MAT_KHAU"
    A s, "        If daKhoaWb Then ThisWorkbook.Protect MAT_KHAU, True, False"
    A s, "        ThisWorkbook.Saved = daLuu"
    A s, "    End If"
    A s, "    GhiLog ""LOI TaoPhieuMoi "" & loiSo & "": "" & loiMo"
    A s, "    ThongBao ""L"" & ChrW(7894) & ""I T"" & ChrW(7840) & ""O FILE"", ""Kh"" & ChrW(244) & ""ng t"" & ChrW(7841) & ""o "" & ChrW(273) & ChrW(432) & ChrW(7907) & ""c file m"" & ChrW(7899) & ""i."" & vbCrLf & _"
    A s, "        ""Ki"" & ChrW(7875) & ""m tra "" & ChrW(273) & ChrW(432) & ChrW(7901) & ""ng d"" & ChrW(7851) & ""n / quy"" & ChrW(7873) & ""n ghi v"" & ChrW(224) & ""o th"" & ChrW(432) & "" m"" & ChrW(7909) & ""c:"" & vbCrLf & duongDan & vbCrLf & vbCrLf & _"
    A s, "        ""("" & loiSo & "": "" & loiMo & "")"", MauLoi()"
    A s, "End Sub"
    A s, ""
    A s, "' ---------- KIEM TRA SO KG NHAP VAO (goi tu Sheet1) ----------"
    A s, "Public Sub XuLyNhap(ByVal Target As Range)"
    A s, "    Dim ws As Worksheet"
    A s, "    Dim giaTri As Double"
    A s, "    Dim giuLai As Boolean"
    A s, ""
    A s, "    On Error GoTo Loi"
    A s, "    If Target.CountLarge > 1 Then Exit Sub"
    A s, "    Set ws = Target.Worksheet"
    A s, "    If Intersect(Target, ws.Range(""C11:M46,O11:Y34"")) Is Nothing Then Exit Sub"
    A s, "    If IsEmpty(Target.Value) Then Exit Sub"
    A s, "    If Not IsNumeric(Target.Value) Then Exit Sub"
    A s, ""
    A s, "    Application.EnableEvents = False"
    A s, "    giaTri = CDbl(Target.Value)"
    A s, ""
    A s, "    ' Nhap 325 -> 32.5"
    A s, "    If giaTri >= 200 And giaTri <= 999 Then"
    A s, "        giaTri = giaTri / 10"
    A s, "        Target.Value = giaTri"
    A s, "    End If"
    A s, ""
    A s, "    If giaTri < KG_MIN Or giaTri > KG_MAX Then"
    A s, "        giuLai = HoiXacNhan(""C"" & ChrW(7842) & ""NH B"" & ChrW(193) & ""O"", _"
    A s, "            ""S"" & ChrW(7889) & "" kg b"" & ChrW(7841) & ""n v"" & ChrW(7915) & ""a nh"" & ChrW(7853) & ""p ("" & giaTri & "") ngo"" & ChrW(224) & ""i kho"" & ChrW(7843) & ""ng "" & KG_MIN & "" - "" & KG_MAX & ""!"" & vbCrLf & vbCrLf & _"
    A s, "            ""B"" & ChrW(7845) & ""m TI"" & ChrW(7870) & ""P T"" & ChrW(7908) & ""C "" & ChrW(273) & ChrW(7875) & "" gi"" & ChrW(7919) & "" s"" & ChrW(7889) & "" n"" & ChrW(224) & ""y."" & vbCrLf & ""B"" & ChrW(7845) & ""m X"" & ChrW(211) & ""A S"" & ChrW(7888) & "" N"" & ChrW(192) & ""Y "" & ChrW(273) & ChrW(7875) & "" nh"" & ChrW(7853) & ""p l"" & ChrW(7841) & ""i."", _"
    A s, "            ""TI"" & ChrW(7870) & ""P T"" & ChrW(7908) & ""C"", ""X"" & ChrW(211) & ""A S"" & ChrW(7888) & "" N"" & ChrW(192) & ""Y"", MauCanhBao())"
    A s, "        If Not giuLai Then"
    A s, "            Target.ClearContents"
    A s, "            Target.Select"
    A s, "        End If"
    A s, "    End If"
    A s, ""
    A s, "    Application.EnableEvents = True"
    A s, "    Exit Sub"
    A s, ""
    A s, "Loi:"
    A s, "    Application.EnableEvents = True"
    A s, "    GhiLog ""LOI XuLyNhap "" & Err.Number & "": "" & Err.Description"
    A s, "End Sub"
    S_modPhieu_4 = s
End Function

Private Function Src_modPhieu() As String
    Src_modPhieu = S_modPhieu_1() & S_modPhieu_2() & S_modPhieu_3() & S_modPhieu_4()
End Function

Private Function S_frmChonLoai_1() As String
    Dim s As String
    A s, "' KetQua = """" nghia la bam Huy / dong cua so"
    A s, "Public KetQua As String"
    A s, ""
    A s, "Private Const RONG As Single = 300"
    A s, "Private Const LEFT0 As Single = 20"
    A s, ""
    A s, "Private Sub StyleNut(b As MSForms.CommandButton, ByVal mau As Long, ByVal chu As Long)"
    A s, "    With b"
    A s, "        .Font.Name = ""Segoe UI"": .Font.Size = 12: .Font.Bold = True"
    A s, "        .BackColor = mau"
    A s, "        .ForeColor = chu"
    A s, "        .TakeFocusOnClick = False"
    A s, "    End With"
    A s, "End Sub"
    A s, ""
    A s, "Private Sub UserForm_Initialize()"
    A s, "    KetQua = """""
    A s, "    Me.Caption = ""Ch"" & ChrW(7885) & ""n lo"" & ChrW(7841) & ""i h"" & ChrW(224) & ""ng"" & "" - "" & PHIEN_BAN"
    A s, "    Me.BackColor = RGB(245, 247, 250)"
    A s, "    Me.Width = 340"
    A s, ""
    A s, "    With lblTieuDe"
    A s, "        .Caption = ""CH"" & ChrW(7884) & ""N LO"" & ChrW(7840) & ""I H"" & ChrW(192) & ""NG"""
    A s, "        .Left = LEFT0: .Top = 12: .Width = RONG: .Height = 26"
    A s, "        .Font.Name = ""Segoe UI"": .Font.Size = 15: .Font.Bold = True"
    A s, "        .ForeColor = RGB(31, 78, 121)"
    A s, "        .BackColor = Me.BackColor"
    A s, "    End With"
    A s, "    With lblPhu"
    A s, "        .Caption = ""B"" & ChrW(7845) & ""m v"" & ChrW(224) & ""o lo"" & ChrW(7841) & ""i h"" & ChrW(224) & ""ng "" & ChrW(273) & ChrW(7875) & "" t"" & ChrW(7841) & ""o phi"" & ChrW(7871) & ""u m"" & ChrW(7899) & ""i."""
    A s, "        .Left = LEFT0: .Top = 40: .Width = RONG: .Height = 18"
    A s, "        .Font.Name = ""Segoe UI"": .Font.Size = 10"
    A s, "        .ForeColor = RGB(100, 100, 100)"
    A s, "        .BackColor = Me.BackColor"
    A s, "    End With"
    A s, ""
    A s, "    btn1.Caption = ""1   -   Heo Kh"" & ChrW(250) & ""c N"" & ChrW(243) & ""ng"""
    A s, "    btn2.Caption = ""2   -   Heo Kh"" & ChrW(250) & ""c M"" & ChrW(225) & ""t"""
    A s, "    btn3.Caption = ""3   -   Heo Nguy"" & ChrW(234) & ""n N"" & ChrW(243) & ""ng"""
    A s, "    btn4.Caption = ""4   -   Heo Nguy"" & ChrW(234) & ""n M"" & ChrW(225) & ""t"""
    A s, "    btn5.Caption = ""5   -   T"" & ChrW(234) & ""n kh"" & ChrW(225) & ""c (t"" & ChrW(7921) & "" "" & ChrW(273) & ChrW(225) & ""nh)"""
    A s, "    StyleNut btn1, RGB(197, 90, 17), RGB(255, 255, 255)"
    A s, "    StyleNut btn2, RGB(31, 78, 121), RGB(255, 255, 255)"
    A s, "    StyleNut btn3, RGB(197, 90, 17), RGB(255, 255, 255)"
    A s, "    StyleNut btn4, RGB(31, 78, 121), RGB(255, 255, 255)"
    A s, "    StyleNut btn5, RGB(84, 130, 53), RGB(255, 255, 255)"
    A s, "    Dim i As Integer, b As MSForms.CommandButton"
    A s, "    For i = 1 To 5"
    A s, "        Set b = Me.Controls(""btn"" & i)"
    A s, "        b.Left = LEFT0: b.Width = RONG: b.Height = 36"
    A s, "        b.Top = 66 + (i - 1) * 42"
    A s, "    Next i"
    A s, ""
    A s, "    With lblTen"
    A s, "        .Caption = ""G"" & ChrW(245) & "" t"" & ChrW(234) & ""n lo"" & ChrW(7841) & ""i h"" & ChrW(224) & ""ng (s"" & ChrW(7869) & "" ghi v"" & ChrW(224) & ""o t"" & ChrW(234) & ""n file):"""
    A s, "        .Left = LEFT0: .Top = 282: .Width = RONG: .Height = 18"
    A s, "        .Font.Name = ""Segoe UI"": .Font.Size = 10"
    A s, "        .ForeColor = RGB(60, 60, 60)"
    A s, "        .BackColor = Me.BackColor"
    A s, "        .Visible = False"
    S_frmChonLoai_1 = s
End Function

Private Function S_frmChonLoai_2() As String
    Dim s As String
    A s, "    End With"
    A s, "    With txtTen"
    A s, "        .Left = LEFT0: .Top = 302: .Width = RONG: .Height = 28"
    A s, "        .Font.Name = ""Segoe UI"": .Font.Size = 12"
    A s, "        .MaxLength = 60"
    A s, "        .Visible = False"
    A s, "    End With"
    A s, "    btnTao.Caption = ""T"" & ChrW(7840) & ""O FILE"""
    A s, "    StyleNut btnTao, RGB(84, 130, 53), RGB(255, 255, 255)"
    A s, "    btnTao.Visible = False"
    A s, "    btnHuy.Caption = ""H"" & ChrW(7910) & ""Y"""
    A s, "    StyleNut btnHuy, RGB(220, 220, 220), RGB(40, 40, 40)"
    A s, "    BoTri False"
    A s, "End Sub"
    A s, ""
    A s, "' Sap xep vi tri nut Huy / Tao theo trang thai (co o go ten hay khong)"
    A s, "Private Sub BoTri(ByVal hienTen As Boolean)"
    A s, "    If hienTen Then"
    A s, "        btnTao.Visible = True"
    A s, "        btnTao.Left = LEFT0: btnTao.Width = 145: btnTao.Height = 34: btnTao.Top = 338"
    A s, "        btnHuy.Left = LEFT0 + 155: btnHuy.Width = 145: btnHuy.Height = 34: btnHuy.Top = 338"
    A s, "        Me.Height = 338 + 34 + 50"
    A s, "    Else"
    A s, "        btnHuy.Left = LEFT0: btnHuy.Width = RONG: btnHuy.Height = 32: btnHuy.Top = 282"
    A s, "        Me.Height = 282 + 32 + 50"
    A s, "    End If"
    A s, "End Sub"
    A s, ""
    A s, "Private Sub Chon(ByVal ten As String)"
    A s, "    KetQua = ten"
    A s, "    Me.Hide"
    A s, "End Sub"
    A s, ""
    A s, "Private Sub btn1_Click()"
    A s, "    Chon ""Heo Kh"" & ChrW(250) & ""c N"" & ChrW(243) & ""ng"""
    A s, "End Sub"
    A s, "Private Sub btn2_Click()"
    A s, "    Chon ""Heo Kh"" & ChrW(250) & ""c M"" & ChrW(225) & ""t"""
    A s, "End Sub"
    A s, "Private Sub btn3_Click()"
    A s, "    Chon ""Heo Nguy"" & ChrW(234) & ""n N"" & ChrW(243) & ""ng"""
    A s, "End Sub"
    A s, "Private Sub btn4_Click()"
    A s, "    Chon ""Heo Nguy"" & ChrW(234) & ""n M"" & ChrW(225) & ""t"""
    A s, "End Sub"
    A s, ""
    A s, "Private Sub btn5_Click()"
    A s, "    lblTen.Visible = True"
    A s, "    txtTen.Visible = True"
    A s, "    BoTri True"
    A s, "    btn5.Enabled = False"
    A s, "    txtTen.SetFocus"
    A s, "End Sub"
    A s, ""
    A s, "Private Sub btnTao_Click()"
    A s, "    If Trim(txtTen.Text) = """" Then"
    A s, "        lblTen.Caption = ""Ch"" & ChrW(432) & ""a g"" & ChrW(245) & "" t"" & ChrW(234) & ""n! H"" & ChrW(227) & ""y g"" & ChrW(245) & "" t"" & ChrW(234) & ""n lo"" & ChrW(7841) & ""i h"" & ChrW(224) & ""ng:"""
    A s, "        lblTen.ForeColor = RGB(192, 0, 0)"
    A s, "        txtTen.SetFocus"
    A s, "        Exit Sub"
    S_frmChonLoai_2 = s
End Function

Private Function S_frmChonLoai_3() As String
    Dim s As String
    A s, "    End If"
    A s, "    Chon Trim(txtTen.Text)"
    A s, "End Sub"
    A s, ""
    A s, "Private Sub btnHuy_Click()"
    A s, "    KetQua = """""
    A s, "    Me.Hide"
    A s, "End Sub"
    A s, ""
    A s, "Private Sub UserForm_QueryClose(Cancel As Integer, CloseMode As Integer)"
    A s, "    If CloseMode = vbFormControlMenu Then"
    A s, "        Cancel = True"
    A s, "        KetQua = """""
    A s, "        Me.Hide"
    A s, "    End If"
    A s, "End Sub"
    S_frmChonLoai_3 = s
End Function

Private Function Src_frmChonLoai() As String
    Src_frmChonLoai = S_frmChonLoai_1() & S_frmChonLoai_2() & S_frmChonLoai_3()
End Function

Private Function S_frmCanhBao_1() As String
    Dim s As String
    A s, "Public KetQua As Boolean"
    A s, ""
    A s, "Private Sub UserForm_Initialize()"
    A s, "    KetQua = False"
    A s, "    Me.BackColor = RGB(255, 255, 255)"
    A s, "    Me.Width = 400"
    A s, "    Me.Height = 215"
    A s, "    With lblBanner"
    A s, "        .Left = 0: .Top = 0: .Width = 400: .Height = 34"
    A s, "        .Font.Name = ""Segoe UI"": .Font.Size = 13: .Font.Bold = True"
    A s, "        .ForeColor = RGB(255, 255, 255)"
    A s, "        .TextAlign = fmTextAlignLeft"
    A s, "        .WordWrap = False"
    A s, "    End With"
    A s, "    With lblNoiDung"
    A s, "        .Left = 24: .Top = 48: .Width = 345: .Height = 80"
    A s, "        .Font.Name = ""Segoe UI"": .Font.Size = 11"
    A s, "        .ForeColor = RGB(40, 40, 40)"
    A s, "        .BackColor = RGB(255, 255, 255)"
    A s, "        .WordWrap = True"
    A s, "    End With"
    A s, "    With btnCo"
    A s, "        .Top = 136: .Height = 34: .Width = 160"
    A s, "        .Font.Name = ""Segoe UI"": .Font.Size = 11: .Font.Bold = True"
    A s, "        .TakeFocusOnClick = False"
    A s, "    End With"
    A s, "    With btnKhong"
    A s, "        .Top = 136: .Height = 34: .Width = 160"
    A s, "        .Font.Name = ""Segoe UI"": .Font.Size = 11: .Font.Bold = True"
    A s, "        .TakeFocusOnClick = False"
    A s, "    End With"
    A s, "End Sub"
    A s, ""
    A s, "' Dat noi dung, goi truoc khi Show. nutKhong = """" -> chi 1 nut"
    A s, "Public Sub Cau(ByVal tieuDe As String, ByVal noiDung As String, _"
    A s, "        ByVal nutCo As String, ByVal nutKhong As String, ByVal mau As Long)"
    A s, "    Me.Caption = tieuDe & "" - "" & PHIEN_BAN"
    A s, "    lblBanner.Caption = ""  "" & tieuDe"
    A s, "    lblBanner.BackColor = mau"
    A s, "    lblNoiDung.Caption = noiDung"
    A s, "    btnCo.Caption = nutCo"
    A s, "    btnCo.BackColor = mau"
    A s, "    btnCo.ForeColor = RGB(255, 255, 255)"
    A s, "    If nutKhong = """" Then"
    A s, "        btnKhong.Visible = False"
    A s, "        btnCo.Left = (400 - 160) / 2 - 4"
    A s, "        btnCo.Default = True"
    A s, "    Else"
    A s, "        btnKhong.Visible = True"
    A s, "        btnKhong.Caption = nutKhong"
    A s, "        btnKhong.BackColor = RGB(220, 220, 220)"
    A s, "        btnKhong.ForeColor = RGB(40, 40, 40)"
    A s, "        btnCo.Left = 24"
    A s, "        btnKhong.Left = 400 - 24 - 160 - 8"
    A s, "        btnKhong.Default = True"
    A s, "    End If"
    A s, "End Sub"
    A s, ""
    A s, "Private Sub btnCo_Click()"
    A s, "    KetQua = True"
    S_frmCanhBao_1 = s
End Function

Private Function S_frmCanhBao_2() As String
    Dim s As String
    A s, "    Me.Hide"
    A s, "End Sub"
    A s, ""
    A s, "Private Sub btnKhong_Click()"
    A s, "    KetQua = False"
    A s, "    Me.Hide"
    A s, "End Sub"
    A s, ""
    A s, "Private Sub UserForm_QueryClose(Cancel As Integer, CloseMode As Integer)"
    A s, "    If CloseMode = vbFormControlMenu Then"
    A s, "        Cancel = True"
    A s, "        KetQua = False"
    A s, "        Me.Hide"
    A s, "    End If"
    A s, "End Sub"
    S_frmCanhBao_2 = s
End Function

Private Function Src_frmCanhBao() As String
    Src_frmCanhBao = S_frmCanhBao_1() & S_frmCanhBao_2()
End Function

Private Function S_ThisWB_1() As String
    Dim s As String
    A s, "Private Sub Workbook_Open()"
    A s, "    Application.OnTime Now + TimeSerial(0, 0, 1), ""'"" & ThisWorkbook.Name & ""'!KhoiDongFileMau"""
    A s, "End Sub"
    S_ThisWB_1 = s
End Function

Private Function Src_ThisWB() As String
    Src_ThisWB = S_ThisWB_1()
End Function

Private Function S_Sheet1_1() As String
    Dim s As String
    A s, "Private Sub Worksheet_Change(ByVal Target As Range)"
    A s, "    XuLyNhap Target"
    A s, "End Sub"
    S_Sheet1_1 = s
End Function

Private Function Src_Sheet1() As String
    Src_Sheet1 = S_Sheet1_1()
End Function
