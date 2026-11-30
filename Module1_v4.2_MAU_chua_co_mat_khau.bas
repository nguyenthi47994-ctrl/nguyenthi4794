Option Explicit

' ================================================================
'  BANG CHAM CONG - MODULE NUT BAM  v4.2  (HOP DONG / CUNG UNG)
'  HOP DONG = sheet "TO TUOI SONG HOP DONG" (+ "PHEP HOP DONG")
'  CUNG UNG = sheet "TO TUOI SONG CUNG UNG" (+ "PHEP CUNG UNG")
'  Ca hai danh sach cung nhap gio o sheet "BANG CA GIO":
'    HOP DONG: dong 7 den 42, CUNG UNG: dong 43 den 78
' ================================================================

Const NUM_GROUP As Long = 2
Const SLOT_ALL As Long = 36         ' so dong du lieu cua moi danh sach trong file (ke ca dong an)
Const MAIN_FIRST_ROW As Long = 7    ' TO TUOI SONG: dong N dau tien (STT1)
Const CA_FIRST_ROW As Long = 7      ' BANG CA GIO: dong nhap dau tien cua DANH SACH 1
Const PHEP_FIRST_ROW As Long = 7    ' PHEP: dong dau tien (STT1)
Const COL_FIRST As Long = 5         ' cot E - ngay 01
Const COL_LAST As Long = 35         ' cot AI - ngay 31
Const SHEET_PASS As String = "DAT_MAT_KHAU_O_DAY" ' Mat khau bao ve sheet
Const BK_PREFIX As String = "Luu_"  ' Tien to ten sheet ban luu
Const SH_CA As String = "BANG CA GIO"

Private mCalc As Long
Private mDangTangToc As Boolean

' ----------------------------------------------------------------
'  HAM HO TRO
' ----------------------------------------------------------------

Private Sub TangToc(ByVal bat As Boolean)
    If bat Then
        If Not mDangTangToc Then
            mCalc = Application.Calculation
            mDangTangToc = True
        End If
        Application.ScreenUpdating = False
        Application.EnableEvents = False
        Application.Calculation = xlCalculationManual
    Else
        If mDangTangToc Then
            Application.Calculation = mCalc
            mDangTangToc = False
        End If
        Application.ScreenUpdating = True
        Application.EnableEvents = True
    End If
End Sub

Private Function TenTTS(ByVal g As Long) As String
    If g = 1 Then
        TenTTS = "TO TUOI SONG HOP DONG"
    Else
        TenTTS = "TO TUOI SONG CUNG UNG"
    End If
End Function

Private Function TenNhom(ByVal g As Long) As String
    If g = 1 Then
        TenNhom = "HOP DONG"
    Else
        TenNhom = "CUNG UNG"
    End If
End Function

Private Function TenPhep(ByVal g As Long) As String
    If g = 1 Then
        TenPhep = "PHEP HOP DONG"
    Else
        TenPhep = "PHEP CUNG UNG"
    End If
End Function

' So dong HIEN cua moi danh sach (nguoi + 5 dong trong): 25+5 va 7+5
Private Function SoDong(ByVal g As Long) As Long
    If g = 1 Then
        SoDong = 30
    Else
        SoDong = 12
    End If
End Function

Private Function CaDau(ByVal g As Long) As Long
    CaDau = CA_FIRST_ROW + (g - 1) * SLOT_ALL
End Function

Private Sub LayViTriDong(ByVal g As Long, ByVal stt As Long, ByRef mainRow As Long, ByRef caRow As Long, ByRef phepRow As Long)
    mainRow = MAIN_FIRST_ROW + (stt - 1) * 2
    caRow = CaDau(g) + stt - 1
    phepRow = PHEP_FIRST_ROW + stt - 1
End Sub

' Mo khoa sheet NEU dang bi khoa. Tra ve True neu da mo (de khoa lai sau).
Private Function MoKhoa(ByVal ws As Worksheet) As Boolean
    If ws.ProtectContents Then
        ws.Unprotect SHEET_PASS
        MoKhoa = True
    End If
End Function

Private Sub KhoaLai(ByVal ws As Worksheet)
    ws.Protect Password:=SHEET_PASS, DrawingObjects:=True, Contents:=True, Scenarios:=True
End Sub

Private Function TimSheet(ByVal ten As String) As Worksheet
    Dim ws As Worksheet
    For Each ws In ThisWorkbook.Worksheets
        If StrComp(ws.Name, ten, vbTextCompare) = 0 Then
            Set TimSheet = ws
            Exit Function
        End If
    Next ws
End Function

' Doc o thanh chuoi gon; o rong hoac so 0 (dong trong noi tu sheet khac) -> ""
Private Function Chuoi(ByVal v As Variant) As String
    Dim s As String
    s = Trim(CStr(v))
    If s = "0" Then s = ""
    Chuoi = s
End Function

Private Function CoNguoi(ByVal wsMain As Worksheet, ByVal mainRow As Long) As Boolean
    CoNguoi = (Trim(wsMain.Cells(mainRow, 3).Value & "") <> "")
End Function

' Dung dinh dang MM_NAM, vi du 09_2026
Private Function DungDinhDang(ByVal s As String) As Boolean
    If Len(s) <> 7 Then Exit Function
    If Mid$(s, 3, 1) <> "_" Then Exit Function
    If Not (Left$(s, 2) Like "##") Then Exit Function
    If Not (Right$(s, 4) Like "####") Then Exit Function
    If Val(Left$(s, 2)) < 1 Or Val(Left$(s, 2)) > 12 Then Exit Function
    If Val(Right$(s, 4)) < 2000 Then Exit Function
    DungDinhDang = True
End Function

' Goi y danh sach theo sheet / o dang dung
Private Function GoiYNhom() As Long
    Dim n As String
    GoiYNhom = 1
    On Error Resume Next
    n = ActiveSheet.Name
    If n = TenTTS(2) Or n = TenPhep(2) Then
        GoiYNhom = 2
    ElseIf n = SH_CA Then
        If ActiveCell.Row >= CaDau(2) Then GoiYNhom = 2
    End If
    On Error GoTo 0
End Function

' Hoi chon danh sach 1 hoac 2. Tra ve 0 neu huy / go sai.
Private Function ChonNhom(ByVal tieuDe As String) As Long
    Dim s As String
    s = Trim(InputBox("Chon danh sach:" & vbCrLf & _
                      "   1 = " & TenNhom(1) & "  (sheet " & TenTTS(1) & ")" & vbCrLf & _
                      "   2 = " & TenNhom(2) & "  (sheet " & TenTTS(2) & ")", tieuDe, CStr(GoiYNhom())))
    If s = "1" Then
        ChonNhom = 1
    ElseIf s = "2" Then
        ChonNhom = 2
    ElseIf s <> "" Then
        MsgBox "Chi duoc go 1 hoac 2.", vbExclamation, tieuDe
    End If
End Function

' Tao sheet AN luu ban sao (danh sach + gio da nhap cua CA 2 danh sach).
' Neu ten da co thi tu them _2, _3... KHONG BAO GIO xoa ban luu cu.
' Tra ve ten sheet vua tao.
Private Function TaoBanLuu(ByVal tenGoc As String, ByVal ghiChu As String) As String
    Dim wsCa As Worksheet, wsMain As Worksheet, wsBk As Worksheet, wsDangMo As Object
    Dim ten As String, n As Long, caLast As Long, loiGoc As String
    Dim g As Long, i As Long, mR As Long, cR As Long, pR As Long

    Set wsCa = ThisWorkbook.Sheets(SH_CA)
    Set wsDangMo = ActiveSheet
    caLast = CaDau(NUM_GROUP) + SLOT_ALL - 1

    ' Excel chi cho ten sheet toi da 31 ky tu: cat bot de con cho duoi _2, _3...
    If Len(tenGoc) > 27 Then tenGoc = Left$(tenGoc, 27)
    ten = tenGoc
    n = 1
    Do While Not (TimSheet(ten) Is Nothing)
        n = n + 1
        ten = tenGoc & "_" & n
    Loop

    On Error GoTo Hong
    Set wsBk = ThisWorkbook.Worksheets.Add(After:=ThisWorkbook.Sheets(ThisWorkbook.Sheets.Count))
    wsBk.Name = ten
    wsBk.Range("A1").Value = "BAN SAO - " & ghiChu
    wsBk.Range("A2").Value = "(Tu dong luu luc " & Format(Now, "dd/mm/yyyy hh:mm") & ")"
    wsBk.Range("A4:D4").Value = Array("STT", "Ma NV", "Ho Ten", "Nhom")
    wsBk.Range(wsBk.Cells(4, COL_FIRST), wsBk.Cells(4, COL_LAST)).Value = _
        wsCa.Range(wsCa.Cells(6, COL_FIRST), wsCa.Cells(6, COL_LAST)).Value
    ' STT, Ma NV, Ho ten lay THANG tu TO TUOI SONG (du lieu goc, khong phai cong thuc)
    ' Ban luu dung CUNG SO DONG voi sheet BANG CA GIO
    For g = 1 To NUM_GROUP
        Set wsMain = ThisWorkbook.Sheets(TenTTS(g))
        For i = 1 To SLOT_ALL
            LayViTriDong g, i, mR, cR, pR
            wsBk.Cells(cR, 1).Value = i
            wsBk.Cells(cR, 2).Value = wsMain.Cells(mR, 2).Value
            wsBk.Cells(cR, 3).Value = wsMain.Cells(mR, 3).Value
            wsBk.Cells(cR, 4).Value = g
        Next i
    Next g
    wsBk.Range(wsBk.Cells(CA_FIRST_ROW, COL_FIRST), wsBk.Cells(caLast, COL_LAST)).Value = _
        wsCa.Range(wsCa.Cells(CA_FIRST_ROW, COL_FIRST), wsCa.Cells(caLast, COL_LAST)).Value

    wsBk.Tab.Color = RGB(255, 199, 206)
    wsBk.Visible = xlSheetHidden
    wsDangMo.Activate
    On Error GoTo 0

    TaoBanLuu = ten
    Exit Function

Hong:
    loiGoc = Err.Description
    On Error Resume Next
    Application.DisplayAlerts = False
    If Not wsBk Is Nothing Then wsBk.Delete
    Application.DisplayAlerts = True
    wsDangMo.Activate
    On Error GoTo 0
    Err.Raise vbObjectError + 1000, "TaoBanLuu", "Khong tao duoc ban luu '" & ten & "': " & loiGoc
End Function

' ================================================================
'  1. THEM NHAN VIEN
' ================================================================

Sub ThemNhanVien()
    Dim wsMain As Worksheet
    Dim g As Long, gg As Long, stt As Long, i As Long, mainRow As Long, caRow As Long, phepRow As Long
    Dim r1 As Long, r2 As Long, r3 As Long
    Dim found As Boolean
    Dim maNV As String, hoTen As String, vMa As Variant
    Dim bMain As Boolean
    Dim kq As String, loiMsg As String

    On Error GoTo Loi
    g = ChonNhom("Them nhan vien")
    If g = 0 Then Exit Sub
    Set wsMain = ThisWorkbook.Sheets(TenTTS(g))

    ' Tim dong trong dau tien cua danh sach
    For stt = 1 To SoDong(g)
        LayViTriDong g, stt, mainRow, caRow, phepRow
        If Not CoNguoi(wsMain, mainRow) Then
            found = True
            Exit For
        End If
    Next stt

    If Not found Then
        MsgBox TenNhom(g) & " da dung het " & SoDong(g) & " dong." & vbCrLf & _
               "Can them dong moi, vui long lien he de duoc ho tro.", _
               vbExclamation, "Het cho trong"
        Exit Sub
    End If

    ' Ma NV co the de trong (bam OK khong go gi). Bam Cancel = huy.
    vMa = Application.InputBox("Nhap Ma NV cho nhan vien moi (de trong neu khong co Ma NV):", "Them nhan vien", , , , , , 2)
    If VarType(vMa) = vbBoolean Then Exit Sub
    maNV = Trim(CStr(vMa))

    ' Kiem tra trung Ma NV o CA 2 danh sach (chi khi co nhap Ma NV)
    If maNV <> "" Then
        For gg = 1 To NUM_GROUP
            For i = 1 To SoDong(gg)
                LayViTriDong gg, i, r1, r2, r3
                If CoNguoi(ThisWorkbook.Sheets(TenTTS(gg)), r1) Then
                    If Trim(CStr(ThisWorkbook.Sheets(TenTTS(gg)).Cells(r1, 2).Value)) = maNV Then
                        MsgBox "Ma NV " & maNV & " da co (" & ThisWorkbook.Sheets(TenTTS(gg)).Cells(r1, 3).Value & _
                               ", " & TenNhom(gg) & ", STT " & i & ")." & vbCrLf & "Khong them de tranh trung.", _
                               vbExclamation, "Trung Ma NV"
                        Exit Sub
                    End If
                End If
            Next i
        Next gg
    End If

    hoTen = Trim(InputBox("Nhap Ho va Ten cho nhan vien moi:", "Them nhan vien"))
    If hoTen = "" Then Exit Sub

    ' Neu khong co Ma NV thi kiem tra trung HO TEN o CA 2 danh sach
    If maNV = "" Then
        For gg = 1 To NUM_GROUP
            For i = 1 To SoDong(gg)
                LayViTriDong gg, i, r1, r2, r3
                If CoNguoi(ThisWorkbook.Sheets(TenTTS(gg)), r1) Then
                    If UCase$(Trim(CStr(ThisWorkbook.Sheets(TenTTS(gg)).Cells(r1, 3).Value))) = UCase$(hoTen) Then
                        MsgBox "Ho ten " & hoTen & " da co (" & TenNhom(gg) & ", STT " & i & ")." & vbCrLf & _
                               "Khong them de tranh trung.", vbExclamation, "Trung ho ten"
                        Exit Sub
                    End If
                End If
            Next i
        Next gg
    End If

    TangToc True
    bMain = MoKhoa(wsMain)

    wsMain.Cells(mainRow, 2).MergeArea.ClearContents
    If maNV <> "" Then wsMain.Cells(mainRow, 2).Value = maNV
    wsMain.Cells(mainRow, 3).Value = UCase(hoTen)

    kq = "Da them " & UCase(hoTen) & " vao " & TenNhom(g) & ", STT " & stt & "." & vbCrLf & _
         "Vao sheet BANG CA GIO de bat dau cham cong."

Thoat:
    On Error Resume Next
    If bMain Then KhoaLai wsMain
    TangToc False
    On Error GoTo 0
    If loiMsg <> "" Then
        MsgBox loiMsg, vbCritical, "Loi"
    ElseIf kq <> "" Then
        MsgBox kq, vbInformation, "Thanh cong"
    End If
    Exit Sub

Loi:
    loiMsg = "Loi: " & Err.Description
    Resume Thoat
End Sub

' ================================================================
'  2. XOA NHAN VIEN (tu luu ban sao truoc khi xoa)
' ================================================================

Sub XoaNhanVien()
    Dim wsMain As Worksheet, wsCa As Worksheet
    Dim sttInput As String, ten As String, tenBk As String
    Dim g As Long, stt As Long, mainRow As Long, caRow As Long, phepRow As Long
    Dim i As Long
    Dim mR1 As Long, cR1 As Long, pR1 As Long
    Dim mR2 As Long, cR2 As Long, pR2 As Long
    Dim bMain As Boolean, bCa As Boolean
    Dim kq As String, loiMsg As String

    On Error GoTo Loi
    g = ChonNhom("Xoa nhan vien")
    If g = 0 Then Exit Sub
    Set wsMain = ThisWorkbook.Sheets(TenTTS(g))
    Set wsCa = ThisWorkbook.Sheets(SH_CA)

    sttInput = Trim(InputBox(TenNhom(g) & ": nhap STT nhan vien muon xoa (1 den " & SoDong(g) & ")." & vbCrLf & _
                             "Cac STT phia sau se tu dong don len:", "Xoa nhan vien"))
    If sttInput = "" Then Exit Sub
    If Not IsNumeric(sttInput) Then
        MsgBox "STT phai la so.", vbExclamation
        Exit Sub
    End If

    stt = CLng(sttInput)
    If stt < 1 Or stt > SoDong(g) Then
        MsgBox "STT phai tu 1 den " & SoDong(g) & " (" & TenNhom(g) & ").", vbExclamation
        Exit Sub
    End If

    LayViTriDong g, stt, mainRow, caRow, phepRow
    ten = wsMain.Cells(mainRow, 3).Value & ""
    If Trim(ten) = "" Then
        MsgBox TenNhom(g) & " STT " & stt & " hien dang trong, khong co gi de xoa.", vbInformation
        Exit Sub
    End If

    If MsgBox("Xac nhan xoa nhan vien: " & ten & " (" & TenNhom(g) & ", STT " & stt & ")?" & vbCrLf & _
              "Nhan vien ben duoi se tu dong don len." & vbCrLf & _
              "He thong tu luu 1 ban sao truoc khi xoa.", _
              vbYesNo + vbQuestion, "Xac nhan xoa") <> vbYes Then Exit Sub

    TangToc True

    ' Luu ban sao TRUOC khi xoa
    tenBk = TaoBanLuu(BK_PREFIX & "XoaNV_" & Format(Now, "yyyymmdd") & "_" & Format(Now, "hhnnss"), _
                      "TRUOC KHI XOA " & ten & " (" & TenNhom(g) & ", STT " & stt & ")")

    bMain = MoKhoa(wsMain)
    bCa = MoKhoa(wsCa)

    ' BUOC 1: don du lieu tu duoi len tren (trong pham vi danh sach nay)
    For i = stt To SoDong(g) - 1
        LayViTriDong g, i, mR1, cR1, pR1
        LayViTriDong g, i + 1, mR2, cR2, pR2
        wsMain.Cells(mR1, 2).MergeArea.ClearContents
        wsMain.Cells(mR1, 3).MergeArea.ClearContents
        If CoNguoi(wsMain, mR2) Then
            wsMain.Cells(mR1, 2).Value = wsMain.Cells(mR2, 2).Value
            wsMain.Cells(mR1, 3).Value = wsMain.Cells(mR2, 3).Value
        End If
        wsCa.Range(wsCa.Cells(cR1, COL_FIRST), wsCa.Cells(cR1, COL_LAST)).ClearContents
        wsCa.Range(wsCa.Cells(cR1, COL_FIRST), wsCa.Cells(cR1, COL_LAST)).Value = _
            wsCa.Range(wsCa.Cells(cR2, COL_FIRST), wsCa.Cells(cR2, COL_LAST)).Value
    Next i

    ' BUOC 2: xoa sach dong cuoi cung cua danh sach
    LayViTriDong g, SoDong(g), mR1, cR1, pR1
    wsMain.Cells(mR1, 2).MergeArea.ClearContents
    wsMain.Cells(mR1, 3).MergeArea.ClearContents
    wsCa.Range(wsCa.Cells(cR1, COL_FIRST), wsCa.Cells(cR1, COL_LAST)).ClearContents

    kq = "Da xoa " & ten & " (" & TenNhom(g) & ") va cap nhat lai STT." & vbCrLf & vbCrLf & _
         "Ban sao truoc khi xoa: " & tenBk & " (sheet an)." & vbCrLf & _
         "Neu xoa nham: bam THEM NHAN VIEN (dung Ma NV hoac ho ten cu), roi bam KHOI PHUC DU LIEU, chon ban sao tren."

Thoat:
    On Error Resume Next
    If bMain Then KhoaLai wsMain
    If bCa Then KhoaLai wsCa
    TangToc False
    On Error GoTo 0
    If loiMsg <> "" Then
        MsgBox loiMsg, vbCritical, "Loi"
    ElseIf kq <> "" Then
        MsgBox kq, vbInformation, "Thanh cong"
    End If
    Exit Sub

Loi:
    loiMsg = "Loi: " & Err.Description
    Resume Thoat
End Sub

' ================================================================
'  3. XOA DU LIEU THANG CU (CA HOP DONG VA CUNG UNG, luu ban sao, khong de len ban cu)
' ================================================================

Sub XoaDuLieuNhapTay()
    Dim wsMain As Worksheet, wsCa As Worksheet
    Dim thangNam As String, goiY As String, tenBk As String
    Dim caLast As Long
    Dim bCa As Boolean
    Dim kq As String, loiMsg As String

    On Error GoTo Loi
    Set wsMain = ThisWorkbook.Sheets(TenTTS(1))
    Set wsCa = ThisWorkbook.Sheets(SH_CA)
    caLast = CaDau(NUM_GROUP) + SLOT_ALL - 1

    If Application.WorksheetFunction.CountA( _
        wsCa.Range(wsCa.Cells(CA_FIRST_ROW, COL_FIRST), wsCa.Cells(caLast, COL_LAST))) = 0 Then
        MsgBox "Bang gio dang trong, khong co gi de xoa.", vbInformation
        Exit Sub
    End If

    goiY = Format(wsMain.Range("I1").Value, "00") & "_" & CStr(wsMain.Range("I2").Value)
    thangNam = Trim(InputBox( _
        "Du lieu gio dang nhap la cua THANG NAO? (dang MM_NAM, vi du 11_2026)" & vbCrLf & vbCrLf & _
        "Neu Thi DA doi o Thang/Nam sang thang moi roi thi go lai thang CU o day.", _
        "Xoa du lieu thang cu", goiY))
    If thangNam = "" Then Exit Sub
    If Not DungDinhDang(thangNam) Then
        MsgBox "Sai dinh dang. Phai go dang MM_NAM, vi du 11_2026.", vbExclamation
        Exit Sub
    End If

    If MsgBox("Xoa toan bo GIO DA NHAP cua thang " & Left$(thangNam, 2) & "/" & Right$(thangNam, 4) & _
              " (CA HOP DONG VA CUNG UNG, o sheet BANG CA GIO)?" & vbCrLf & _
              "He thong se TU DONG LUU 1 ban sao truoc khi xoa (sheet an).", _
              vbYesNo + vbQuestion, "Xac nhan xoa") <> vbYes Then Exit Sub

    TangToc True
    tenBk = TaoBanLuu(BK_PREFIX & thangNam, "GIO DA NHAP THANG " & Left$(thangNam, 2) & "/" & Right$(thangNam, 4))

    bCa = MoKhoa(wsCa)
    wsCa.Range(wsCa.Cells(CA_FIRST_ROW, COL_FIRST), wsCa.Cells(caLast, COL_LAST)).ClearContents

    kq = "Da xoa xong gio thang " & Left$(thangNam, 2) & "/" & Right$(thangNam, 4) & " (ca hop dong va cung ung)." & vbCrLf & _
         "Ban sao da luu: " & tenBk & " (sheet an)." & vbCrLf & _
         "Luu y: nho doi o Thang/Nam o sheet " & TenTTS(1) & " sang thang moi."

Thoat:
    On Error Resume Next
    If bCa Then KhoaLai wsCa
    TangToc False
    On Error GoTo 0
    If loiMsg <> "" Then
        MsgBox loiMsg, vbCritical, "Loi"
    ElseIf kq <> "" Then
        MsgBox kq, vbInformation, "Thanh cong"
    End If
    Exit Sub

Loi:
    loiMsg = "Loi: " & Err.Description
    Resume Thoat
End Sub

' ================================================================
'  4. KHOI PHUC DU LIEU (doi chieu theo Ma NV / Ho ten, TRONG TUNG DANH SACH)
' ================================================================

Sub KhoiPhucDuLieu()
    Dim wsMain As Worksheet, wsCa As Worksheet, wsBk As Worksheet, ws As Worksheet
    Dim dsBk As String, nhap As String, tenBk As String, tenTruoc As String
    Dim soBk As Long
    Dim g As Long, i As Long, j As Long
    Dim mR As Long, cR As Long, pR As Long
    Dim bkRow As Long
    Dim maNV As String, tenNV As String, bkMa As String, bkTen As String
    Dim anh(1 To NUM_GROUP, 1 To SLOT_ALL) As Long      ' dong ban luu tuong ung (0 = khong khop)
    Dim dung(1 To NUM_GROUP, 1 To SLOT_ALL) As Boolean  ' nguoi o ban luu da duoc dung
    Dim soKhop As Long, dsKhongKhop As String, soKhongKhop As Long
    Dim dsThua As String, soThua As Long
    Dim bCa As Boolean
    Dim kq As String, loiMsg As String, msg As String

    On Error GoTo Loi
    Set wsCa = ThisWorkbook.Sheets(SH_CA)

    ' Liet ke cac ban luu hien co
    For Each ws In ThisWorkbook.Worksheets
        If LCase$(Left$(ws.Name, Len(BK_PREFIX))) = LCase$(BK_PREFIX) Then
            soBk = soBk + 1
            If soBk <= 15 Then dsBk = dsBk & vbCrLf & "   " & ws.Name
        End If
    Next ws
    If soBk = 0 Then
        MsgBox "Chua co ban luu nao de khoi phuc.", vbInformation
        Exit Sub
    End If
    If soBk > 15 Then dsBk = dsBk & vbCrLf & "   ... (con " & (soBk - 15) & " ban nua)"

    nhap = Trim(InputBox("Cac ban luu hien co:" & dsBk & vbCrLf & vbCrLf & _
                         "Nhap ten ban luu can khoi phuc (vi du 11_2026):", "Khoi phuc du lieu"))
    If nhap = "" Then Exit Sub
    If LCase$(Left$(nhap, Len(BK_PREFIX))) = LCase$(BK_PREFIX) Then
        tenBk = nhap
    Else
        tenBk = BK_PREFIX & nhap
    End If

    Set wsBk = TimSheet(tenBk)
    If wsBk Is Nothing Then
        MsgBox "Khong tim thay ban luu '" & tenBk & "'.", vbExclamation
        Exit Sub
    End If
    If CStr(wsBk.Range("A4").Value) <> "STT" Or CStr(wsBk.Range("D4").Value) <> "Nhom" Then
        MsgBox "Sheet '" & tenBk & "' khong dung dang ban luu (hoac la ban luu cu), khong khoi phuc.", vbExclamation
        Exit Sub
    End If

    ' Doi chieu nguoi hien tai voi nguoi trong ban luu (cung danh sach)
    For g = 1 To NUM_GROUP
        Set wsMain = ThisWorkbook.Sheets(TenTTS(g))
        For i = 1 To SLOT_ALL
            LayViTriDong g, i, mR, cR, pR
            anh(g, i) = 0
            If CoNguoi(wsMain, mR) Then
                maNV = Trim(CStr(wsMain.Cells(mR, 2).Value))
                tenNV = UCase$(Trim(CStr(wsMain.Cells(mR, 3).Value)))
                For j = 1 To SLOT_ALL
                    bkRow = CaDau(g) + j - 1
                    bkMa = Chuoi(wsBk.Cells(bkRow, 2).Value)
                    bkTen = UCase$(Chuoi(wsBk.Cells(bkRow, 3).Value))
                    If bkTen <> "" And Not dung(g, j) Then
                        If (maNV <> "" And maNV = bkMa) Or (maNV = "" And tenNV = bkTen) Then
                            anh(g, i) = bkRow
                            dung(g, j) = True
                            Exit For
                        End If
                    End If
                Next j
                If anh(g, i) > 0 Then
                    soKhop = soKhop + 1
                Else
                    soKhongKhop = soKhongKhop + 1
                    If soKhongKhop <= 5 Then dsKhongKhop = dsKhongKhop & vbCrLf & "   " & wsMain.Cells(mR, 3).Value & " (" & TenNhom(g) & ")"
                End If
            End If
        Next i
        For j = 1 To SLOT_ALL
            bkRow = CaDau(g) + j - 1
            If Chuoi(wsBk.Cells(bkRow, 3).Value) <> "" And Not dung(g, j) Then
                soThua = soThua + 1
                If soThua <= 5 Then dsThua = dsThua & vbCrLf & "   " & wsBk.Cells(bkRow, 3).Value & " (" & TenNhom(g) & ")"
            End If
        Next j
    Next g

    If soKhop = 0 Then
        MsgBox "Khong co nguoi nao trong danh sach hien tai khop voi ban luu '" & tenBk & "'." & vbCrLf & _
               "Khong khoi phuc gi ca.", vbExclamation
        Exit Sub
    End If

    msg = "Khoi phuc gio tu '" & tenBk & "':" & vbCrLf & _
          "- Khop va se khoi phuc: " & soKhop & " nguoi (gio hien tai cua ho bi GHI DE)."
    If soKhongKhop > 0 Then
        msg = msg & vbCrLf & "- Co trong danh sach nhung KHONG co trong ban luu: " & soKhongKhop & _
              " nguoi (giu nguyen gio hien tai):" & dsKhongKhop
    End If
    If soThua > 0 Then
        msg = msg & vbCrLf & "- Co trong ban luu nhung KHONG con trong danh sach: " & soThua & _
              " nguoi (khong khoi phuc duoc):" & dsThua
    End If
    msg = msg & vbCrLf & vbCrLf & "He thong tu luu ban sao gio hien tai truoc khi ghi de." & vbCrLf & "Tiep tuc?"
    If MsgBox(msg, vbYesNo + vbQuestion, "Xac nhan khoi phuc") <> vbYes Then Exit Sub

    TangToc True
    tenTruoc = TaoBanLuu(BK_PREFIX & "TruocKP_" & Format(Now, "yyyymmdd") & "_" & Format(Now, "hhnnss"), _
                         "GIO HIEN TAI TRUOC KHI KHOI PHUC TU " & tenBk)

    bCa = MoKhoa(wsCa)
    For g = 1 To NUM_GROUP
        For i = 1 To SLOT_ALL
            If anh(g, i) > 0 Then
                LayViTriDong g, i, mR, cR, pR
                wsCa.Range(wsCa.Cells(cR, COL_FIRST), wsCa.Cells(cR, COL_LAST)).ClearContents
                wsCa.Range(wsCa.Cells(cR, COL_FIRST), wsCa.Cells(cR, COL_LAST)).Value = _
                    wsBk.Range(wsBk.Cells(anh(g, i), COL_FIRST), wsBk.Cells(anh(g, i), COL_LAST)).Value
            End If
        Next i
    Next g

    ' Dong chua co ten (dong trong): khoi phuc gio theo vi tri neu ban luu cung dong do cung trong ten
    For g = 1 To NUM_GROUP
        Set wsMain = ThisWorkbook.Sheets(TenTTS(g))
        For i = 1 To SLOT_ALL
            LayViTriDong g, i, mR, cR, pR
            If Not CoNguoi(wsMain, mR) Then
                bkRow = CaDau(g) + i - 1
                If Chuoi(wsBk.Cells(bkRow, 3).Value) = "" Then
                    wsCa.Range(wsCa.Cells(cR, COL_FIRST), wsCa.Cells(cR, COL_LAST)).ClearContents
                    wsCa.Range(wsCa.Cells(cR, COL_FIRST), wsCa.Cells(cR, COL_LAST)).Value = _
                        wsBk.Range(wsBk.Cells(bkRow, COL_FIRST), wsBk.Cells(bkRow, COL_LAST)).Value
                End If
            End If
        Next i
    Next g

    kq = "Khoi phuc thanh cong " & soKhop & " nguoi tu '" & tenBk & "'." & vbCrLf & _
         "Ban sao gio truoc khi ghi de: " & tenTruoc & " (sheet an)."

Thoat:
    On Error Resume Next
    If bCa Then KhoaLai wsCa
    TangToc False
    On Error GoTo 0
    If loiMsg <> "" Then
        MsgBox loiMsg, vbCritical, "Loi"
    ElseIf kq <> "" Then
        MsgBox kq, vbInformation, "Thanh cong"
    End If
    Exit Sub

Loi:
    loiMsg = "Loi: " & Err.Description
    Resume Thoat
End Sub

' ================================================================
'  5. CHUYEN THANG MOI (luu ban sao -> xoa gio -> doi sang thang ke tiep)
' ================================================================

Sub ChuyenThangMoi()
    Dim wsT As Worksheet, wsCa As Worksheet
    Dim m As Long, y As Long, m2 As Long, y2 As Long, caLast As Long
    Dim coGio As Boolean, tenBk As String, thangCu As String
    Dim bT As Boolean, bCa As Boolean
    Dim kq As String, loiMsg As String, msg As String

    On Error GoTo Loi
    Set wsT = ThisWorkbook.Sheets(TenTTS(1))
    Set wsCa = ThisWorkbook.Sheets(SH_CA)
    caLast = CaDau(NUM_GROUP) + SLOT_ALL - 1

    If Not IsNumeric(wsT.Range("I1").Value) Or Not IsNumeric(wsT.Range("I2").Value) Then
        MsgBox "O Thang/Nam o sheet " & TenTTS(1) & " khong hop le.", vbExclamation
        Exit Sub
    End If
    m = CLng(wsT.Range("I1").Value)
    y = CLng(wsT.Range("I2").Value)
    If m < 1 Or m > 12 Or y < 2000 Then
        MsgBox "O Thang/Nam o sheet " & TenTTS(1) & " khong hop le (thang 1-12, nam tu 2000).", vbExclamation
        Exit Sub
    End If
    If m = 12 Then
        m2 = 1
        y2 = y + 1
    Else
        m2 = m + 1
        y2 = y
    End If
    thangCu = Format(m, "00") & "_" & CStr(y)

    coGio = (Application.WorksheetFunction.CountA( _
        wsCa.Range(wsCa.Cells(CA_FIRST_ROW, COL_FIRST), wsCa.Cells(caLast, COL_LAST))) > 0)

    msg = "CHUYEN SANG THANG MOI" & vbCrLf & vbCrLf & _
          "Thang hien tai (o Thang/Nam): " & Format(m, "00") & "/" & y & vbCrLf & _
          "Se chuyen sang: " & Format(m2, "00") & "/" & y2 & vbCrLf & vbCrLf
    If coGio Then
        msg = msg & "He thong se lam lan luot:" & vbCrLf & _
              "  1) Luu ban sao gio thang " & Format(m, "00") & "/" & y & " (sheet an Luu_" & thangCu & ")" & vbCrLf & _
              "  2) Xoa het gio cua " & TenNhom(1) & " va " & TenNhom(2) & vbCrLf & _
              "  3) Doi o Thang/Nam sang " & Format(m2, "00") & "/" & y2
    Else
        msg = msg & "Bang gio dang trong, chi doi o Thang/Nam sang thang moi."
    End If
    msg = msg & vbCrLf & vbCrLf & "Tiep tuc?"
    If MsgBox(msg, vbYesNo + vbQuestion, "Chuyen thang moi") <> vbYes Then Exit Sub

    TangToc True
    If coGio Then
        tenBk = TaoBanLuu(BK_PREFIX & thangCu, "GIO DA NHAP THANG " & Format(m, "00") & "/" & y)
    End If

    bCa = MoKhoa(wsCa)
    bT = MoKhoa(wsT)
    If coGio Then
        wsCa.Range(wsCa.Cells(CA_FIRST_ROW, COL_FIRST), wsCa.Cells(caLast, COL_LAST)).ClearContents
    End If
    wsT.Range("I1").Value = m2
    wsT.Range("I2").Value = y2

    kq = "Da chuyen sang thang " & Format(m2, "00") & "/" & y2 & "." & vbCrLf & _
         "Bang chu thich ca (cac ky hieu da them) va cong thuc duoc giu nguyen, da tinh lai."
    If coGio Then
        kq = kq & vbCrLf & "Gio thang " & Format(m, "00") & "/" & y & " da luu o ban sao: " & tenBk & " (sheet an)." & vbCrLf & _
             "Muon xem lai: doi o Thang/Nam ve " & Format(m, "00") & "/" & y & ", roi bam KHOI PHUC DU LIEU."
    End If

Thoat:
    On Error Resume Next
    If bCa Then KhoaLai wsCa
    If bT Then KhoaLai wsT
    TangToc False
    Application.Calculate
    On Error GoTo 0
    If loiMsg <> "" Then
        MsgBox loiMsg, vbCritical, "Loi"
    ElseIf kq <> "" Then
        MsgBox kq, vbInformation, "Thanh cong"
    End If
    Exit Sub

Loi:
    loiMsg = "Loi: " & Err.Description
    Resume Thoat
End Sub
