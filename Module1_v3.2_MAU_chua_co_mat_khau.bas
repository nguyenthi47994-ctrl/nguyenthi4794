Option Explicit

' ================================================================
'  BANG CHAM CONG - MODULE NUT BAM  v3.2
'  Sua 6 diem rui ro cua ban cu:
'   1. Xoa du lieu 2 lan khong con mat ban luu cu (ban luu duoc danh so _2, _3...)
'   2. Hoi lai thang cua du lieu khi xoa (khong bi gan nham thang moi)
'   3. Khoi phuc doi chieu theo Ma NV / Ho ten (khong chep theo vi tri dong)
'   4. Truoc khi xoa nhan vien / khoi phuc: tu luu ban sao
'   5. Gap loi giua chung van tu khoa lai sheet
'   6. Khong tu y khoa sheet chua bi khoa (giu nguyen trang thai cu)
' ================================================================

Const MAIN_FIRST_ROW As Long = 7    ' TO TUOI SONG: dong N dau tien (STT1)
Const CA_FIRST_ROW As Long = 7      ' BANG CA GIO: dong nhap dau tien (STT1)
Const PHEP_FIRST_ROW As Long = 7    ' PHEP: dong dau tien (STT1)
Const NUM_EMP As Long = 36          ' tong so dong nhan vien (25 that + du phong)
Const COL_FIRST As Long = 5         ' cot E - ngay 01
Const COL_LAST As Long = 35         ' cot AI - ngay 31
Const SHEET_PASS As String = "DAT_MAT_KHAU_O_DAY" ' Mat khau bao ve sheet
Const BK_PREFIX As String = "Luu_"  ' Tien to ten sheet ban luu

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

Private Sub LayViTriDong(ByVal stt As Long, ByRef mainRow As Long, ByRef caRow As Long, ByRef phepRow As Long)
    mainRow = MAIN_FIRST_ROW + (stt - 1) * 2
    caRow = CA_FIRST_ROW + (stt - 1)
    phepRow = PHEP_FIRST_ROW + (stt - 1)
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

' Tao sheet AN luu ban sao (danh sach + gio da nhap). Neu ten da co thi
' tu them _2, _3... KHONG BAO GIO xoa ban luu cu. Tra ve ten sheet vua tao.
Private Function TaoBanLuu(ByVal tenGoc As String, ByVal ghiChu As String) As String
    Dim wsCa As Worksheet, wsMain As Worksheet, wsBk As Worksheet, wsDangMo As Object
    Dim ten As String, n As Long, caLast As Long, loiGoc As String
    Dim i As Long, mR As Long, cR As Long, pR As Long

    Set wsCa = ThisWorkbook.Sheets("BANG CA GIO")
    Set wsMain = ThisWorkbook.Sheets("TO TUOI SONG")
    Set wsDangMo = ActiveSheet
    caLast = CA_FIRST_ROW + NUM_EMP - 1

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
    wsBk.Range("A4:C4").Value = Array("STT", "Ma NV", "Ho Ten")
    wsBk.Range(wsBk.Cells(4, COL_FIRST), wsBk.Cells(4, COL_LAST)).Value = _
        wsCa.Range(wsCa.Cells(6, COL_FIRST), wsCa.Cells(6, COL_LAST)).Value
    ' STT, Ma NV, Ho ten lay THANG tu TO TUOI SONG (du lieu goc, khong phai cong thuc)
    For i = 1 To NUM_EMP
        LayViTriDong i, mR, cR, pR
        wsBk.Cells(CA_FIRST_ROW + i - 1, 1).Value = i
        wsBk.Cells(CA_FIRST_ROW + i - 1, 2).Value = wsMain.Cells(mR, 2).Value
        wsBk.Cells(CA_FIRST_ROW + i - 1, 3).Value = wsMain.Cells(mR, 3).Value
    Next i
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
    Dim wsMain As Worksheet, wsCa As Worksheet, wsPhep As Worksheet
    Dim stt As Long, i As Long, mainRow As Long, caRow As Long, phepRow As Long
    Dim r1 As Long, r2 As Long, r3 As Long
    Dim found As Boolean
    Dim maNV As String, hoTen As String, vMa As Variant
    Dim bMain As Boolean, bCa As Boolean, bPhep As Boolean
    Dim kq As String, loiMsg As String

    On Error GoTo Loi
    Set wsMain = ThisWorkbook.Sheets("TO TUOI SONG")
    Set wsCa = ThisWorkbook.Sheets("BANG CA GIO")
    Set wsPhep = ThisWorkbook.Sheets("PHEP")

    ' Tim dong trong dau tien
    For stt = 1 To NUM_EMP
        LayViTriDong stt, mainRow, caRow, phepRow
        If Not CoNguoi(wsMain, mainRow) Then
            found = True
            Exit For
        End If
    Next stt

    If Not found Then
        MsgBox "Da dung het " & NUM_EMP & " dong." & vbCrLf & _
               "Can them dong moi, vui long lien he de duoc ho tro.", _
               vbExclamation, "Het cho trong"
        Exit Sub
    End If

    ' Ma NV co the de trong (bam OK khong go gi). Bam Cancel = huy.
    vMa = Application.InputBox("Nhap Ma NV cho nhan vien moi (de trong neu khong co Ma NV):", "Them nhan vien", , , , , , 2)
    If VarType(vMa) = vbBoolean Then Exit Sub
    maNV = Trim(CStr(vMa))

    ' Kiem tra trung Ma NV (chi khi co nhap Ma NV)
    If maNV <> "" Then
        For i = 1 To NUM_EMP
            LayViTriDong i, r1, r2, r3
            If CoNguoi(wsMain, r1) Then
                If Trim(CStr(wsMain.Cells(r1, 2).Value)) = maNV Then
                    MsgBox "Ma NV " & maNV & " da co (" & wsMain.Cells(r1, 3).Value & _
                           ", STT " & i & ")." & vbCrLf & "Khong them de tranh trung.", _
                           vbExclamation, "Trung Ma NV"
                    Exit Sub
                End If
            End If
        Next i
    End If

    hoTen = Trim(InputBox("Nhap Ho va Ten cho nhan vien moi:", "Them nhan vien"))
    If hoTen = "" Then Exit Sub

    ' Neu khong co Ma NV thi kiem tra trung HO TEN
    If maNV = "" Then
        For i = 1 To NUM_EMP
            LayViTriDong i, r1, r2, r3
            If CoNguoi(wsMain, r1) Then
                If UCase$(Trim(CStr(wsMain.Cells(r1, 3).Value))) = UCase$(hoTen) Then
                    MsgBox "Ho ten " & hoTen & " da co (STT " & i & ")." & vbCrLf & _
                           "Khong them de tranh trung.", vbExclamation, "Trung ho ten"
                    Exit Sub
                End If
            End If
        Next i
    End If

    TangToc True
    bMain = MoKhoa(wsMain)
    bCa = MoKhoa(wsCa)
    bPhep = MoKhoa(wsPhep)

    wsMain.Cells(mainRow, 2).MergeArea.ClearContents
    If maNV <> "" Then wsMain.Cells(mainRow, 2).Value = maNV
    wsMain.Cells(mainRow, 3).Value = UCase(hoTen)

    wsMain.Rows(mainRow & ":" & (mainRow + 1)).Hidden = False
    wsCa.Rows(caRow).Hidden = False
    wsPhep.Rows(phepRow).Hidden = False

    kq = "Da them " & UCase(hoTen) & " vao STT " & stt & "." & vbCrLf & _
         "Vao sheet BANG CA GIO de bat dau cham cong."

Thoat:
    On Error Resume Next
    If bMain Then KhoaLai wsMain
    If bCa Then KhoaLai wsCa
    If bPhep Then KhoaLai wsPhep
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
    Dim wsMain As Worksheet, wsCa As Worksheet, wsPhep As Worksheet
    Dim sttInput As String, ten As String, tenBk As String
    Dim stt As Long, mainRow As Long, caRow As Long, phepRow As Long
    Dim i As Long
    Dim mR1 As Long, cR1 As Long, pR1 As Long
    Dim mR2 As Long, cR2 As Long, pR2 As Long
    Dim bMain As Boolean, bCa As Boolean, bPhep As Boolean
    Dim kq As String, loiMsg As String

    On Error GoTo Loi
    Set wsMain = ThisWorkbook.Sheets("TO TUOI SONG")
    Set wsCa = ThisWorkbook.Sheets("BANG CA GIO")
    Set wsPhep = ThisWorkbook.Sheets("PHEP")

    sttInput = Trim(InputBox("Nhap STT nhan vien muon xoa (Cac STT phia sau se tu dong don len):", "Xoa nhan vien"))
    If sttInput = "" Then Exit Sub
    If Not IsNumeric(sttInput) Then
        MsgBox "STT phai la so.", vbExclamation
        Exit Sub
    End If

    stt = CLng(sttInput)
    If stt < 1 Or stt > NUM_EMP Then
        MsgBox "STT phai tu 1 den " & NUM_EMP, vbExclamation
        Exit Sub
    End If

    LayViTriDong stt, mainRow, caRow, phepRow
    ten = wsMain.Cells(mainRow, 3).Value & ""
    If Trim(ten) = "" Then
        MsgBox "STT " & stt & " hien dang trong, khong co gi de xoa.", vbInformation
        Exit Sub
    End If

    If MsgBox("Xac nhan xoa nhan vien: " & ten & " (STT " & stt & ")?" & vbCrLf & _
              "Nhan vien ben duoi se tu dong don len." & vbCrLf & _
              "He thong tu luu 1 ban sao truoc khi xoa.", _
              vbYesNo + vbQuestion, "Xac nhan xoa") <> vbYes Then Exit Sub

    TangToc True

    ' Luu ban sao TRUOC khi xoa
    tenBk = TaoBanLuu(BK_PREFIX & "XoaNV_" & Format(Now, "yyyymmdd") & "_" & Format(Now, "hhnnss"), _
                      "TRUOC KHI XOA " & ten & " (STT " & stt & ")")

    bMain = MoKhoa(wsMain)
    bCa = MoKhoa(wsCa)
    bPhep = MoKhoa(wsPhep)

    ' BUOC 1: don du lieu tu duoi len tren
    For i = stt To NUM_EMP - 1
        LayViTriDong i, mR1, cR1, pR1
        LayViTriDong i + 1, mR2, cR2, pR2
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

    ' BUOC 2: xoa sach dong cuoi cung
    LayViTriDong NUM_EMP, mR1, cR1, pR1
    wsMain.Cells(mR1, 2).MergeArea.ClearContents
    wsMain.Cells(mR1, 3).MergeArea.ClearContents
    wsCa.Range(wsCa.Cells(cR1, COL_FIRST), wsCa.Cells(cR1, COL_LAST)).ClearContents

    ' BUOC 3: an dong trong, hien dong co nguoi
    For i = 1 To NUM_EMP
        LayViTriDong i, mR1, cR1, pR1
        If Not CoNguoi(wsMain, mR1) Then
            wsMain.Rows(mR1 & ":" & (mR1 + 1)).Hidden = True
            wsCa.Rows(cR1).Hidden = True
            wsPhep.Rows(pR1).Hidden = True
        Else
            wsMain.Rows(mR1 & ":" & (mR1 + 1)).Hidden = False
            wsCa.Rows(cR1).Hidden = False
            wsPhep.Rows(pR1).Hidden = False
        End If
    Next i

    kq = "Da xoa " & ten & " va cap nhat lai STT." & vbCrLf & vbCrLf & _
         "Ban sao truoc khi xoa: " & tenBk & " (sheet an)." & vbCrLf & _
         "Neu xoa nham: bam THEM NHAN VIEN (dung Ma NV cu), roi bam KHOI PHUC DU LIEU, chon ban sao tren."

Thoat:
    On Error Resume Next
    If bMain Then KhoaLai wsMain
    If bCa Then KhoaLai wsCa
    If bPhep Then KhoaLai wsPhep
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
'  3. XOA DU LIEU THANG CU (luu ban sao, khong de len ban cu)
' ================================================================

Sub XoaDuLieuNhapTay()
    Dim wsMain As Worksheet, wsCa As Worksheet
    Dim thangNam As String, goiY As String, tenBk As String
    Dim caLast As Long
    Dim bCa As Boolean
    Dim kq As String, loiMsg As String

    On Error GoTo Loi
    Set wsMain = ThisWorkbook.Sheets("TO TUOI SONG")
    Set wsCa = ThisWorkbook.Sheets("BANG CA GIO")
    caLast = CA_FIRST_ROW + NUM_EMP - 1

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
              " (o sheet BANG CA GIO)?" & vbCrLf & _
              "He thong se TU DONG LUU 1 ban sao truoc khi xoa (sheet an).", _
              vbYesNo + vbQuestion, "Xac nhan xoa") <> vbYes Then Exit Sub

    TangToc True
    tenBk = TaoBanLuu(BK_PREFIX & thangNam, "GIO DA NHAP THANG " & Left$(thangNam, 2) & "/" & Right$(thangNam, 4))

    bCa = MoKhoa(wsCa)
    wsCa.Range(wsCa.Cells(CA_FIRST_ROW, COL_FIRST), wsCa.Cells(caLast, COL_LAST)).ClearContents

    kq = "Da xoa xong gio thang " & Left$(thangNam, 2) & "/" & Right$(thangNam, 4) & "." & vbCrLf & _
         "Ban sao da luu: " & tenBk & " (sheet an)." & vbCrLf & _
         "Luu y: nho doi o Thang/Nam o sheet TO TUOI SONG sang thang moi."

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
'  4. KHOI PHUC DU LIEU (doi chieu theo Ma NV / Ho ten)
' ================================================================

Sub KhoiPhucDuLieu()
    Dim wsMain As Worksheet, wsCa As Worksheet, wsBk As Worksheet, ws As Worksheet
    Dim dsBk As String, nhap As String, tenBk As String, tenTruoc As String
    Dim soBk As Long
    Dim i As Long, j As Long
    Dim mR As Long, cR As Long, pR As Long
    Dim bkRow As Long
    Dim maNV As String, tenNV As String, bkMa As String, bkTen As String
    Dim anh(1 To NUM_EMP) As Long      ' dong ban luu tuong ung voi nguoi o STT i (0 = khong khop)
    Dim dung(1 To NUM_EMP) As Boolean  ' nguoi o ban luu j da duoc dung
    Dim soKhop As Long, dsKhongKhop As String, soKhongKhop As Long
    Dim dsThua As String, soThua As Long
    Dim bCa As Boolean
    Dim kq As String, loiMsg As String, msg As String

    On Error GoTo Loi
    Set wsMain = ThisWorkbook.Sheets("TO TUOI SONG")
    Set wsCa = ThisWorkbook.Sheets("BANG CA GIO")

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
    If CStr(wsBk.Range("A4").Value) <> "STT" Then
        MsgBox "Sheet '" & tenBk & "' khong dung dang ban luu, khong khoi phuc.", vbExclamation
        Exit Sub
    End If

    ' Doi chieu nguoi hien tai voi nguoi trong ban luu
    For i = 1 To NUM_EMP
        LayViTriDong i, mR, cR, pR
        anh(i) = 0
        If CoNguoi(wsMain, mR) Then
            maNV = Trim(CStr(wsMain.Cells(mR, 2).Value))
            tenNV = UCase$(Trim(CStr(wsMain.Cells(mR, 3).Value)))
            For j = 1 To NUM_EMP
                bkRow = CA_FIRST_ROW + j - 1
                bkMa = Chuoi(wsBk.Cells(bkRow, 2).Value)
                bkTen = UCase$(Chuoi(wsBk.Cells(bkRow, 3).Value))
                If bkTen <> "" And Not dung(j) Then
                    If (maNV <> "" And maNV = bkMa) Or (maNV = "" And tenNV = bkTen) Then
                        anh(i) = bkRow
                        dung(j) = True
                        Exit For
                    End If
                End If
            Next j
            If anh(i) > 0 Then
                soKhop = soKhop + 1
            Else
                soKhongKhop = soKhongKhop + 1
                If soKhongKhop <= 5 Then dsKhongKhop = dsKhongKhop & vbCrLf & "   " & wsMain.Cells(mR, 3).Value
            End If
        End If
    Next i
    For j = 1 To NUM_EMP
        bkRow = CA_FIRST_ROW + j - 1
        If Chuoi(wsBk.Cells(bkRow, 3).Value) <> "" And Not dung(j) Then
            soThua = soThua + 1
            If soThua <= 5 Then dsThua = dsThua & vbCrLf & "   " & wsBk.Cells(bkRow, 3).Value
        End If
    Next j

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
    For i = 1 To NUM_EMP
        If anh(i) > 0 Then
            LayViTriDong i, mR, cR, pR
            wsCa.Range(wsCa.Cells(cR, COL_FIRST), wsCa.Cells(cR, COL_LAST)).ClearContents
            wsCa.Range(wsCa.Cells(cR, COL_FIRST), wsCa.Cells(cR, COL_LAST)).Value = _
                wsBk.Range(wsBk.Cells(anh(i), COL_FIRST), wsBk.Cells(anh(i), COL_LAST)).Value
        End If
    Next i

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
