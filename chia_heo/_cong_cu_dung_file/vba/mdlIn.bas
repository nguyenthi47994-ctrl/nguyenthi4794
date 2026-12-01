Option Explicit
'=====================================================================
' mdlIn - cac nut IN PHIEU / PHOI (xuat HTML mo bang trinh duyet) (v1.1)
'=====================================================================

' ---------- Sheet Mien Tay: moi quay 1 phieu to ----------
Public Sub XuatPhieuHTMLInTrinhDuyet()
    Dim ws As Worksheet
    Dim v As Variant
    Dim lastRow As Long
    Dim i As Long
    Dim ten As String
    Dim x As Variant
    Dim html As String
    Dim nPhieu As Long
    Dim tongManh As Double
    Dim soLe As Long
    Dim duongDan As String
    Dim msg As String

    On Error GoTo Loi
    Set ws = Sheet3
    lastRow = ws.Cells(ws.Rows.Count, "B").End(xlUp).Row
    If lastRow < 4 Then
        HopThoai VN("Sheet Miền Tây chưa có dữ liệu."), vbExclamation, VN("Không có dữ liệu")
        Exit Sub
    End If
    v = ws.Range("A1:C" & lastRow).Value

    html = "<!DOCTYPE html><html lang='vi'><head><meta charset='UTF-8'>" & _
           "<title>" & VN("Phiếu dán hàng") & "</title><style>" & _
           "* {margin:0;padding:0;box-sizing:border-box;}" & _
           "body {font-family:Arial,sans-serif;background:#f0f0f0;}" & _
           ".phieu {width:277mm;height:190mm;margin:10mm auto;background:white;display:flex;flex-direction:column;" & _
           "justify-content:center;align-items:center;padding:8mm;page-break-after:always;border:1px solid #ccc;}" & _
           ".phieu:last-child{page-break-after:avoid;}" & _
           ".ten-quay{font-size:52pt;font-weight:bold;text-align:center;width:100%;line-height:1.1;color:#000;}" & _
           ".duong-ke{width:90%;border:none;border-top:2px solid #999;margin:4mm 0;}" & _
           ".so-manh{font-size:80pt;font-weight:bold;text-align:center;color:#000;line-height:1.1;}" & _
           ".so-ro{font-size:100pt;font-weight:bold;text-align:center;color:#c00000;line-height:1.1;}" & _
           "@media print{body{background:white;}.phieu{margin:0;border:none;width:100%;height:100vh;}" & _
           "@page{size:A4 landscape;margin:8mm;}}</style></head><body>"

    For i = 4 To lastRow
        ten = Txt(v(i, 2))
        x = v(i, 3)
        If ten <> "" Then
            If LaSo(x) Then
                If CDbl(x) > 0 Then
                    nPhieu = nPhieu + 1
                    tongManh = tongManh + CDbl(x)
                    If CDbl(x) <> Int(CDbl(x)) Then soLe = soLe + 1
                    html = html & "<div class='phieu'><div class='ten-quay'>" & HtmlEsc(ten) & "</div>" & _
                           "<hr class='duong-ke'><div class='so-manh'>" & CStr(CDbl(x)) & "</div>" & _
                           "<hr class='duong-ke'><div class='so-ro'>" & CStr(CDbl(x) * HeSoKhuc()) & " " & VN("RỔ") & "</div></div>"
                End If
            End If
        End If
    Next i
    html = html & "</body></html>"

    If nPhieu = 0 Then
        HopThoai VN("Không có quầy nào có số lượng để xuất phiếu."), vbExclamation, VN("Không có dữ liệu")
        Exit Sub
    End If

    duongDan = ThuMucXuat() & "\PhieuDanHang.html"
    If Not LuuHTML(duongDan, html) Then Exit Sub

    msg = VN("Đã xuất ") & nPhieu & VN(" phiếu.") & vbCrLf & _
          VN("Tổng: ") & tongManh & VN(" mảnh = ") & (tongManh * HeSoKhuc()) & VN(" rổ.") & vbCrLf & vbCrLf
    If soLe > 0 Then msg = msg & VN("CHÚ Ý: có ") & soLe & VN(" quầy số lượng lẻ (không phải số nguyên), hãy kiểm tra lại.") & vbCrLf & vbCrLf
    msg = msg & VN("Bấm OK để mở bằng trình duyệt, rồi dùng Ctrl+P, chọn khổ A4 NGANG để in.")
    HopThoai msg, vbInformation, VN("Xuất phiếu thành công")
    MoFile duongDan
    Exit Sub
Loi:
    BaoLoi "XuatPhieuHTMLInTrinhDuyet"
End Sub

' ---------- Sheet Thanh Pho: moi tuyen 1 trang A4 ----------
Public Sub InPhoiThanhPhoHTML_ChuyenNghiep()
    Dim ws As Worksheet
    Dim v As Variant
    Dim lastRow As Long
    Dim r As Long
    Dim b As Long
    Dim nHdr As Long
    Dim hdr() As Long
    Dim tieuDeKhuc As String
    Dim e As Long
    Dim sumD As Double
    Dim sumE As Double
    Dim soRo As Double
    Dim tongD As Double
    Dim tongE As Double
    Dim tongRo As Double
    Dim nLoi As Long
    Dim nCanhBao As Long
    Dim c As Long
    Dim hexMau As String
    Dim html As String
    Dim trang As String
    Dim ma As String
    Dim sd As String
    Dim se As String
    Dim clsD As String
    Dim clsE As String
    Dim loiDs As String
    Dim duongDan As String
    Dim kq As VbMsgBoxResult
    Dim soLoiKT As Long
    Dim msg As String
    Dim nDong As Long

    On Error GoTo Loi
    Set ws = Sheet1
    lastRow = ws.Cells(ws.Rows.Count, "B").End(xlUp).Row
    If lastRow < 4 Then
        HopThoai VN("Sheet Thành Phố chưa có dữ liệu."), vbExclamation, VN("Không có dữ liệu")
        Exit Sub
    End If
    v = ws.Range("B1:I" & lastRow).Value
    tieuDeKhuc = VN("ĐÙI, RỌI KHÚC")

    ' 1. Tim cac dong tieu de tuyen (cot D = "DUI, ROI KHUC")
    nHdr = 0
    For r = 1 To lastRow
        If StrComp(Txt(v(r, 3)), tieuDeKhuc, vbTextCompare) = 0 Then
            nHdr = nHdr + 1
            ReDim Preserve hdr(1 To nHdr)
            hdr(nHdr) = r
        End If
    Next r
    If nHdr = 0 Then
        HopThoai VN("Không tìm thấy dòng tiêu đề tuyến (cột ĐÙI, RỌI KHÚC)."), vbCritical, VN("Lỗi")
        Exit Sub
    End If

    ' 2. Dem cac dong LOI / TRUNG MA / lech truoc khi in
    For r = 1 To lastRow
        If Txt(v(r, 1)) <> "" And StrComp(Txt(v(r, 3)), tieuDeKhuc, vbTextCompare) <> 0 Then
            If (VarType(v(r, 3)) = vbString And Txt(v(r, 3)) <> "") Or (VarType(v(r, 4)) = vbString And Txt(v(r, 4)) <> "") Then
                nLoi = nLoi + 1
                If VarType(v(r, 3)) = vbString Then
                    loiDs = loiDs & "  - " & Txt(v(r, 1)) & " " & Txt(v(r, 2)) & " (" & Txt(v(r, 3)) & ")" & vbCrLf
                Else
                    loiDs = loiDs & "  - " & Txt(v(r, 1)) & " " & Txt(v(r, 2)) & " (" & Txt(v(r, 4)) & ")" & vbCrLf
                End If
            End If
            If Txt(v(r, 8)) <> "" Then nCanhBao = nCanhBao + 1
        End If
    Next r
    If nLoi > 0 Then
        kq = HopThoai(VN("Có ") & nLoi & VN(" cửa hàng đang báo LỖI / TRÙNG MÃ:") & vbCrLf & vbCrLf & loiDs & vbCrLf & _
                    VN("Các dòng này CHƯA được tính vào tổng rổ trên phiếu.") & vbCrLf & VN("Vẫn tiếp tục in?"), _
                    vbYesNo + vbExclamation + vbDefaultButton2, VN("Cảnh báo trước khi in"))
        If kq <> vbYes Then Exit Sub
    End If

    ' 3. CSS
    html = "<!DOCTYPE html><html lang='vi'><head><meta charset='UTF-8'><title>" & VN("In phơi Thành Phố") & "</title><style>" & _
           "* {margin:0;padding:0;box-sizing:border-box;}" & _
           "body {font-family:Arial,sans-serif;background:#f0f0f0;padding:10mm 0;}" & _
           ".trang-in {width:210mm;min-height:297mm;margin:0 auto 10mm auto;background:white;padding:10mm;" & _
           "page-break-after:always;border:1px solid #ccc;}" & _
           ".trang-in:last-child {page-break-after:avoid;margin-bottom:0;}" & _
           "table {width:100%;border-collapse:collapse;}" & _
           "th, td {border:1px solid #000;padding:7px 6px;font-size:14pt;color:#000;vertical-align:middle;text-align:center;}" & _
           "td.ten {text-align:left;font-weight:600;}" & _
           "td.banner {font-size:24pt;font-weight:bold;padding:10px;}" & _
           "td.phu {font-size:12pt;font-weight:normal;padding:4px;}" & _
           "tr.tieude td {font-weight:bold;font-size:13pt;}" & _
           "tr.chan td {background:#f3f6fb;}" & _
           "td.loi {color:#c00000;font-weight:bold;}" & _
           "td.co {font-weight:bold;font-size:16pt;}" & _
           "@media print {body {background:white;padding:0;}" & _
           ".trang-in {margin:0;border:none;width:100%;min-height:0;padding:0;}" & _
           "* {-webkit-print-color-adjust:exact !important;print-color-adjust:exact !important;}" & _
           "@page {size:A4 portrait;margin:8mm;}}</style></head><body>"

    ' 4. Moi tuyen 1 trang
    For b = 1 To nHdr
        r = hdr(b)
        If b < nHdr Then
            e = hdr(b + 1) - 1
        Else
            e = lastRow
        End If
        sumD = 0
        sumE = 0
        c = CLng(ws.Cells(r, "C").Interior.Color)
        hexMau = "rgb(" & (c Mod 256) & "," & ((c \ 256) Mod 256) & "," & ((c \ 65536) Mod 256) & ")"
        trang = ""
        nDong = 0
        For r = hdr(b) + 1 To e
            ma = Txt(v(r, 1))
            If ma <> "" Then
                nDong = nDong + 1
                clsD = ""
                clsE = ""
                If LaSo(v(r, 3)) Then
                    sumD = sumD + CDbl(v(r, 3))
                    sd = CStr(CDbl(v(r, 3)))
                    If CDbl(v(r, 3)) > 0 Then clsD = " class='co'"
                Else
                    sd = Txt(v(r, 3))
                    If sd <> "" Then clsD = " class='loi'"
                End If
                If LaSo(v(r, 4)) Then
                    sumE = sumE + CDbl(v(r, 4))
                    se = CStr(CDbl(v(r, 4)))
                    If CDbl(v(r, 4)) > 0 Then clsE = " class='co'"
                Else
                    se = Txt(v(r, 4))
                    If se <> "" Then clsE = " class='loi'"
                End If
                trang = trang & "<tr" & IIf(nDong Mod 2 = 0, " class='chan'", "") & "><td>" & HtmlEsc(ma) & "</td><td class='ten'>" & HtmlEsc(Txt(v(r, 2))) & "</td>" & _
                        "<td" & clsD & ">" & HtmlEsc(sd) & "</td><td" & clsE & ">" & HtmlEsc(se) & "</td><td>" & HtmlEsc(Txt(v(r, 5))) & "</td></tr>"
            End If
        Next r
        soRo = sumD * HeSoKhuc() + sumE * HeSoNguyen()
        tongD = tongD + sumD
        tongE = tongE + sumE
        tongRo = tongRo + soRo

        r = hdr(b)
        html = html & "<div class='trang-in'><table>" & _
               "<tr><td colspan='5' class='banner' style='background-color:" & hexMau & ";'>" & VN("TỔNG SỐ RỔ: ") & soRo & " " & VN("RỔ") & "</td></tr>" & _
               "<tr><td colspan='5' class='phu'>" & VN("Heo khúc: ") & sumD & VN(" mảnh   |   Heo nguyên: ") & sumE & VN(" con") & "</td></tr>" & _
               "<tr class='tieude' style='background-color:" & hexMau & ";'><td>" & HtmlEsc(FmtNgay(v(r, 1))) & "</td><td>" & HtmlEsc(Txt(v(r, 2))) & "</td><td>" & HtmlEsc(Txt(v(r, 3))) & _
               "</td><td>" & HtmlEsc(Txt(v(r, 4))) & "</td><td>" & HtmlEsc(Txt(v(r, 5))) & "</td></tr>" & _
               trang & "</table></div>"
    Next b
    html = html & "</body></html>"

    duongDan = ThuMucXuat() & "\PhoiThanhPho_BangGrid.html"
    If Not LuuHTML(duongDan, html) Then Exit Sub

    msg = VN("Đã xuất ") & nHdr & VN(" trang (mỗi tuyến 1 trang A4 dọc).") & vbCrLf & _
          VN("Tổng: ") & tongD & VN(" mảnh khúc + ") & tongE & VN(" heo nguyên = ") & tongRo & VN(" rổ.") & vbCrLf & vbCrLf
    soLoiKT = SoMucKiemTraLech()
    If soLoiKT > 0 Then
        msg = msg & VN("CHÚ Ý: sheet KIỂM TRA đang báo ") & soLoiKT & VN(" mục LỆCH. Nên xem lại trước khi in.") & vbCrLf & vbCrLf
    ElseIf soLoiKT = 0 Then
        msg = msg & VN("Sheet KIỂM TRA: tất cả đạt.") & vbCrLf & vbCrLf
    End If
    If nCanhBao > 0 Then msg = msg & VN("Có ") & nCanhBao & VN(" dòng có cảnh báo ở cột I (không in) - xem sheet Thành Phố.") & vbCrLf & vbCrLf
    msg = msg & VN("Bấm OK để mở bằng trình duyệt, rồi dùng Ctrl+P, chọn khổ A4 DỌC để in.")
    HopThoai msg, vbInformation, VN("Xuất thành công")
    MoFile duongDan
    Exit Sub
Loi:
    BaoLoi "InPhoiThanhPhoHTML_ChuyenNghiep"
End Sub
