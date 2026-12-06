' ===== BAN TEST: thay hop thoai bang hang doi tra loi =====
Private gQ As String
Private gLog As String

Public Sub TestDat(ByVal q As String)
    gQ = q
    gLog = ""
End Sub

Public Function TestLog() As String
    TestLog = gLog
End Function

Private Function Pop() As String
    Dim k As Long
    k = InStr(1, gQ, "|")
    If k = 0 Then
        Pop = gQ: gQ = ""
    Else
        Pop = Left$(gQ, k - 1): gQ = Mid$(gQ, k + 1)
    End If
End Function

Private Function Hoi(ByVal noiDung As String, ByVal tieuDe As String, ByVal kieu As Long) As Long
    Dim a As String
    gLog = gLog & "[HOI " & tieuDe & "] " & noiDung & Chr(10) & "~~" & Chr(10)
    If (kieu And 7) = 0 Then
        Hoi = 1
    Else
        a = Pop()
        Hoi = CLng(a)
    End If
End Function

Private Function Nhap(ByVal noiDung As String, ByVal tieuDe As String, ByVal macDinh As String) As String
    Dim a As String
    a = Pop()
    gLog = gLog & "[NHAP " & tieuDe & "] " & noiDung & " => " & a & Chr(10) & "~~" & Chr(10)
    If a = "~C" Then
        Nhap = ChrW(1)
    Else
        Nhap = a
    End If
End Function

Private Sub InThat(ByVal ws As Worksheet, ByVal xemTruoc As Boolean)
    Dim r As Long, t As String
    For r = 11 To 25
        If ws.Cells(r, 8).MergeCells Then
            If ws.Cells(r, 8).MergeArea.Row = r Then t = t & ws.Cells(r, 8).MergeArea.Address(False, False) & "=" & ws.Cells(r, 8).Value & ";"
        End If
    Next r
    For r = 11 To 25
        If ws.Rows(r).RowHeight > 34 Then t = t & " CAO" & r & "=" & Format$(ws.Rows(r).RowHeight, "0")
    Next r
    gLog = gLog & "[IN xem=" & xemTruoc & "] GOP:" & t & Chr(10) & "~~" & Chr(10)
End Sub

Public Function TestTach(ByVal s As String) As String
    Dim nhan(0 To 2) As String, ok As Boolean
    ok = TachNut(V(s), nhan)
    TestTach = IIf(ok, "1", "0") & "|" & nhan(0) & "|" & nhan(1) & "|" & nhan(2)
End Function

Public Function TestGio(ByVal v As Double) As String
    TestGio = Format$(HM2T(v) * 1440, "0") & "|" & Format$(T2HM(HM2T(v)), "0.00")
End Function
