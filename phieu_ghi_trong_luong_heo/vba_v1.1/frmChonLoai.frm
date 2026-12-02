VERSION 5.00
Begin {C62A69F0-16DC-11CE-9E98-00AA00574A4F} frmChonLoai 
   Caption         =   "Chon loai hang"
   ClientHeight    =   5000
   ClientLeft      =   45
   ClientTop       =   390
   ClientWidth     =   5000
   StartUpPosition =   1  'CenterOwner
   Begin MSForms.Label lblTieuDe 
      Caption         =   "TIEU DE"
      Height          =   24
      Left            =   20
      TabIndex        =   0
      Top             =   10
      Width           =   290
   End
   Begin MSForms.Label lblPhu 
      Caption         =   "Phu"
      Height          =   18
      Left            =   20
      TabIndex        =   1
      Top             =   36
      Width           =   290
   End
   Begin MSForms.CommandButton btn1 
      Caption         =   "1"
      Height          =   30
      Left            =   20
      TabIndex        =   2
      Top             =   60
      Width           =   200
   End
   Begin MSForms.CommandButton btn2 
      Caption         =   "2"
      Height          =   30
      Left            =   20
      TabIndex        =   3
      Top             =   100
      Width           =   200
   End
   Begin MSForms.CommandButton btn3 
      Caption         =   "3"
      Height          =   30
      Left            =   20
      TabIndex        =   4
      Top             =   140
      Width           =   200
   End
   Begin MSForms.CommandButton btn4 
      Caption         =   "4"
      Height          =   30
      Left            =   20
      TabIndex        =   5
      Top             =   180
      Width           =   200
   End
   Begin MSForms.CommandButton btn5 
      Caption         =   "5"
      Height          =   30
      Left            =   20
      TabIndex        =   6
      Top             =   220
      Width           =   200
   End
   Begin MSForms.Label lblTen 
      Caption         =   "Nhap ten"
      Height          =   18
      Left            =   20
      TabIndex        =   7
      Top             =   260
      Width           =   290
   End
   Begin MSForms.TextBox txtTen 
      Height          =   24
      Left            =   20
      TabIndex        =   8
      Top             =   280
      Width           =   290
   End
   Begin MSForms.CommandButton btnTao 
      Caption         =   "TAO"
      Height          =   30
      Left            =   20
      TabIndex        =   9
      Top             =   310
      Width           =   140
   End
   Begin MSForms.CommandButton btnHuy 
      Caption         =   "HUY"
      Height          =   30
      Left            =   170
      TabIndex        =   10
      Top             =   310
      Width           =   140
   End
End
Attribute VB_Name = "frmChonLoai"
Attribute VB_GlobalNameSpace = False
Attribute VB_Creatable = False
Attribute VB_PredeclaredId = True
Attribute VB_Exposed = False
Option Explicit

' KetQua = "" nghia la bam Huy / dong cua so
Public KetQua As String

Private Const RONG As Single = 300
Private Const LEFT0 As Single = 20

Private Sub StyleNut(b As MSForms.CommandButton, ByVal mau As Long, ByVal chu As Long)
    With b
        .Font.Name = "Segoe UI": .Font.Size = 12: .Font.Bold = True
        .BackColor = mau
        .ForeColor = chu
        .TakeFocusOnClick = False
    End With
End Sub

Private Sub UserForm_Initialize()
    KetQua = ""
    Me.Caption = "Ch" & ChrW(7885) & "n lo" & ChrW(7841) & "i h" & ChrW(224) & "ng" & " - " & PHIEN_BAN
    Me.BackColor = RGB(245, 247, 250)
    Me.Width = 340

    With lblTieuDe
        .Caption = "CH" & ChrW(7884) & "N LO" & ChrW(7840) & "I H" & ChrW(192) & "NG"
        .Left = LEFT0: .Top = 12: .Width = RONG: .Height = 26
        .Font.Name = "Segoe UI": .Font.Size = 15: .Font.Bold = True
        .ForeColor = RGB(31, 78, 121)
        .BackColor = Me.BackColor
    End With
    With lblPhu
        .Caption = "B" & ChrW(7845) & "m v" & ChrW(224) & "o lo" & ChrW(7841) & "i h" & ChrW(224) & "ng " & ChrW(273) & ChrW(7875) & " t" & ChrW(7841) & "o phi" & ChrW(7871) & "u m" & ChrW(7899) & "i."
        .Left = LEFT0: .Top = 40: .Width = RONG: .Height = 18
        .Font.Name = "Segoe UI": .Font.Size = 10
        .ForeColor = RGB(100, 100, 100)
        .BackColor = Me.BackColor
    End With

    btn1.Caption = "1   -   Heo Kh" & ChrW(250) & "c N" & ChrW(243) & "ng"
    btn2.Caption = "2   -   Heo Kh" & ChrW(250) & "c M" & ChrW(225) & "t"
    btn3.Caption = "3   -   Heo Nguy" & ChrW(234) & "n N" & ChrW(243) & "ng"
    btn4.Caption = "4   -   Heo Nguy" & ChrW(234) & "n M" & ChrW(225) & "t"
    btn5.Caption = "5   -   T" & ChrW(234) & "n kh" & ChrW(225) & "c (t" & ChrW(7921) & " " & ChrW(273) & ChrW(225) & "nh)"
    StyleNut btn1, RGB(197, 90, 17), RGB(255, 255, 255)
    StyleNut btn2, RGB(31, 78, 121), RGB(255, 255, 255)
    StyleNut btn3, RGB(197, 90, 17), RGB(255, 255, 255)
    StyleNut btn4, RGB(31, 78, 121), RGB(255, 255, 255)
    StyleNut btn5, RGB(84, 130, 53), RGB(255, 255, 255)
    Dim i As Integer, b As MSForms.CommandButton
    For i = 1 To 5
        Set b = Me.Controls("btn" & i)
        b.Left = LEFT0: b.Width = RONG: b.Height = 36
        b.Top = 66 + (i - 1) * 42
    Next i

    With lblTen
        .Caption = "G" & ChrW(245) & " t" & ChrW(234) & "n lo" & ChrW(7841) & "i h" & ChrW(224) & "ng (s" & ChrW(7869) & " ghi v" & ChrW(224) & "o t" & ChrW(234) & "n file):"
        .Left = LEFT0: .Top = 282: .Width = RONG: .Height = 18
        .Font.Name = "Segoe UI": .Font.Size = 10
        .ForeColor = RGB(60, 60, 60)
        .BackColor = Me.BackColor
        .Visible = False
    End With
    With txtTen
        .Left = LEFT0: .Top = 302: .Width = RONG: .Height = 28
        .Font.Name = "Segoe UI": .Font.Size = 12
        .MaxLength = 60
        .Visible = False
    End With
    btnTao.Caption = "T" & ChrW(7840) & "O FILE"
    StyleNut btnTao, RGB(84, 130, 53), RGB(255, 255, 255)
    btnTao.Visible = False
    btnHuy.Caption = "H" & ChrW(7910) & "Y"
    StyleNut btnHuy, RGB(220, 220, 220), RGB(40, 40, 40)
    BoTri False
End Sub

' Sap xep vi tri nut Huy / Tao theo trang thai (co o go ten hay khong)
Private Sub BoTri(ByVal hienTen As Boolean)
    If hienTen Then
        btnTao.Visible = True
        btnTao.Left = LEFT0: btnTao.Width = 145: btnTao.Height = 34: btnTao.Top = 338
        btnHuy.Left = LEFT0 + 155: btnHuy.Width = 145: btnHuy.Height = 34: btnHuy.Top = 338
        Me.Height = 338 + 34 + 50
    Else
        btnHuy.Left = LEFT0: btnHuy.Width = RONG: btnHuy.Height = 32: btnHuy.Top = 282
        Me.Height = 282 + 32 + 50
    End If
End Sub

Private Sub Chon(ByVal ten As String)
    KetQua = ten
    Me.Hide
End Sub

Private Sub btn1_Click()
    Chon "Heo Kh" & ChrW(250) & "c N" & ChrW(243) & "ng"
End Sub
Private Sub btn2_Click()
    Chon "Heo Kh" & ChrW(250) & "c M" & ChrW(225) & "t"
End Sub
Private Sub btn3_Click()
    Chon "Heo Nguy" & ChrW(234) & "n N" & ChrW(243) & "ng"
End Sub
Private Sub btn4_Click()
    Chon "Heo Nguy" & ChrW(234) & "n M" & ChrW(225) & "t"
End Sub

Private Sub btn5_Click()
    lblTen.Visible = True
    txtTen.Visible = True
    BoTri True
    btn5.Enabled = False
    txtTen.SetFocus
End Sub

Private Sub btnTao_Click()
    If Trim(txtTen.Text) = "" Then
        lblTen.Caption = "Ch" & ChrW(432) & "a g" & ChrW(245) & " t" & ChrW(234) & "n! H" & ChrW(227) & "y g" & ChrW(245) & " t" & ChrW(234) & "n lo" & ChrW(7841) & "i h" & ChrW(224) & "ng:"
        lblTen.ForeColor = RGB(192, 0, 0)
        txtTen.SetFocus
        Exit Sub
    End If
    Chon Trim(txtTen.Text)
End Sub

Private Sub btnHuy_Click()
    KetQua = ""
    Me.Hide
End Sub

Private Sub UserForm_QueryClose(Cancel As Integer, CloseMode As Integer)
    If CloseMode = vbFormControlMenu Then
        Cancel = True
        KetQua = ""
        Me.Hide
    End If
End Sub
