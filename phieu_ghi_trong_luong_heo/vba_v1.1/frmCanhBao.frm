VERSION 5.00
Begin {C62A69F0-16DC-11CE-9E98-00AA00574A4F} frmCanhBao 
   Caption         =   "Thong bao"
   ClientHeight    =   3200
   ClientLeft      =   45
   ClientTop       =   390
   ClientWidth     =   5000
   StartUpPosition =   1  'CenterOwner
   Begin MSForms.Label lblBanner 
      Caption         =   "CANH BAO"
      Height          =   30
      Left            =   0
      TabIndex        =   0
      Top             =   0
      Width           =   300
   End
   Begin MSForms.Label lblNoiDung 
      Caption         =   "Noi dung"
      Height          =   60
      Left            =   20
      TabIndex        =   1
      Top             =   50
      Width           =   260
   End
   Begin MSForms.CommandButton btnCo 
      Caption         =   "OK"
      Height          =   30
      Left            =   20
      TabIndex        =   2
      Top             =   130
      Width           =   120
   End
   Begin MSForms.CommandButton btnKhong 
      Caption         =   "Huy"
      Height          =   30
      Left            =   160
      TabIndex        =   3
      Top             =   130
      Width           =   120
   End
End
Attribute VB_Name = "frmCanhBao"
Attribute VB_GlobalNameSpace = False
Attribute VB_Creatable = False
Attribute VB_PredeclaredId = True
Attribute VB_Exposed = False
Option Explicit

Public KetQua As Boolean

Private Sub UserForm_Initialize()
    KetQua = False
    Me.BackColor = RGB(255, 255, 255)
    Me.Width = 400
    Me.Height = 215
    With lblBanner
        .Left = 0: .Top = 0: .Width = 400: .Height = 34
        .Font.Name = "Segoe UI": .Font.Size = 13: .Font.Bold = True
        .ForeColor = RGB(255, 255, 255)
        .TextAlign = fmTextAlignLeft
        .WordWrap = False
    End With
    With lblNoiDung
        .Left = 24: .Top = 48: .Width = 345: .Height = 80
        .Font.Name = "Segoe UI": .Font.Size = 11
        .ForeColor = RGB(40, 40, 40)
        .BackColor = RGB(255, 255, 255)
        .WordWrap = True
    End With
    With btnCo
        .Top = 136: .Height = 34: .Width = 160
        .Font.Name = "Segoe UI": .Font.Size = 11: .Font.Bold = True
        .TakeFocusOnClick = False
    End With
    With btnKhong
        .Top = 136: .Height = 34: .Width = 160
        .Font.Name = "Segoe UI": .Font.Size = 11: .Font.Bold = True
        .TakeFocusOnClick = False
    End With
End Sub

' Dat noi dung, goi truoc khi Show. nutKhong = "" -> chi 1 nut
Public Sub Cau(ByVal tieuDe As String, ByVal noiDung As String, _
        ByVal nutCo As String, ByVal nutKhong As String, ByVal mau As Long)
    Me.Caption = tieuDe & " - " & PHIEN_BAN
    lblBanner.Caption = "  " & tieuDe
    lblBanner.BackColor = mau
    lblNoiDung.Caption = noiDung
    btnCo.Caption = nutCo
    btnCo.BackColor = mau
    btnCo.ForeColor = RGB(255, 255, 255)
    If nutKhong = "" Then
        btnKhong.Visible = False
        btnCo.Left = (400 - 160) / 2 - 4
        btnCo.Default = True
    Else
        btnKhong.Visible = True
        btnKhong.Caption = nutKhong
        btnKhong.BackColor = RGB(220, 220, 220)
        btnKhong.ForeColor = RGB(40, 40, 40)
        btnCo.Left = 24
        btnKhong.Left = 400 - 24 - 160 - 8
        btnKhong.Default = True
    End If
End Sub

Private Sub btnCo_Click()
    KetQua = True
    Me.Hide
End Sub

Private Sub btnKhong_Click()
    KetQua = False
    Me.Hide
End Sub

Private Sub UserForm_QueryClose(Cancel As Integer, CloseMode As Integer)
    If CloseMode = vbFormControlMenu Then
        Cancel = True
        KetQua = False
        Me.Hide
    End If
End Sub
