# Dữ liệu mặt hàng + phiếu 02/12/2026 (dùng chung cho các bản build)
import datetime
items = [  # (tên, mã VT, ĐVT, phiếu, nơi nhận)
 ("Bình nước uống 19 lít","","Bình","1-Nhu cầu nước","P. Hành chính"),
 ("Giấy A4","","Thùng","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Thun lớn","","Kg","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Thun nhỏ","","Kg","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Bút lông kim đỏ","","Cây","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Viết bi Thiên Long (xanh)","","Cây","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Bao tay cao su","","Hộp","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Mực đóng mộc xanh","","Bình","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Sáp đếm tiền","","Hộp","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Kim bấm số 10 (hộp lớn)","","Hộp","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Đồ gỡ kim","","Kg","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Bút lông dầu mực đỏ","","Hộp","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Etiquet","","Kg","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Nước rửa tay 180g","","Chai","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Bút lông bảng (xanh)","","Cây","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Ghim kẹp giấy","","Hộp","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Kim bấm 24/6 (hộp nhỏ)","","Hộp","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Ổ điện","","Cái","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Sổ caro 25*35 dày","","Cuốn","4-Văn phòng phẩm","Tổ Văn Phòng"),
 ("Tem dán Te-food","","Cái","2-Tem dán Te-food","P.ĐHSX - Xưởng bao bì"),
 ("Vòng vận chuyển","","Cái","3-Vòng vận chuyển","P.ĐHSX"),
 ("Giấy decal nhiệt 58x40","2001146010","Cuộn","5-Tem cân Cas","P.ĐHSX"),
 ("Màng co quấn pallet","","Cuộn","6-Màng co","P.ĐHSX"),
 ("Bao đục 52 lỗ màu trắng (60x100cm)","","Kg","7-Bao đóng heo","P.ĐHSX"),
 ("Bao đục 52 lỗ màu đỏ (60x100cm)","","Kg","7-Bao đóng heo","P.ĐHSX"),
 ("Tấm PE 50x70 cấp đông","5008001135","Kg","8-Tấm PE","P.ĐHSX"),
 ("Túi PE 6x10","5008001131","Kg","9-Bao bỏ Etiquet","P.ĐHSX"),
 ("Mực in Ribbon 80mm x 300m","2001102652","Cuộn","10-Mực in heo khúc","P.ĐHSX"),
 ("Tem cân điện tử (2000 cái/cuộn)","7001008377","Cuộn","10-Mực in heo khúc","P.ĐHSX"),
 ("Bút mỡ","","Cây","11-Bút mỡ","P.ĐHSX"),
]
d1 = datetime.date(2026,12,2)
first = {
 "Bình nước uống 19 lít":15,"Giấy A4":20,"Thun lớn":2,"Thun nhỏ":2,"Bút lông kim đỏ":4,
 "Viết bi Thiên Long (xanh)":40,"Bao tay cao su":3,"Mực đóng mộc xanh":5,"Sáp đếm tiền":4,
 "Kim bấm số 10 (hộp lớn)":2,"Đồ gỡ kim":2,"Bút lông dầu mực đỏ":1,"Etiquet":20,
 "Nước rửa tay 180g":2,"Bút lông bảng (xanh)":2,"Ghim kẹp giấy":2,
 "Tem dán Te-food":12000,"Vòng vận chuyển":12000,"Giấy decal nhiệt 58x40":32,
 "Bao đục 52 lỗ màu trắng (60x100cm)":800,"Bao đục 52 lỗ màu đỏ (60x100cm)":800,
 "Tấm PE 50x70 cấp đông":50,"Túi PE 6x10":5,
}

VPP_PHIEU = "4-Văn phòng phẩm"
def loai(item):  # item = bộ 5 phần tử
    return "VPP" if item[3]==VPP_PHIEU else "Hàng thường"
cong_dung = {
 "Bình nước uống 19 lít":"Nước uống cho nhân viên Tổ Tươi Sống",
 "Giấy A4":"Sử dụng cho phiếu Nhập Xuất hàng","Thun lớn":"Cột chứng từ","Thun nhỏ":"Cột chứng từ, vòng vận chuyển",
 "Bút lông kim đỏ":"Ghi vòng vận chuyển, ghi giấy etiquet","Viết bi Thiên Long (xanh)":"Giao hàng, ghi số lượng hàng hóa",
 "Bao tay cao su":"Chia lòng, bốc hàng ST","Mực đóng mộc xanh":"Mực đóng mộc",
 "Sáp đếm tiền":"Phân liên xuất kho và bấm phiếu xuất kho giao hàng","Kim bấm số 10 (hộp lớn)":"Bấm phiếu xuất kho",
 "Đồ gỡ kim":"Gỡ kim","Bút lông dầu mực đỏ":"Ghi hàng nhập lòng từ các đại lý nhập hàng",
 "Etiquet":"Dùng lót tem dán cho heo khúc nóng","Nước rửa tay 180g":"Vệ sinh tay khi soạn hàng, bắn hàng",
 "Bút lông bảng (xanh)":"Ghi bảng","Ghim kẹp giấy":"Ghim chứng từ","Kim bấm 24/6 (hộp nhỏ)":"Bấm phiếu xuất kho",
 "Ổ điện":"Sử dụng cho cân Cas đóng heo khúc","Sổ caro 25*35 dày":"Ghi thông tin",
 "Tem dán Te-food":"Thực hiện việc truy xuất nguồn gốc","Vòng vận chuyển":"Thực hiện việc truy xuất nguồn gốc",
 "Giấy decal nhiệt 58x40":"Sử dụng trong máy in cân Cas để đóng heo khúc","Màng co quấn pallet":"Dùng cho đóng heo bên và hàng lẻ ST",
 "Bao đục 52 lỗ màu trắng (60x100cm)":"Dùng trong đóng heo khúc đùi","Bao đục 52 lỗ màu đỏ (60x100cm)":"Dùng trong đóng heo khúc rọi",
 "Tấm PE 50x70 cấp đông":"Lót heo bên và lòng heo","Túi PE 6x10":"Bao giấy Etiquet, tránh tiếp xúc trực tiếp với sản phẩm",
 "Mực in Ribbon 80mm x 300m":"Sử dụng trong máy in đóng heo khúc","Tem cân điện tử (2000 cái/cuộn)":"Sử dụng trong máy in đóng heo khúc",
 "Bút mỡ":"Dùng để ghi trên heo bên",
}
