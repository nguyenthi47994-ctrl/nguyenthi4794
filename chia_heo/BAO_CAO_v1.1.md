# BÁO CÁO v1.1 - File chia heo ToTS (01/12/2026)

## Kết quả kiểm tra tự động (dữ liệu ngày 01/12/2026)
| Mục | Kết quả |
|---|---|
| Đùi rọi khúc: phơi 306 = sheet in 306 | ĐẠT |
| Heo nguyên mảnh: phơi 8 = sheet in 8 | ĐẠT |
| FAST đùi 268 = Thành Phố 268; FAST rọi 268 | ĐẠT |
| Tổng rổ | 268x2 + 8x3 = 560 rổ (Miền Tây 38x2 = 76 rổ) |
| Tổng PKD ghi (phơi Thành Phố) | 243, cộng thật 245 (lệch 2) - CHÚ Ý, báo PKD |
| Mã cửa hàng trùng | 6 mã / 12 dòng - CÓ LỖI, dữ liệu chưa đụng, chờ Thi |

## Mã trùng ở sheet Thành Phố (số dòng là dòng mới v1.1)
| Mã | Dòng | Tuyến | Tên |
|---|---|---|---|
| ST001246 | 96 và 101 | CH 251 | CF Đô xá Cư Thành / CF Cư Xá Đô Thành |
| ST000531 | 220 và 545 | Nhóm 2 / Nhóm 5 | Sa 46 Ng Thị Kiểu / Satra 46-46A Nguyễn Thị Kiểu |
| ST000817 | 331 và 458 | Nhóm 3 / Nhóm 4 | CF CC Eastern |
| ST000851 | 361 và 376 | Nhóm 3 | CF 182 Phan Văn Hân |
| ST000658 | 483 và 485 | Nhóm 4 | CF 196 Tam Bình / CF Tam Bình |
| ST000107 | 529 và 544 | Nhóm 5 | CF 292 Trần Thị Cờ |

## Thử chạy macro (LibreOffice, không phải Excel)
- In phiếu Miền Tây: 23 phiếu, 38 mảnh = 76 rổ. ĐÚNG.
- In phơi Thành Phố: 34 trang, 268 + 8 = 560 rổ; cảnh báo 6 dòng trùng mã. ĐÚNG.
- XÓA phơi Tỉnh -> KIỂM TRA đổi số; NẠP lại -> trở về 306 = 306. ĐÚNG.
- XÓA + NẠP FAST: giữ nguyên số dòng, đối chiếu 268 = 268. ĐÚNG.
- Thêm cửa hàng lạ có số 2 -> KIỂM TRA báo LỆCH +2 và "1 cửa hàng không có trong danh sách in". ĐÚNG.
- Sửa số phơi lệch FAST -> KIỂM TRA báo LỆCH -2. ĐÚNG.

## Chưa kiểm được
- Chạy macro và mở file trong Excel thật (ước tính 10-15% có thể gặp lỗi nhỏ ở lần chạy đầu).
- Sao lưu tự động `_backup` (cần Windows, LibreOffice không có công cụ này).
- Hộp chọn file (GetOpenFilename) và hộp nhập số thứ tự (đã thay bằng đường dẫn cố định khi thử).

## Cập nhật theo yêu cầu Thi (01/12/2026)
- Bỏ toàn bộ phần kg (cột Min/Max, kg đùi, kg rọi, mục kiểm tra thiếu cân).
- Không xóa dòng dữ liệu nào (giữ phương án 3). Thử lại in Miền Tây (23 phiếu, 76 rổ) và in Thành Phố (34 trang, 560 rổ): ĐÚNG.
