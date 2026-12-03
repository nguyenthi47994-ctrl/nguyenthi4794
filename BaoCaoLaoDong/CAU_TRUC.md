# CẤU TRÚC FILE BÁO CÁO LAO ĐỘNG – KHO + BỐC XẾP (v2.2)

> Cách dùng: khi cần sửa, Thi gửi Claude **file này + file .xlsm đang dùng + ảnh chỗ cần sửa**.
> Claude đọc file này là biết toàn bộ cấu trúc, sửa đúng chỗ, không làm hỏng chỗ khác.

---

## 1. THÔNG TIN CHUNG

| Mục | Giá trị |
|---|---|
| Tên file | `BAO_CAO_LAO_DONG_v2.2.xlsm` |
| Phiên bản | v2.2 (03/12/2026) |
| Excel | Excel 2016, Windows 10 (không dùng FILTER / TEXTJOIN / IFS) |
| Mục tiêu | Gõ lịch 1 lần → ra phiếu báo lao động 7 ngày cho Kho và Bốc Xếp |
| Macro | 1 module tên `BaoCao` (không có code trong ThisWorkbook / Sheet) |
| Khóa | Toàn bộ sheet khóa, **không mật khẩu** |
| Mã nguồn tạo file | thư mục `BaoCaoLaoDong/tools/` trên GitHub (xem mục 9) |

---

## 2. DANH SÁCH SHEET (theo thứ tự)

| # | Tên sheet | Việc | Gõ được ở đâu |
|---|---|---|---|
| 1 | `IN PHIEU` | Bảng điều khiển: chọn chế độ, nút in, bảng kiểm tra | Chỉ ô **C4** (chế độ) |
| 2 | `LICH KHO` | Lịch phân công Kho (y chang form cũ, tuần 30.11) | **E4** (ngày thứ Hai), **E5:K32** (tên) |
| 3 | `LICH BOC XEP` | Lịch phân công Bốc Xếp (y chang form cũ) | **E5:K21** (tên) |
| 4 | `DANH SACH` | Danh sách nhân sự chung 2 tổ (tối đa 60 người) | **B5:E64** |
| 5 | `PHIEU KHO` | 7 phiếu Kho (mỗi phiếu 1 trang A4 dọc) | Không (toàn công thức) |
| 6 | `PHIEU BOC XEP` | 7 phiếu Bốc Xếp | Không |
| 7 | `TONG HOP TUAN` | Mỗi người × 7 ngày | Không |
| 8 | `HUONG DAN` | Hướng dẫn sử dụng | Không |
| 9 | `TINH TOAN` | **Ẩn**. Bảng tính trung gian, mọi phiếu lấy số từ đây | Không |

Muốn sửa chỗ bị khóa: **Review → Unprotect Sheet** (không có mật khẩu), sửa xong **Protect Sheet** lại.

---

## 3. LỊCH (2 sheet LICH)

### 3.1 Vị trí
| Mục | LICH KHO | LICH BOC XEP |
|---|---|---|
| Ngày thứ Hai | **E4** (gõ tay, nền vàng) | E4 = `'LICH KHO'!E4` (tự theo) |
| Ngày Thứ 3 → CN | F4:K4 = `$E$4+1` … `$E$4+6` | giống |
| Cột ngày | **E → K** (E = Thứ 2 … K = CN) | giống |
| Dòng công việc | **5 → 25** | **5 → 16** |
| Dòng nghỉ ca / nghỉ phép | **26 → 32** | **17 → 21** |
| Cột CA (không in) | **L5:L32** | **L5:L21** |
| Vùng in | A1:K39 | A1:K23 |

### 3.2 Cột L – CA
- Giá trị: `Sáng` / `Đêm` / `Nghỉ` (danh sách chọn).
- Quy tắc lúc tạo: giờ vô < 12h → Sáng; dòng nghỉ → Nghỉ; còn lại → Đêm.
- Mỗi ô tên tính theo CA của **dòng** chứa nó.

### 3.3 Quy tắc gõ
- **Mỗi ô chỉ 1 tên**, gõ đúng **TÊN GỌI** trong DANH SACH. Không ghi chú trong ô.
- Ô tên có danh sách chọn lấy từ `'DANH SACH'!$C$5:$C$64`. Cho gõ tự do, sai thì tô đỏ.

### 3.4 Tô màu tự động
| Màu | Điều kiện |
|---|---|
| ĐỎ | Tên không có trong DANH SACH → **phiếu không tính ô này** |
| CAM | 1 người có mặt ≥ 2 chỗ trong cùng ngày (tính cả 2 tổ) |
| Cột L đỏ | Dòng có tên nhưng chưa chọn CA |

---

## 4. DANH SACH

| Cột | Nội dung |
|---|---|
| A | STT (công thức) |
| B | Họ và tên (in lên phiếu) |
| C | **Tên gọi** – phải trùng với tên gõ trong lịch, **không được trùng nhau** (trùng tô đỏ) |
| D | Tổ chính: `KHO` hoặc `BX` |
| E | Ghi chú (Cung ứng…) |

Dòng 5 → 64. **Thứ tự trong DANH SACH = thứ tự trên phiếu.**

---

## 5. CÁCH TÍNH (logic chính)

### 5.1 Người nằm ở phiếu tổ nào (mỗi ngày)
1. Có tên trong **LICH KHO** ngày đó → phiếu **KHO**.
2. Không có, nhưng có trong **LICH BOC XEP** → phiếu **BX**.
3. Không có ở đâu → phiếu **tổ chính**, dòng **tô vàng** (thiếu tên).

→ Chuyển tổ vài ngày: chỉ cần gõ tên vào lịch tổ kia. Chuyển hẳn: đổi cột D (Tổ chính).

### 5.2 Đánh dấu trên phiếu
| Cột phiếu | Khi nào |
|---|---|
| Ca Sáng = `X` | Tên nằm ở dòng có CA = Sáng |
| Ca Đêm = `X` | Tên nằm ở dòng có CA = Đêm |
| Nghỉ = `CA` | Tên nằm ở dòng có CA = Nghỉ |
| Dòng CAM | Người có ≥ 2 dấu (bị xếp 2 chỗ) |
| Dòng VÀNG | Người không có dấu nào (thiếu tên) |

### 5.3 Sheet TINH TOAN (ẩn)
- Cột A = Tên gọi (`TRIM('DANH SACH'!C5)`), cột B = Tổ chính (BX hoặc KHO).
- Mỗi ngày **10 cột**, ngày d (0 = Thứ 2 … 6 = CN) bắt đầu ở cột số `3 + d×10`:

| Cột thứ | Tên | Công thức (ví dụ ngày Thứ 2, dòng 5) |
|---|---|---|
| +0 (C) | nKho | `COUNTIF('LICH KHO'!$E$5:$E$32,$A5)` |
| +1 (D) | nBX | `COUNTIF('LICH BOC XEP'!$E$5:$E$21,$A5)` |
| +2 (E) | Tổ | `IF(C5>0,"KHO",IF(D5>0,"BX",$B5))` |
| +3 (F) | Sáng | `COUNTIFS(lịch Kho,tên, cột L,"Sáng") + COUNTIFS(lịch BX,…)` |
| +4 (G) | Đêm | như trên với "Đêm" |
| +5 (H) | Nghỉ | như trên với "Nghỉ" |
| +6 (I) | idxKHO | số thứ tự trong phiếu KHO: `COUNTIF(E$5:E5,"KHO")` |
| +7 (J) | idxBX | số thứ tự trong phiếu BX |
| +8 (K) | Tổng | `F5+G5+H5` (0 = thiếu tên, >1 = trùng) |
| +9 (L) | Chuyển | 1 nếu có lịch và tổ ngày đó ≠ tổ chính |

Ngày Thứ 3 bắt đầu cột M, Thứ 4 cột W, Thứ 5 AG, Thứ 6 AQ, Thứ 7 BA, CN BK.

---

## 6. PHIẾU (PHIEU KHO / PHIEU BOC XEP)

- 7 khối, mỗi khối **40 dòng = 1 trang A4 dọc**. Khối ngày d bắt đầu ở dòng `1 + d×40` (1, 41, 81, 121, 161, 201, 241).
- Trong 1 khối (s = dòng đầu khối):

| Dòng | Nội dung |
|---|---|
| s | "Kho Vận" + tiêu đề PHIẾU BÁO LAO ĐỘNG |
| s+1 | "Tổ: TƯƠI SỐNG_Kho" / "Tổ: TƯƠI SỐNG_Nhóm BX" |
| s+2 | Ngày dd/mm/yyyy (Thứ …) |
| s+4, s+5 | Tiêu đề bảng: STT, Họ và Tên, TÊN, Ca Sáng, Ca Đêm, Nghỉ phép/Nghỉ ca |
| s+6 → s+35 | **30 dòng người** |
| s+36 | Tổng cộng |
| s+37 | Báo đỏ nếu > 30 người |
| s+38 | Ban điều hành Tổ |

- Cột **G ẩn**: vị trí người trong DANH SACH = `MATCH(k, TINH TOAN cột idx, 0)`.
- Cột B, C, D, E, F lấy bằng `INDEX(..., G)`.
- Có ngắt trang sau mỗi khối. Chân trang: "Báo cáo lao động v2.2 – Trang x/7".

---

## 7. SHEET IN PHIEU (bảng điều khiển)

| Ô / vùng | Nội dung |
|---|---|
| B1, B2 | Tiêu đề + tuần (công thức theo `'LICH KHO'!E4`) |
| **C4** | Chế độ: `XEM TRƯỚC` / `IN NGAY` (macro chỉ xem có chữ "XEM" hay không) |
| C6:I6 | Thứ + ngày (ngày hôm nay tô đỏ) |
| C7:J9 | Lưới nút: hàng 7 = KHO, 8 = BỐC XẾP, 9 = CẢ 2 TỔ; cột C→I = Thứ 2→CN, J = CẢ TUẦN |
| Dòng 13 | Người THIẾU TÊN trong lịch (theo ngày) |
| Dòng 14 | Ô tên gõ SAI |
| Dòng 15 | Người bị xếp 2 chỗ |
| Dòng 16 | Người làm tổ khác (chuyển tổ) |
| Dòng 17, 18 | Số người trên phiếu KHO / BX |
| Dòng 22 | 4 nút quản lý |

---

## 8. MACRO (module `BaoCao`) VÀ NÚT

### 8.1 Danh sách macro
| Macro | Việc |
|---|---|
| `In_K1` … `In_K7`, `In_KT` | In phiếu KHO ngày 1–7 / cả tuần |
| `In_B1` … `In_B7`, `In_BT` | In phiếu BỐC XẾP |
| `In_C1` … `In_C7`, `In_CT` | In cả 2 tổ |
| `InPhieu(toIdx, ngay)` | Lõi in: toIdx 1 = KHO, 2 = BX, 3 = cả 2; ngay 1–7, 0 = cả tuần |
| `KiemTraTruocKhiIn` | Báo ô tên SAI + người THIẾU TÊN (kèm tên) của tổ + ngày đang in. YES = in tiếp, NO = dừng |
| `InMotKhoi` | In 1 ngày: tạm đổi vùng in sang khối 40 dòng, in xong trả lại |
| `InTongHop` | In sheet TONG HOP TUAN |
| `VeBangIn` | Về sheet IN PHIEU |
| `ThemNhanSu` | Nhảy tới dòng trống đầu tiên trong DANH SACH |
| `XoaNhanSu` → `XoaDong(r)` | Xóa người ở dòng đang chọn, dồn các dòng dưới lên |
| `TuanMoi` | Hỏi YES/NO → xóa tên E5:K32 (Kho) + E5:K21 (BX), E4 cộng 7 ngày. **Không sao lưu, không tự lưu** |
| `MoKhoa` / `Khoa` | Mở / khóa sheet (không mật khẩu), nút dùng để chạy toàn quyền |
| `Hoi` | Hiện hộp thông báo tiếng Việt có dấu (MessageBoxW của Windows) |
| `V("...")` + `Hex4` | Đổi mã `\uXXXX` thành chữ có dấu (code VBA chỉ chứa chữ không dấu) |
| `SS(giá trị)` | Đổi giá trị ô sang chữ an toàn (ô lỗi #N/A → rỗng) |

### 8.2 Vị trí nút (nút không hiện khi in)
| Sheet | Nút |
|---|---|
| IN PHIEU | 24 nút IN (lưới C7:J9) + THÊM NHÂN SỰ, XÓA NHÂN SỰ, IN TỔNG HỢP TUẦN, TUẦN MỚI |
| LICH KHO | IN PHIẾU », TUẦN MỚI (hàng 2) |
| LICH BOC XEP | IN PHIẾU » (hàng 2) |
| DANH SACH | THÊM, XÓA, VỀ BẢNG IN (cột G) |
| PHIEU KHO / PHIEU BOC XEP | VỀ BẢNG IN PHIẾU (cột H) |
| TONG HOP TUAN | VỀ BẢNG IN PHIẾU, IN TỔNG HỢP TUẦN (cột S) |

---

## 9. MÃ NGUỒN TẠO FILE (cho Claude)

GitHub: repo `nguyenthi4794`, nhánh `claude/amazing-shannon-srti2x`, thư mục `BaoCaoLaoDong/tools/`.

| File | Việc |
|---|---|
| `tao_file.py` | Tạo toàn bộ file Excel (đọc form lịch tháng 11 + 2 phiếu cũ làm mẫu) |
| `BaoCao_src.bas` | Mã macro gốc (UTF-8, chữ có dấu nằm trong `V("...")`) |
| `BaoCao.bas` | Mã macro sau khi đổi chữ có dấu sang `\uXXXX` (tự sinh) |
| `lo_vba.py` | Dùng LibreOffice tạo `vbaProject.bin` từ file .bas |
| `xlsm_tool.py` | Ghép macro + nút bấm vào file → .xlsm |

Lệnh tạo lại file:
```
python3 tools/tao_file.py <phieu_kho_cu.xlsm> <phieu_bx_cu.xlsm> <lich_kho_T11.xlsx> <lich_bx_T11.xlsx> BAO_CAO_LAO_DONG_vX.Y.xlsm
```
File Excel có họ tên nhân viên **không đưa lên GitHub** (repo công khai).

---

## 10. GIỚI HẠN HIỆN TẠI

| Giới hạn | Số | Muốn tăng thì báo Claude |
|---|---|---|
| Nhân sự trong DANH SACH | 60 người | |
| Người trên 1 phiếu (1 tổ, 1 ngày) | 30 người | phiếu báo đỏ nếu vượt |
| Dòng lịch Kho / BX | 28 / 17 dòng | thêm dòng phải sửa mã nguồn |

---

## 11. BÀI HỌC KHI SỬA (cho Claude)

1. Excel khắt khe hơn LibreOffice: **không dùng `CLng("&H...&")`**, tránh đổi chuỗi sang số. LibreOffice chạy được chưa chắc Excel chạy được.
2. VBA chỉ chứa chữ không dấu. Chữ có dấu viết trong `V("...")` ở `BaoCao_src.bas`, script tự đổi.
3. Không dùng `Dir` / `MkDir` / `SaveCopyAs` (lỗi "Bad file name" trên máy Thi).
4. LibreOffice không nhận tham số `AllowFormattingColumns` của Protect.
5. LibreOffice chạy ẩn không dùng được `ActiveCell` / `Select` → logic tách riêng (như `XoaDong`) để test.
6. Office của Thi báo "Product Activation Failed": có thể không lưu được file, không phải lỗi file.

---

## 12. LỊCH SỬ PHIÊN BẢN

| Bản | Nội dung |
|---|---|
| v1.0 | File .xlsx đầu tiên: danh sách, 2 lịch, 2 phiếu 7 ngày |
| v1.1 | 2 sheet LICH chép y chang form lịch tháng 11, cột CA ở cột L |
| v1.2 | Thêm TỔNG HỢP TUẦN, khóa phiếu, 5 nút macro (.xlsm) |
| v2.0 | Bảng IN PHIEU, báo thiếu tên trước khi in, thêm/xóa nhân sự, thông báo có dấu |
| v2.1 | Sửa lỗi Type mismatch (hàm Hex4), chống lỗi ô #N/A |
| v2.2 | TUẦN MỚI chỉ xóa tên (bỏ sao lưu); khóa toàn bộ không mật khẩu, chỉ mở ô nhập lịch |
