# NOTE – Theo dõi nhu cầu gửi lên (Tổ Tươi Sống)
**Phiên bản hiện tại: v1.5** – bản dùng thật có khóa nằm ở `ban_co_mat_khau/` (không đưa lên GitHub; có thêm bản nút xám dự phòng `..._nut_xam_du_phong.xlsm`); bản mẫu không khóa: `Theo_doi_Nhu_cau_v1.5_MAU_khong_khoa.xlsm`. Bản cũ v1.0–v1.4 ở `_backup/`.

## Lựa chọn đã chốt (Thi "ok hết đề xuất", 06/12/2026)
- Tính theo **tháng cần dùng** (phiếu gửi 02/12/2026 xin cho T1/2027 → tính vào T1/2027). Tháng dùng = tháng sau ngày gửi, sửa được.
- File .xlsm có nút. Chỉ theo dõi **số lượng gửi nhu cầu**, không theo dõi tồn kho. Chưa có số liệu năm trước.
- Trung bình/tháng = Tổng năm ÷ số tháng có gửi. Sang năm: bắt đầu lại từ T1.
- Thi giao Claude tự thiết kế form + nút tối ưu (06/12/2026).

## Cấu trúc v1.3 (Thi 06/12/2026: tách VPP riêng, thêm/xóa vật phẩm, nút có màu; chọn "ok hết đề xuất" = 1a)
- 6 sheet, code name: NHẬP=Sheet1 (hàng thường), NHẬP VPP=Sheet2, THEO DÕI NĂM=Sheet3, THEO DÕI VPP=Sheet4, LỊCH SỬ=Sheet5, DANH MỤC=Sheet6.
- 2 trang NHẬP cùng bố cục: C2 ngày, G2 tháng, H2 năm, A3 thanh thông báo, nút dòng 4, lưới dòng 7-66 (D = SL gửi vàng; G = ghi chú dòng ở NHẬP, công dụng ở NHẬP VPP; H kiểm tra; cột I ẩn = dòng trong DANH MỤC). Dòng trống tự trắng.
- DANH MỤC: B tên, C mã VT, D ĐVT, E phiếu, F nơi nhận, G công dụng, **H LOẠI (Hàng thường/VPP, bắt buộc)**, **I TRẠNG THÁI (Dùng/Ngưng)**, J–M ẩn = số thứ tự (form T, form VPP, theo dõi T, theo dõi VPP). Form chỉ hiện món đang Dùng; trang THEO DÕI hiện cả món Ngưng (ghi "(ngưng)").
- Nút THÊM VẬT PHẨM (nhảy tới dòng trống, điền sẵn "Dùng"; Thi gõ tên vì hộp InputBox mất dấu) và XÓA / NGƯNG DÙNG (chọn ô trên dòng, bấm: chưa có số liệu → xóa hẳn và dồn dòng; đã có → chuyển Ngưng). Có hỏi lại + sao lưu.
- Mã lần lưu có tiền tố T (hàng thường) / V (VPP): XÓA LẦN LƯU CUỐI mỗi trang chỉ xóa lần lưu của trang đó. LỊCH SỬ thêm cột K LOẠI.
- Nút màu = hình chữ nhật gán macro `[0]!Tên` (build vá XML sau khi xlsxwriter xuất). **CHƯA thử trên Excel thật (~20-25% có thể không bấm được)**; nếu hỏng dùng bản nút xám dự phòng (NUT=form).
- Hộp thoại tiếng Việt bằng MessageBoxW; kết quả hiện thêm ở thanh A3. Khóa 4+2 sheet bằng mật khẩu Thi đặt (KHÔNG ghi vào đây/GitHub; build bằng biến môi trường XLS_PASS); macro không cần mật khẩu vì chỉ ghi vào ô đã mở.
- Tự sao lưu vào `Sao_luu` (giữ 30 bản) trước khi lưu/xóa; lỗi ghi `log.txt`.

## Thêm ở v1.4 (Thi "ok" sau v1.3, kế hoạch gợi ý + sang năm mới)
- Hai trang NHẬP: cột E TB/THÁNG tính thẳng từ LỊCH SỬ (năm dùng ở H2; nếu năm này chưa có thì lấy năm trước, hiện "(trước)"); cột F **GỢI Ý** = TB làm tròn lên; nút **ĐIỀN SỐ GỢI Ý** (ô H4) chỉ điền ô vàng còn trống, không ghi đè số đã gõ. Cột ẩn I (dòng DANH MỤC), J (TB năm này), K (TB năm trước). Bỏ cột "lần gần nhất".
- Hai trang THEO DÕI: nút **SANG NĂM MỚI** (ô S3): lưu `Sao_luu\NAM_<năm>_<tên file>.xlsm`, đổi ô năm B3 của cả 2 bảng sang năm sau (bắt đầu lại từ T1). Lịch sử cũ giữ nguyên để tính TB năm trước. LỊCH SỬ chứa 2000 dòng (~6 năm).
- Test LibreOffice 45/45 (kể cả gợi ý, năm trước, sang năm mới). Chưa thử Excel thật.

## Thêm ở v1.5 (Thi 07/12/2026 mở v1.4 trong Excel thật: nút màu hiện đẹp; chọn "1 2" = IN PHIẾU + biểu đồ)
- Sheet `BIỂU ĐỒ` (Sheet7, nằm sau THEO DÕI VPP): ô vàng B3 = năm, B4 = mặt hàng (danh sách); bảng T1–T12 năm chọn / năm trước / đường trung bình; biểu đồ cột (năm chọn xanh đậm, năm trước xám) + đường TB cam; tiêu đề lấy từ ô A11 (kèm % so với năm trước). Nút VỀ TRANG NHẬP.
- Test LibreOffice 50/51 (1 lỗi là do tôi tính nhầm tháng trong bài test, không phải lỗi file). Chưa xác nhận biểu đồ trên Excel thật (tiêu đề lấy từ ô có thể hiện chậm).

## Việc còn lại / chờ Thi
- IN PHIẾU tự điền theo mẫu Word/Excel (chưa làm). Mẫu Word BM01-QT-ĐHSX-01 / BM02 có cột: MÃ VẬT TƯ, TÊN, ĐVT, NHU CẦU, TỒN KHO, BÌNH QUÂN/THÁNG, THÁNG 01, THỜI GIAN NHẬP HÀNG, LÝ DO; ký: Giám đốc ĐHSX, Trưởng đơn vị, Người lập. Có thể điền BÌNH QUÂN/THÁNG từ app. Đang chờ Thi chọn cách làm (xem câu hỏi cuối phiên 07/12/2026).
- Thi chưa trả lời: màng co, bút mỡ, mực ribbon, tem cân, kim bấm 24/6, ổ điện, sổ caro có gửi tháng này không.

## Công cụ build (`_cong_cu/`)
- `nhu_cau.bas` (nguồn VBA, chú thích không dấu) → `vba_convert.py` (đổi chữ có dấu thành ChrW, kiểm lỗi) → `make_vba_stub.py` (LibreOffice tạo vbaProject.bin) → `build_v15.py` (xlsxwriter + vá XML nút) ; dữ liệu mặt hàng ở `data.py`.
- Bài học: MsgBox mất dấu Việt; LibreOffice IsDate trả sai cho ô công thức ngày; LibreOffice không chịu tên biến `base` (đã đổi `tenGoc`); xlsxwriter không lưu kết quả tính nên LibreOffice phải calculateAll khi test.

## Trạng thái kiểm tra
- LibreOffice: công thức 0 lỗi; v1.3 test 32/32 (thay hộp thoại bằng bản giả), kể cả khi các sheet đang khóa; LibreOffice không gán Empty vào ô nên macro dồn dòng tự ClearContents. **CHƯA thử Excel thật**: rủi ro ~15-20% lỗi biên dịch/nút. Nhờ Thi: mở file → Alt+F11 → Debug → Compile VBAProject; bấm thử từng nút.

## Chưa nhập – chờ Thi xác nhận
- Màng co 60 (phiếu ghi 01/12/2026), Bút mỡ 24 (ghi 01/11/2026): nghi phiếu cũ. Mực ribbon 5, tem cân 15: "bỏ tháng này". Kim bấm 24/6, Ổ điện, Sổ caro: không có số lượng.
