# NOTE – Theo dõi nhu cầu gửi lên (Tổ Tươi Sống)
**Phiên bản hiện tại: v1.0** (file `Theo_doi_Nhu_cau_v1.0.xlsx`, tạo bằng `_cong_cu/build_v10.py`)

## Lựa chọn đã chốt (Thi "ok hết đề xuất", 06/12/2026)
- Tính theo **tháng cần dùng** (phiếu gửi 12/2026 xin cho T1/2027 → tính vào T1/2027). Tháng dùng = tháng sau ngày gửi.
- Loại file: Excel có nút (.xlsm) – làm ở v1.1. v1.0 là .xlsx chưa có nút.
- Chỉ theo dõi **số lượng gửi nhu cầu** (không theo dõi tồn kho).
- Không có số liệu các tháng trước. Trung bình = Tổng năm ÷ số tháng có gửi.
- Sang năm: bắt đầu lại từ T1 (nút "Sang năm mới" ở v1.2: lưu bản sao năm cũ rồi xóa lịch sử).

## Cấu trúc v1.0
- Sheet `THEO DÕI NĂM`: ô B3 = năm; 60 dòng mặt hàng, T1–T12, tổng, số tháng có gửi, TB/tháng, tháng cao nhất, tháng gần nhất.
- Sheet `DANH MỤC`: 30 mặt hàng (tối đa 60). Sheet `LỊCH SỬ`: 2000 dòng, chọn mặt hàng bằng danh sách.
- Đã nhập phiếu 02/12/2026 (23 dòng).

## Chưa nhập – chờ Thi xác nhận
- Màng co 60 cuộn (phiếu ghi ngày nhập 01/12/2026), Bút mỡ 24 cây (ghi 01/11/2026): nghi phiếu cũ chưa cập nhật.
- Mực ribbon 5, tem cân điện tử 15: phiếu ghi "bỏ tháng này".
- Kim bấm 24/6, Ổ điện, Sổ caro: không có số lượng.

## Kế hoạch
- v1.1: sheet NHẬP (form) + nút Lưu / Xóa dòng cuối (macro, xlsm). Nhớ: Excel thật khó tính hơn LibreOffice – nhờ Thi Debug → Compile.
- v1.2: sheet ĐỀ XUẤT (gợi ý số lượng tháng sau theo trung bình), biểu đồ, nút Sang năm mới (tự backup).
