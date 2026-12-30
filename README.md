# Distributed Communication & Flat Naming (Chord DHT Registry & Messaging)

## (A) Thông tin Trường, Môn học & Sinh viên

| Thông tin | Chi tiết |
| :--- | :--- |
| **Trường / Khoa** | Khoa Công nghệ Thông tin 2 — Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh |
| **Môn học phần** | `INT1405` — Các Hệ thống Phân tán (Distributed Systems) |
| **Nhóm bài tập** | Nhóm 1 — Bài điểm danh (Attendance Labs) |
| **Chương / Bài giảng** | Lecture 02 — Communication and Naming (Slide 38) |
| **Sinh viên thực hiện** | **Lê Vũ Hảo** |
| **Mã sinh viên** | `N23DCCN154` |
| **Email trường** | `n23dccn154@student.ptithcm.edu.vn` |
| **Giảng viên hướng dẫn** | TS. Lê Hà Thanh (`lehathanh@ptithcm.edu.vn`) |

---

## (B) Mô tả bài tập, Hướng dẫn cài đặt & Minh chứng thực thi

### 1. Mô tả bài tập theo yêu cầu môn học
Xây dựng hệ thống định danh phẳng phi tập trung sử dụng bảng băm phân tán Chord DHT (`m = 6 bits`, không gian `[0..63]`) và truyền thông TCP Socket:
- Giao tiếp giữa các node qua TCP Socket (không dùng chia sẻ bộ nhớ dùng chung).
- Xây dựng bảng định tuyến `Finger Table` với độ phức tạp tra cứu `O(log N)` cùng cơ chế `stabilize()` và `fix_fingers()`.
- Hỗ trợ *Location Independence* (thực thể đổi IP/Port vẫn tìm và gửi tin nhắn thành công) và chịu lỗi khi node rời mạng.

**Tiêu chí đánh giá (Rubric):**
- RPC Stub / Chord DHT Ring & Finger Table Configuration (40%)
- Resolution & Query Trace Verification (40%)
- Short Lab Summary & Fault-Tolerance Evidence (20%)

### 2. Cấu trúc thư mục dự án
- `chord_dht.py`: Cài đặt `ChordNode`, RPC qua TCP Socket, `Finger Table` `O(log N)`, stabilization, replica & key transfer.
- `demo_scenarios.py`: Chương trình chạy thử nghiệm toàn bộ 5 tình huống.
- `output/run_output.txt`: Nhật ký chạy thực nghiệm.
- `screenshots/demo_output.png`: Ảnh chụp màn hình kết quả chạy.
- `docs/Bao_Cao_Lab2_Chord_DHT.docx`: Báo cáo chi tiết bài thực hành.

### 3. Môi trường & Hướng dẫn cài đặt
- **Công nghệ sử dụng:** Python 3.8+ (thư viện chuẩn `socket`, `threading`, `json`, `hashlib`).
- **Cài đặt phụ thuộc:**
Không cần cài đặt thư viện ngoài.

### 4. Cách thực thi (chạy) chương trình
```bash
# Chạy đầy đủ 5 kịch bản (khởi tạo vòng Chord, định danh phẳng, đổi Port, Node Crash, Node Join)
python demo_scenarios.py
```

### 5. Ảnh chụp màn hình kết quả chạy chương trình
![Kết quả chạy chương trình Lab 02](screenshots/demo_output.png)

### 6. Báo cáo thiết kế, Phân tích kỹ thuật & Kết quả kiểm thử
#### 6.1. Thiết kế kiến trúc & Định tuyến Chord DHT
- Không gian định danh `M_BITS = 6` (`0..63`) dùng hàm băm `SHA-1 mod 64`. Mạng khởi tạo gồm 4 node `ID = 4, 18, 35, 52` lắng nghe qua TCP Socket (`127.0.0.1:8001–8004`), đồng bộ luồng bằng `threading.RLock()`.
- Mọi RPC (`FIND_SUCCESSOR`, `GET_PREDECESSOR`, `GET_SUCCESSOR_LIST`, `NOTIFY`, `STORE_KEY`, `GET_KEY`, `TRANSFER_KEYS`, `SEND_DIRECT_MSG`) đi hoàn toàn qua TCP Socket (`_send_rpc`).
- Bảng `Finger Table` tại mỗi node cập nhật định kỳ toàn bộ 6 mục `(ID + 2^i) mod 64` giúp thu hẹp không gian tìm kiếm theo lũy thừa bậc 2, đạt chi phí `O(log N)`.

#### 6.2. Location Independence & Khả năng chịu lỗi
- **Location Independence:** Client chỉ gửi tin theo tên phẳng `'Printer-Lab101'`; khi thiết bị đổi cổng từ `9001` sang `9099` và cập nhật lại bản ghi DHT, `Node 18` tự phân giải sang địa chỉ mới và chuyển thông điệp thành công.
- **Fault Tolerance & Dynamic Join:** Duy trì `successor_list` (tối đa 3 nút kế tiếp) và `replica_store` trên successor. Khi `Node 35` tắt đột ngột, vòng Chord tự khôi phục liên kết để tiếp tục phân giải; khi `Node 26` tham gia (`join`), dữ liệu trong khoảng trách nhiệm được bàn giao qua `TRANSFER_KEYS` và Finger Table hội tụ chính xác.

- Log đầy đủ của lần chạy kiểm thử gần nhất: [`output/run_output.txt`](output/run_output.txt)
- Báo cáo chi tiết định dạng Word đính kèm: [`docs/Bao_Cao_Lab2_Chord_DHT.docx`](docs/Bao_Cao_Lab2_Chord_DHT.docx)
