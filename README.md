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

- Log đầy đủ của lần chạy kiểm thử gần nhất được lưu tại: [`output/run_output.txt`](output/run_output.txt)
- Báo cáo chi tiết định dạng Word đính kèm tại: [`docs/Bao_Cao_Lab2_Chord_DHT.docx`](docs/Bao_Cao_Lab2_Chord_DHT.docx)
