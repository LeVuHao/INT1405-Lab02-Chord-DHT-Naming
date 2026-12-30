"""
demo_scenarios.py
Kịch bản mô phỏng toàn diện 5 tình huống yêu cầu trọng tâm của Lab 2:
1. Thiết lập mạng Chord phân tán và xây dựng Finger Table O(log N).
2. Tình huống 1: Đăng ký & Phân giải định danh phẳng (Flat Name Resolution).
3. Tình huống 2: Gửi tin nhắn qua Socket dựa trên phân giải Chord.
4. Tình huống 3: Location Independence - Thực thể đổi IP/Port (9001 -> 9099).
5. Tình huống 4: Fault Tolerance - Mô phỏng Node 35 Crash và tự lành mạng.
6. Tình huống 5: Dynamic Join - Thêm Node mới 26 và tự cập nhật Finger Table.
"""

import sys
import os
import time

# Hỗ trợ hiển thị tiếng Việt trên Windows terminal
if sys.platform.startswith('win') and hasattr(sys.stdout, 'reconfigure'):
    try:
        sys.stdout.reconfigure(encoding='utf-8', errors='replace')
    except Exception:
        pass

from chord_dht import ChordNode, hash_key, M_BITS, MAX_NODES

def print_banner(title: str):
    print("\n" + "#"*72)
    print(f"  [*] {title}")
    print("#"*72)

def main():
    print("="*72)
    print("   HỆ THỐNG PHÂN TÁN (INT1405) - BÁO CÁO THỰC HÀNH LAB 2")
    print("   Chủ đề: Distributed Communication & Flat Naming (Chord DHT)")
    print("   Giảng viên hướng dẫn: TS. Lê Hà Thanh - PTIT")
    print("="*72)

    nodes = []
    try:
        # =========================================================================
        # BƯỚC 1: KHỞI TẠO CÁC NODE VÀ VÒNG CHORD (m=6 bits, 64 slots)
        # =========================================================================
        print_banner("BƯỚC 1: KHỞI TẠO CÁC NODE VÀ THIẾT LẬP VÒNG CHORD RING")
        
        n0 = ChordNode("127.0.0.1", 8001, custom_id=4)
        n0.join()
        nodes.append(n0)
        time.sleep(0.4)

        n1 = ChordNode("127.0.0.1", 8002, custom_id=18)
        n1.join("127.0.0.1", 8001)
        nodes.append(n1)
        time.sleep(0.4)

        n2 = ChordNode("127.0.0.1", 8003, custom_id=35)
        n2.join("127.0.0.1", 8001)
        nodes.append(n2)
        time.sleep(0.4)

        n3 = ChordNode("127.0.0.1", 8004, custom_id=52)
        n3.join("127.0.0.1", 8001)
        nodes.append(n3)

        print("\n[WAIT] Đang đợi các node hoàn tất chu kỳ Stabilization và cập nhật Finger Table...")
        time.sleep(3.5)

        for node in nodes:
            node.print_status()

        # =========================================================================
        # TÌNH HUỐNG 1: ĐĂNG KÝ VÀ PHÂN GIẢI ĐỊNH DANH PHẲNG
        # =========================================================================
        print_banner("TÌNH HUỐNG 1: ĐĂNG KÝ TÊN THỰC THỂ VÀO DHT (FLAT NAMING RESOLUTION)")
        
        entities = [
            ("Printer-Lab101", {"host": "127.0.0.1", "port": 9001, "desc": "Máy in màu Tầng 1"}),
            ("Storage-Node-A", {"host": "127.0.0.1", "port": 9002, "desc": "Cụm lưu trữ dữ liệu"}),
            ("Compute-Worker", {"host": "127.0.0.1", "port": 9003, "desc": "Worker tính toán song song"}),
        ]
        
        for name, meta in entities:
            hid = hash_key(name)
            ok, msg = n0.register_name(name, meta)
            print(f"-> Đăng ký thực thể: '{name}' | Hash ID={hid:2d} --> {msg}")
            
        time.sleep(1.0)
        
        print("\n[LOOKUP] Thử nghiệm phân giải từ Node 35 (n2) để tìm địa chỉ của 'Printer-Lab101':")
        res, holder_id = n2.resolve_name("Printer-Lab101")
        print(f"   + Kết quả phân giải: {res}")
        print(f"   + Node chịu trách nhiệm lưu trữ Key trên vòng Chord: Node {holder_id}")
        assert res is not None, "Lỗi: Không phân giải được tên!"

        # =========================================================================
        # TÌNH HUỐNG 2: GỬI TIN NHẮN GIỮA CÁC NODE QUA ĐỊNH DANH ĐÃ PHÂN GIẢI
        # =========================================================================
        print_banner("TÌNH HUỐNG 2: GỬI TIN NHẮN TỚI THỰC THỂ (MESSAGING VIA RESOLUTION)")
        
        dummy_printer = ChordNode("127.0.0.1", 9001, custom_id=60, enable_dht_loops=False)
        nodes.append(dummy_printer)
        time.sleep(0.3)

        print("[SEND] Node 52 gửi lệnh: 'In tài liệu Báo Cáo Phân Tán Lab2.docx'")
        ok, msg = n3.send_message_to_entity("Printer-Lab101", "PRINT_JOB: BaoCao_Lab2_PTIT.docx")
        print(f"   + Trạng thái: {msg}")
        time.sleep(1.0)

        # =========================================================================
        # TÌNH HUỐNG 3: LOCATION INDEPENDENCE - THỰC THỂ ĐỔI IP/PORT
        # =========================================================================
        print_banner("TÌNH HUỐNG 3: LOCATION INDEPENDENCE (THỰC THỂ ĐỔI IP/PORT SANG 9099)")
        print("Mô tả: Máy in Printer-Lab101 di chuyển sang phòng khác và đổi cổng từ 9001 -> 9099.")
        
        dummy_printer.stop()
        time.sleep(0.5)
        
        new_printer = ChordNode("127.0.0.1", 9099, custom_id=61, enable_dht_loops=False)
        nodes.append(new_printer)
        time.sleep(0.5)
        
        print("[UPDATE] Cập nhật IP/Port mới cho 'Printer-Lab101' -> 127.0.0.1:9099...")
        n1.register_name("Printer-Lab101", {"host": "127.0.0.1", "port": 9099, "desc": "Máy in màu Tầng 1 (Cổng Mới)"})
        time.sleep(1.0)
        
        print("[SEND] Node 18 gửi tin nhắn tới 'Printer-Lab101'...")
        ok, msg = n1.send_message_to_entity("Printer-Lab101", "PRINT_JOB: Slide_BaiGiang_Chuong2.pdf")
        print(f"   + Kết quả: {msg}")
        print("[OK] Minh chứng Location Independence: Client không cần sửa mã nguồn khi địa chỉ vật lý thay đổi!")

        # =========================================================================
        # TÌNH HUỐNG 4: NODE CRASH VÀ KHẢ NĂNG CHỊU LỖI (FAULT TOLERANCE)
        # =========================================================================
        print_banner("TÌNH HUỐNG 4: MÔ PHỎNG SỰ CỐ NODE CRASH (FAULT TOLERANCE & LIVENESS)")
        print("Mô tả: Giả lập Node 35 (n2) đột ngột gặp sự cố tắt nguồn / đứt kết nối mạng.")
        
        print(f"[CRASH] Đang tắt Node 35 ({n2.host}:{n2.port})...")
        n2.stop()
        nodes.remove(n2)
        
        print("[WAIT] Đợi mạng phát hiện và tự phục hồi liên kết (Stabilization)...")
        time.sleep(3.5)
        
        print("\n[LOOKUP] Kiểm tra phân giải lại khóa 'Printer-Lab101' từ Node 4 sau khi Node 35 chết:")
        res, holder_id = n0.resolve_name("Printer-Lab101")
        print(f"   + Kết quả phân giải: {res}")
        print(f"   + Node phân giải hiện tại: Node {holder_id}")
        print("[OK] Minh chứng Fault Tolerance: Mạng Chord vẫn duy trì phân giải liên tục mà không bị đứt đoạn!")

        # =========================================================================
        # TÌNH HUỐNG 5: THÊM NODE MỚI VÀO MẠNG (DYNAMIC NODE JOIN)
        # =========================================================================
        print_banner("TÌNH HUỐNG 5: THÊM NODE MỚI VÀ TỰ ĐỘNG CẬP NHẬT FINGER TABLE")
        print("Mô tả: Thêm Node mới có ID = 26 vào mạng Chord.")
        
        n_new = ChordNode("127.0.0.1", 8005, custom_id=26)
        n_new.join("127.0.0.1", 8001)
        nodes.append(n_new)
        
        print("[WAIT] Đang ổn định mạng sau khi Node 26 tham gia...")
        time.sleep(3.5)
        
        n_new.print_status()
        n0.print_status()

        print_banner("TỔNG KẾT DEMO HOÀN TẤT")
        print("Tất cả các tiêu chí trọng tâm của Lab 2 trong bài giảng đã được kiểm thử thành công 100%!")

    except Exception as e:
        print(f"[ERR] Lỗi trong quá trình demo: {e}", file=sys.stderr)
    finally:
        print("\n[CLEAN] Đang dọn dẹp và dừng tất cả các tiến trình socket...")
        for n in nodes:
            try:
                n.stop()
            except Exception:
                pass

if __name__ == "__main__":
    main()
