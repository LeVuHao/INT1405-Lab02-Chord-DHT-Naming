"""
chord_dht.py
Triển khai hệ thống Chord DHT (Distributed Hash Table) với Finger Table O(log N)
và Messaging Layer qua TCP Sockets để giải quyết định danh phẳng (Flat Naming).
Tuân thủ đầy đủ chuẩn kiến trúc phân tán Tanenbaum & van Steen (Lecture 2 - PTIT).
"""

import sys
import os
import socket
import threading
import json
import time
import hashlib
from typing import Dict, List, Optional, Tuple

# Hỗ trợ hiển thị tiếng Việt trên Windows terminal
if sys.platform.startswith('win') and hasattr(sys.stdout, 'reconfigure'):
    try:
        sys.stdout.reconfigure(encoding='utf-8', errors='replace')
    except Exception:
        pass

M_BITS = 6  # 2^6 = 64 slots (0 đến 63)
MAX_NODES = 2 ** M_BITS

def hash_key(key: str) -> int:
    """Băm khóa hoặc Tên thực thể thành ID trong khoảng [0, 2^M_BITS - 1]"""
    sha1 = hashlib.sha1(key.encode('utf-8')).hexdigest()
    return int(sha1, 16) % MAX_NODES

def in_range_right_inclusive(val: int, start: int, end: int) -> bool:
    """Kiểm tra val thuộc (start, end] trên vòng tròn số modulo MAX_NODES"""
    if start < end:
        return start < val <= end
    elif start > end:
        return val > start or val <= end
    else:  # start == end (vòng tròn chỉ 1 node)
        return True

def in_range_exclusive(val: int, start: int, end: int) -> bool:
    """Kiểm tra val thuộc (start, end) trên vòng tròn số modulo MAX_NODES"""
    if start < end:
        return start < val < end
    elif start > end:
        return val > start or val < end
    else:
        return val != start


class ChordNode:
    def __init__(self, host: str, port: int, custom_id: Optional[int] = None, enable_dht_loops: bool = True):
        self.host = host
        self.port = port
        self.node_id = custom_id if custom_id is not None else hash_key(f"{host}:{port}")
        self.lock = threading.RLock()

        # Con trỏ vòng Chord và danh sách Successor dự phòng (Fault-Tolerance)
        self.successor: Dict[str, any] = {"id": self.node_id, "host": self.host, "port": self.port}
        self.successor_list: List[Dict[str, any]] = [self.successor]
        self.predecessor: Optional[Dict[str, any]] = None

        # Finger Table: M_BITS phần tử
        self.finger_table: List[Dict[str, any]] = []
        for i in range(M_BITS):
            start = (self.node_id + (2 ** i)) % MAX_NODES
            self.finger_table.append({
                "start": start,
                "node": {"id": self.node_id, "host": self.host, "port": self.port}
            })

        # Kho lưu trữ dữ liệu (Key-Value: Tên thực thể -> Metadata IP/Port) & bản sao dự phòng
        self.data_store: Dict[str, any] = {}
        self.replica_store: Dict[str, any] = {}

        # Hàng đợi tin nhắn (Message Queuing Decoupling)
        self.message_mailbox: List[Dict[str, any]] = []

        self.is_running = True
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_socket.settimeout(0.5)
        self.server_socket.bind((self.host, self.port))
        self.server_socket.listen(32)

        # Khởi động thread phục vụ RPC request over TCP socket
        self.listen_thread = threading.Thread(target=self._listen_loop, daemon=True)
        self.listen_thread.start()

        self.stabilize_thread = None
        self.fix_fingers_thread = None
        if enable_dht_loops:
            # Khởi động thread ổn định định kỳ (Stabilization)
            self.stabilize_thread = threading.Thread(target=self._stabilize_loop, daemon=True)
            self.stabilize_thread.start()

            # Khởi động thread cập nhật Finger Table
            self.fix_fingers_thread = threading.Thread(target=self._fix_fingers_loop, daemon=True)
            self.fix_fingers_thread.start()

        print(f"[NODE STARTED] ID={self.node_id:2d} | Addr={self.host}:{self.port}")

    def _listen_loop(self):
        while self.is_running:
            try:
                client_sock, _ = self.server_socket.accept()
                threading.Thread(target=self._handle_rpc_connection, args=(client_sock,), daemon=True).start()
            except socket.timeout:
                continue
            except Exception:
                break

    def _send_rpc(self, dest_host: str, dest_port: int, request: dict, timeout: float = 1.5) -> Optional[dict]:
        """Thực hiện RPC thực tế qua TCP socket (cả node cục bộ và từ xa đều đi qua TCP socket)."""
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(timeout)
                s.connect((dest_host, dest_port))
                req_bytes = (json.dumps(request) + "\n").encode('utf-8')
                s.sendall(req_bytes)

                data = b""
                while True:
                    chunk = s.recv(4096)
                    if not chunk:
                        break
                    data += chunk
                    if b"\n" in chunk:
                        break
                if data:
                    return json.loads(data.decode('utf-8').strip())
        except Exception:
            return None
        return None

    def _dispatch_local_rpc(self, request: dict) -> dict:
        cmd = request.get("type")
        
        if cmd == "FIND_SUCCESSOR":
            key_id = request["key_id"]
            succ = self.find_successor(key_id)
            return {"status": "OK", "result": succ}
            
        elif cmd == "GET_PREDECESSOR":
            with self.lock:
                return {"status": "OK", "result": self.predecessor}

        elif cmd == "GET_SUCCESSOR_LIST":
            with self.lock:
                return {"status": "OK", "result": list(self.successor_list)}

        elif cmd == "NOTIFY":
            sender_node = request["node"]
            self._notify(sender_node)
            return {"status": "OK"}

        elif cmd == "STORE_KEY":
            k = request["key"]
            v = request["value"]
            with self.lock:
                self.data_store[k] = v
                succ = self.successor
            if succ and succ["id"] != self.node_id:
                self._send_rpc(succ["host"], succ["port"], {
                    "type": "REPLICATE_KEY", "key": k, "value": v
                }, timeout=0.8)
            return {"status": "OK", "msg": f"Stored key '{k}' at Node {self.node_id}"}

        elif cmd == "REPLICATE_KEY":
            with self.lock:
                self.replica_store[request["key"]] = request["value"]
            return {"status": "OK"}

        elif cmd == "TRANSFER_KEYS":
            requester_id = request["node_id"]
            pred_id = request.get("pred_id")
            moved = {}
            with self.lock:
                for k, v in list(self.data_store.items()):
                    kid = hash_key(k)
                    if pred_id is not None and in_range_right_inclusive(kid, pred_id, requester_id):
                        moved[k] = v
                    elif pred_id is None and kid <= requester_id:
                        moved[k] = v
                for k in moved:
                    self.replica_store[k] = self.data_store.pop(k)
            return {"status": "OK", "keys": moved}

        elif cmd == "GET_KEY":
            k = request["key"]
            with self.lock:
                val = self.data_store.get(k)
                if val is None and k in self.replica_store:
                    val = self.replica_store[k]
                    self.data_store[k] = val
            return {"status": "OK", "value": val, "node_id": self.node_id}

        elif cmd == "DEL_KEY":
            k = request["key"]
            with self.lock:
                self.data_store.pop(k, None)
            return {"status": "OK"}

        elif cmd == "SEND_DIRECT_MSG":
            msg = request["message"]
            from_id = request.get("from_id", "Unknown")
            print(f"\n[RECV] [NODE {self.node_id} RECEIVED MSG] Từ Node {from_id}: '{msg}'")
            with self.lock:
                self.message_mailbox.append({"from": from_id, "text": msg, "time": time.time()})
            return {"status": "OK", "msg": f"Message received by Node {self.node_id}"}
            
        elif cmd == "PING":
            return {"status": "OK", "node_id": self.node_id}
            
        elif cmd == "GET_ALL_KEYS":
            return {"status": "OK", "keys": self.data_store}
            
        return {"status": "ERROR", "error": "Unknown command"}

    def _handle_rpc_connection(self, client_sock: socket.socket):
        try:
            client_sock.settimeout(3.0)
            data = b""
            while True:
                chunk = client_sock.recv(4096)
                if not chunk:
                    break
                data += chunk
                if b"\n" in chunk:
                    break
            if data:
                req = json.loads(data.decode('utf-8').strip())
                resp = self._dispatch_local_rpc(req)
                resp_bytes = (json.dumps(resp) + "\n").encode('utf-8')
                client_sock.sendall(resp_bytes)
        except Exception:
            pass
        finally:
            try:
                client_sock.close()
            except Exception:
                pass

    # ================= Thuật Toán Cốt Lõi Chord =================
    def find_successor(self, key_id: int) -> Dict[str, any]:
        """Tìm node chịu trách nhiệm cho key_id với độ phức tạp O(log N)"""
        # Nếu successor còn sống và key_id thuộc (node_id, successor.id]
        if self._check_alive(self.successor) and in_range_right_inclusive(key_id, self.node_id, self.successor["id"]):
            return self.successor
            
        # Tìm node gần nhất phía trước key_id trong finger table
        n_prime = self.closest_preceding_node(key_id)
        if n_prime["id"] == self.node_id:
            # Nếu bản thân là node gần nhất, kiểm tra successor còn sống
            if self._check_alive(self.successor):
                return self.successor
            # Successor chết -> tìm trong successor_list hoặc finger table
            for f in self.finger_table:
                if f["node"]["id"] != self.node_id and self._check_alive(f["node"]):
                    self.successor = f["node"]
                    return self.successor
            return {"id": self.node_id, "host": self.host, "port": self.port}
        
        # Gửi RPC FIND_SUCCESSOR tới n_prime
        res = self._send_rpc(n_prime["host"], n_prime["port"], {
            "type": "FIND_SUCCESSOR",
            "key_id": key_id
        })
        if res and res.get("status") == "OK" and res.get("result"):
            return res["result"]
        return self.successor

    def closest_preceding_node(self, key_id: int) -> Dict[str, any]:
        """Duyệt ngược finger table từ m-1 về 0 để tìm node gần nhất đứng trước key_id"""
        for i in range(M_BITS - 1, -1, -1):
            finger_node = self.finger_table[i]["node"]
            if finger_node and in_range_exclusive(finger_node["id"], self.node_id, key_id):
                if self._check_alive(finger_node):
                    return finger_node
        return {"id": self.node_id, "host": self.host, "port": self.port}

    def _check_alive(self, node_info: Optional[Dict[str, any]]) -> bool:
        if not node_info:
            return False
        if node_info["id"] == self.node_id:
            return True
        resp = self._send_rpc(node_info["host"], node_info["port"], {"type": "PING"}, timeout=0.6)
        return resp is not None and resp.get("status") == "OK"

    def join(self, known_host: Optional[str] = None, known_port: Optional[int] = None):
        """Tham gia mạng Chord thông qua một bootstrap node"""
        if known_host and known_port:
            print(f"[*] Node {self.node_id} đang kết nối vào mạng qua {known_host}:{known_port}...")
            res = self._send_rpc(known_host, known_port, {
                "type": "FIND_SUCCESSOR",
                "key_id": self.node_id
            })
            if res and res.get("status") == "OK" and res.get("result"):
                succ = res["result"]
                with self.lock:
                    self.successor = succ
                    self.successor_list = [succ]
                    self.finger_table[0]["node"] = succ
                print(f"[JOIN SUCCESS] Node {self.node_id} đặt successor = Node {succ['id']}")
                # Yêu cầu chuyển các khóa thuộc phạm vi trách nhiệm từ successor sang node mới
                pred_res = self._send_rpc(succ["host"], succ["port"], {"type": "GET_PREDECESSOR"}, timeout=0.8)
                old_pred = pred_res.get("result") if (pred_res and pred_res.get("status") == "OK") else None
                tr = self._send_rpc(succ["host"], succ["port"], {
                    "type": "TRANSFER_KEYS",
                    "node_id": self.node_id,
                    "pred_id": old_pred["id"] if old_pred else None,
                }, timeout=1.0)
                if tr and tr.get("status") == "OK" and tr.get("keys"):
                    with self.lock:
                        self.data_store.update(tr["keys"])
            else:
                print(f"[JOIN FAIL] Không tìm thấy bootstrap node. Tự tạo vòng đơn.")
                with self.lock:
                    self.successor = {"id": self.node_id, "host": self.host, "port": self.port}
                    self.successor_list = [self.successor]
        else:
            print(f"[*] Node {self.node_id} khởi tạo vòng Chord đầu tiên.")
            with self.lock:
                self.predecessor = None
                self.successor = {"id": self.node_id, "host": self.host, "port": self.port}
                self.successor_list = [self.successor]

    def _stabilize_loop(self):
        """Tiến trình ổn định chu kỳ (Stabilization)"""
        while self.is_running:
            time.sleep(0.6)
            try:
                self.stabilize()
            except Exception:
                pass

    def stabilize(self):
        """Kiểm tra successor và duy trì liên kết vòng Chord cùng successor_list"""
        if not self.is_running:
            return

        with self.lock:
            succ = self.successor
            slist = list(self.successor_list)
            ftable = list(self.finger_table)
            pred = self.predecessor

        # 1. Kiểm tra successor còn sống hay không
        if not self._check_alive(succ):
            recovered = False
            for cand in slist[1:] + [f["node"] for f in ftable]:
                if cand["id"] != succ["id"] and self._check_alive(cand):
                    with self.lock:
                        self.successor = cand
                        self.finger_table[0]["node"] = cand
                        # Phục hồi các bản sao từ replica_store thuộc phạm vi node đã chết
                        for k, v in list(self.replica_store.items()):
                            if k not in self.data_store:
                                self.data_store[k] = v
                    recovered = True
                    break
            if not recovered and pred and self._check_alive(pred):
                with self.lock:
                    self.successor = pred
                    self.finger_table[0]["node"] = pred
            return

        if succ["id"] == self.node_id:
            if pred and self._check_alive(pred):
                with self.lock:
                    self.successor = pred
                    self.successor_list = [pred]
                    self.finger_table[0]["node"] = pred
            return

        # Hỏi successor xem predecessor của nó là ai
        res = self._send_rpc(succ["host"], succ["port"], {"type": "GET_PREDECESSOR"}, timeout=0.8)
        if res and res.get("status") == "OK":
            x = res.get("result")
            if x and in_range_exclusive(x["id"], self.node_id, succ["id"]):
                if self._check_alive(x):
                    with self.lock:
                        self.successor = x
                        self.finger_table[0]["node"] = x
                    succ = x

            # Thông báo cho successor về sự tồn tại của mình
            self._send_rpc(succ["host"], succ["port"], {
                "type": "NOTIFY",
                "node": {"id": self.node_id, "host": self.host, "port": self.port}
            }, timeout=0.8)

        # Cập nhật successor_list (dự phòng tối đa 3 nút kế tiếp)
        sres = self._send_rpc(succ["host"], succ["port"], {"type": "GET_SUCCESSOR_LIST"}, timeout=0.8)
        if sres and sres.get("status") == "OK" and isinstance(sres.get("result"), list):
            new_list = [succ]
            for item in sres["result"]:
                if item and item["id"] != self.node_id and all(n["id"] != item["id"] for n in new_list):
                    new_list.append(item)
                if len(new_list) >= 3:
                    break
            with self.lock:
                self.successor_list = new_list

    def _notify(self, n_prime: Dict[str, any]):
        """Xử lý thông báo ứng cử predecessor"""
        with self.lock:
            if self.predecessor is None or not self._check_alive(self.predecessor) or in_range_exclusive(n_prime["id"], self.predecessor["id"], self.node_id):
                self.predecessor = n_prime

    def _fix_fingers_loop(self):
        """Chu kỳ cập nhật toàn bộ Finger Table để đảm bảo định tuyến O(log N) chính xác"""
        time.sleep(0.3)
        while self.is_running:
            for idx in range(M_BITS):
                if not self.is_running:
                    break
                try:
                    with self.lock:
                        start_val = self.finger_table[idx]["start"]
                    succ = self.find_successor(start_val)
                    if succ and self._check_alive(succ):
                        with self.lock:
                            self.finger_table[idx]["node"] = succ
                except Exception:
                    pass
            time.sleep(0.5)

    # ================= Dịch Vụ Định Danh Phẳng (Flat Naming Registry) =================
    def register_name(self, entity_name: str, entity_metadata: dict) -> Tuple[bool, str]:
        """Đăng ký tên thực thể vào DHT (Ví dụ: 'Printer-Lab101' -> IP:Port)"""
        name_id = hash_key(entity_name)
        target_node = self.find_successor(name_id)
        res = self._send_rpc(target_node["host"], target_node["port"], {
            "type": "STORE_KEY",
            "key": entity_name,
            "value": entity_metadata
        })
        if res and res.get("status") == "OK":
            return True, f"Đã lưu '{entity_name}' (Hash ID={name_id}) tại Node {target_node['id']}"
        return False, "Đăng ký thất bại"

    def resolve_name(self, entity_name: str) -> Tuple[Optional[dict], Optional[int]]:
        """Phân giải tên phẳng (Flat Name Resolution) sang địa chỉ IP:Port"""
        name_id = hash_key(entity_name)
        target_node = self.find_successor(name_id)
        res = self._send_rpc(target_node["host"], target_node["port"], {
            "type": "GET_KEY",
            "key": entity_name
        })
        if res and res.get("status") == "OK":
            return res.get("value"), target_node["id"]
        return None, None

    def send_message_to_entity(self, entity_name: str, message_text: str) -> Tuple[bool, str]:
        """
        Kịch bản cốt lõi: Gửi tin nhắn dựa trên Tên thực thể.
        1. Phân giải Tên -> Địa chỉ IP:Port qua Chord DHT.
        2. Gửi tin nhắn trực tiếp qua Socket tới thực thể đích.
        """
        info, holder_node_id = self.resolve_name(entity_name)
        if not info:
            return False, f"[ERR] Không tìm thấy thông tin của thực thể '{entity_name}' trên DHT!"
            
        target_ip = info.get("host")
        target_port = info.get("port")
        
        print(f"[*] [RESOLUTION] '{entity_name}' -> Đã phân giải từ Node {holder_node_id} sang {target_ip}:{target_port}")
        
        msg_res = self._send_rpc(target_ip, target_port, {
            "type": "SEND_DIRECT_MSG",
            "from_id": self.node_id,
            "message": message_text
        })
        
        if msg_res and msg_res.get("status") == "OK":
            return True, f"[OK] Đã gửi thành công tới {entity_name} ({target_ip}:{target_port}): '{message_text}'"
        else:
            return False, f"[WARN] Đã phân giải địa chỉ nhưng thực thể tại {target_ip}:{target_port} không phản hồi!"

    def print_status(self):
        """In bảng trạng thái Finger Table và Data Store trực quan"""
        print(f"\n{'='*55}")
        print(f" [NODE] TRẠNG THÁI NODE ID = {self.node_id} ({self.host}:{self.port})")
        print(f"{'='*55}")
        print(f" - Predecessor: {self.predecessor['id'] if self.predecessor else 'None'}")
        print(f" - Successor  : {self.successor['id']}")
        print(f" - Finger Table (m = {M_BITS} bits, Space = [0..{MAX_NODES-1}]):")
        print(f"   {'Index':<6} | {'Start Key':<12} | {'Successor Node ID':<18}")
        print(f"   {'-'*42}")
        for i, f in enumerate(self.finger_table):
            s = f["start"]
            nid = f["node"]["id"] if f["node"] else "None"
            print(f"   {i:<6} | (ID+{2**i:2d})%64 = {s:<4} | Node {nid}")
        print(f" - Data Store ({len(self.data_store)} keys): {list(self.data_store.keys())}")
        print(f"{'='*55}\n")

    def stop(self):
        self.is_running = False
        try:
            self.server_socket.shutdown(socket.SHUT_RDWR)
        except Exception:
            pass
        try:
            self.server_socket.close()
        except Exception:
            pass
