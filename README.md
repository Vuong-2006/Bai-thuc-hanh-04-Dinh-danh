# Mô phỏng Hệ thống Quản lý & Định vị Ô tô Kết nối Mạng

Chương trình mô phỏng hệ thống quản lý ô tô kết nối mạng trên **4 nút mạng (`3, 9, 17, 25`)**, hỗ trợ di chuyển ô tô giữa các nút với địa chỉ truy cập cập nhật động và cài đặt đầy đủ **5 phương pháp tìm kiếm ô tô theo định danh**:

1. **Broadcast / Multicast** *(tìm toàn mạng hoặc theo nhóm nút `A:{3,9}`, `B:{17,25}`)*
2. **Forwarding Pointers** *(tìm theo chuỗi con trỏ chuyển tiếp)*
3. **Home-based** *(tìm thông qua nút quản lý vị trí gốc – Home Node)*
4. **DHT – Chord (Successor)** *(băm định danh trên vòng 5-bit `0..31`, tìm tuần tự theo Successor)*
5. **Hierarchical** *(tìm theo cây thư mục phân cấp 3 tầng `R → D1, D2 → 3, 9, 17, 25`)*

---

## Yêu cầu môi trường

- **Python 3.10+** (khuyến nghị Python 3.12).
- **Không cần cài đặt thư viện ngoài** (`pip install` không cần thiết).
- Toàn bộ chương trình (Core + CLI + Giao diện Web trực quan + Test) đã được gom gọn trong **1 tệp duy nhất: `main.py`**. Chỉ cần tải đúng tệp `main.py` về máy là chạy được ngay.

---

## Cách chạy chương trình

Tải tệp `main.py`, mở Terminal / PowerShell tại thư mục chứa `main.py` và chạy một trong các lệnh sau *(trên macOS/Linux có thể thay `python` bằng `python3`)*:

### 1. Chạy ngay kịch bản thực nghiệm Yêu cầu 3 (Terminal)
Tự động di chuyển `CAR-01` qua 3 chặng **`3 → 9 → 17 → 25`**, chạy đầy đủ 5 phương pháp, in quá trình tìm kiếm từng bước và bảng so sánh số nút cần liên hệ:
```bash
python main.py --demo
```

### 2. Chạy giao diện Web trực quan hóa (khuyên dùng để demo)
```bash
python main.py --web
```
Sau khi chạy lệnh trên, mở trình duyệt và truy cập:
```text
http://127.0.0.1:8765
```
Trên giao diện Web có thể:
- Thêm ô tô mới hoặc bấm di chuyển bất kỳ ô tô nào giữa 4 nút `3, 9, 17, 25`.
- Nhấn nút **“Chạy Thực nghiệm YC3 (3→9→17→25)”** để xem mô phỏng từng bước và biểu đồ so sánh số nút liên hệ.
- Chuyển đổi trực tiếp giữa 5 sơ đồ trực quan: *Broadcast/Multicast*, *Forwarding Pointers*, *Home-based*, *DHT – Chord (0..31)* và *Hierarchical*.

### 3. Chạy menu dòng lệnh tương tác (CLI)
```bash
python main.py
```

### 4. Chạy bộ kiểm thử tự động tích hợp sẵn
```bash
python main.py --test
```

---

## Tóm tắt kết quả thực nghiệm Yêu cầu 3 (`CAR-01`: `3 → 9 → 17 → 25`)

- **Địa chỉ cập nhật sau 3 chặng:** `10.0.3.101` → `10.0.9.102` → `10.0.17.103` → **`10.0.25.102`** (tại Nút `25`).
- **Ánh xạ Chord:** `SHA-256("CAR-01") % 32 = 4` → nút quản lý khóa `successor(4) = 9`.

| Phương pháp | Lộ trình từ Nút 3 *(Home / khác cụm)* | Số nút (N3) | Lộ trình từ Nút 17 *(Cùng cụm D2)* | Số nút (N17) |
| :--- | :--- | :---: | :--- | :---: |
| **Broadcast (Toàn mạng)** | `3 → 9 → 17 → 25` | **4** | `17 → 25 → 3 → 9` | **4** |
| **Multicast (Nhóm B)** | `17 → 25` | **2** | `17 → 25` | **2** |
| **Forwarding Pointers** | `3 → 9 → 17 → 25` | **4** | `17 → 25` | **2** |
| **Home-based** | `3 → 25` | **2** | `17 → 3 → 25` | **3** |
| **DHT – Chord (Successor)** | `3 → 9` | **2** | `17 → 25 → 3 → 9` | **4** |
| **Hierarchical (Phân cấp)** | `3 → D1 → R → D2 → 25` | **5** *(2 lá)* | `17 → D2 → 25` | **3** *(2 lá)* |
