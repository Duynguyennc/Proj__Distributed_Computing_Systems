# Differential Synchronization

Trong VS Code, mở thư mục gốc của dự án, chọn **Run and Debug → Run DiffSync** rồi nhấn **F5**. Bạn cũng có thể chọn môi trường `.venv` và bấm **Run Python File** khi đang mở `Core_Differential_Synchronization/run_demo.py`.

Chạy từ thư mục gốc của dự án trong terminal PowerShell của VS Code. Nếu dùng môi trường Python mới, cài các phụ thuộc vào môi trường đó trước khi chạy.

```powershell
.\.venv\Scripts\python.exe -m pip install -r Core_Differential_Synchronization/requirements.txt
.\.venv\Scripts\python.exe -X utf8 -m Core_Differential_Synchronization.run_demo
```

1. Mở [Alice](http://127.0.0.1:8091/) và [Bob](http://127.0.0.1:8092/). Khi chạy lại, demo dùng các địa chỉ cố định và kết nối với phiên DiffSync đã mở. Tạo phòng ở Alice rồi nhập cùng mã phòng ở Bob.
2. Gõ trong Alice rồi quan sát Bob. Mở **Phòng thí nghiệm** để xem nội dung shadow, phiên bản và các gói diff JSON.
3. Chọn **Ngắt mạng (Offline)** ở Bob. Sửa hai vùng khác nhau trong cùng văn bản ở Alice và Bob, sau đó chọn **Kết nối lại & Đồng bộ** ở Bob để xem cách ghép.

Logic giao diện nằm trong `ui.py`. `index.html` nạp Brython từ gói đã cài trong môi trường Python để chạy `ui.py` trong trình duyệt. Mở giao diện qua địa chỉ HTTP do demo in ra trong terminal.

Trình duyệt dùng WebSocket để trao đổi với bản sao cục bộ Python. Các bản sao trao đổi delta qua HTTP với máy chủ đồng bộ ở cổng `8790`, mỗi lượt có thể thêm độ trễ từ giao diện. Có thể chạy đồng thời [demo CRDT](../run_demo.py) ở `8081` và `8082` để thử cùng kịch bản.

Mỗi máy khách và máy chủ giữ một shadow cho phiên đồng bộ. Máy khách tính diff từ shadow đến văn bản đang sửa. Máy chủ áp dụng diff chính xác lên shadow và dùng fuzzy patch trên văn bản chung. Nó trả một delta từ bản văn bản máy khách đã gửi đến kết quả chung. Máy khách cập nhật shadow và ghép delta vào văn bản cục bộ, kể cả khi người dùng tiếp tục gõ lúc đang chờ phản hồi. Một phiên có tối đa một yêu cầu đang chờ. Nếu phản hồi bị mất, phiên gửi lại yêu cầu cũ và máy chủ trả phản hồi đã lưu theo phiên bản đó. Cơ chế này dựa trên [Dual Shadow Method của Neil Fraser](https://neil.fraser.name/writing/sync/#3) và dùng thư viện Diff Match Patch để tạo delta và fuzzy patch.

Fuzzy patch áp dụng theo ngữ cảnh. Khi hai thao tác chồng lấn mạnh, một phần thay đổi có thể bị từ chối và xuất hiện trong nhật ký. Văn bản, shadow và phản hồi gần nhất được giữ trong bộ nhớ suốt phiên chạy demo.

