# CryptoPulse

Phân tích giá crypto gần thời gian thực (1s, 5s, 1 phút) và cảm xúc tin tức, dùng Redpanda, Apache Flink và Streamlit.
Chỉ phục vụ học tập, không phải khuyến nghị đầu tư.

Tài liệu: `docs/01_project_charter_brd.md`, `docs/02_architecture_design.md`, `docs/03_report_and_demo_guide.md`.

## Chuẩn bị (một lần)

Cần Docker Desktop (WSL2) và Python 3.11 hoặc 3.12. Các lệnh chạy trong PowerShell, tại thư mục này.

**1. Giới hạn RAM của WSL2.** Tạo file `%UserProfile%\.wslconfig`. Nếu file đã có, chỉ thêm hoặc sửa hai dòng `memory` và `swap`:

```ini
[wsl2]
memory=5GB
swap=4GB
```

Áp dụng (lệnh này tắt mọi container và distro WSL đang chạy), rồi mở lại Docker Desktop:

```powershell
wsl --shutdown
```

**2. Cấu hình và môi trường Python:**

```powershell
copy .env.example .env
py -3.12 -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt
```

## Chạy hạ tầng

```powershell
docker compose up -d --build
.venv\Scripts\python scripts\check_infra.py
```

| Giao diện | Địa chỉ |
|---|---|
| Redpanda Console | http://localhost:8080 |
| Flink | http://localhost:8081 |

## Chạy producer

Mỗi lệnh chạy trong một cửa sổ PowerShell riêng, dừng bằng Ctrl+C:

```powershell
.venv\Scripts\python producers\price_producer.py
```

```powershell
.venv\Scripts\python producers\news_producer.py
```

Sau khoảng 5 phút, kiểm tra dữ liệu đã thu:

```powershell
.venv\Scripts\python scripts\check_producers.py
```

Dừng rồi chạy lại trong vòng 24 giờ sẽ tự bù giá còn thiếu. Redpanda chỉ giữ giá 24 giờ, nên job Flink (Bước 5) cần chạy trước khi dữ liệu cũ bị xóa.

Kiểm thử đơn vị: `.venv\Scripts\python -m unittest discover tests`

## Chạy job Flink

```powershell
.venv\Scripts\python scripts\submit_jobs.py
```

Sau khoảng 5 phút, khi cả hai producer đang chạy:

```powershell
.venv\Scripts\python scripts\check_pipeline.py
```

- Sau mỗi lần `docker compose down` rồi `up`, phải chạy lại `submit_jobs.py`. Job tự đọc lại từ đầu topic, không tạo bản trùng.
- `check_infra.py` cần một slot trống, nên chỉ chạy trước khi nộp job.

## Dashboard và số liệu báo cáo

```powershell
.venv\Scripts\python scripts\backfill_history.py
.venv\Scripts\python -m streamlit run dashboard\app.py
```

Mở http://localhost:8501. `backfill_history.py` chỉ cần chạy một lần, để phân tích được các tin đăng trước khi hệ thống chạy.

| Việc | Lệnh |
|---|---|
| Xuất số liệu và hình vào `report/` | `.venv\Scripts\python scripts\export_report.py` |
| Phát lại dữ liệu khi mất mạng | `.venv\Scripts\python scripts\replay.py --minutes 15` |
| Thử tải (tạm dừng `news_job` khoảng 1 phút) | `.venv\Scripts\python scripts\load_test.py` |

### So sánh VADER và FinBERT

Để FinBERT tự chấm tin mới, mở thêm một cửa sổ và để lệnh này chạy (bỏ `--watch` nếu chỉ muốn chấm một lượt):

```powershell
.venv\Scripts\python scripts\score_finbert.py --watch
```

Tạo file để gán nhãn tay:

```powershell
.venv\Scripts\python scripts\evaluate_sentiment.py --export
```

Điền cột `label` trong `data/labels.csv` bằng `positive`, `neutral` hoặc `negative`, lưu lại dạng CSV UTF-8, rồi chạy:

```powershell
.venv\Scripts\python scripts\evaluate_sentiment.py
```

## Dừng

```powershell
docker compose down
```

Dữ liệu vẫn còn. Thêm `-v` sẽ **xóa toàn bộ dữ liệu đã thu thập**.

## Lỗi thường gặp

| Hiện tượng | Cách xử lý |
|---|---|
| `Chua co file .env` | Chạy `copy .env.example .env` |
| `port is already allocated` hoặc `Only one usage of each socket address` | Một chương trình khác đang chiếm cổng 8080, 8081, 5433 hoặc 19092; tắt nó, hoặc đổi số bên trái trong mục `ports` (và trong `check_infra.py`) |
| Container có trạng thái `Exited (137)` | Thiếu RAM: đóng bớt ứng dụng, kiểm tra `.wslconfig`, xem `docker stats` |
| Sửa `init.sql` nhưng bảng không đổi | File này chỉ chạy khi volume còn trống |
| `Mất WebSocket ... tạm dùng REST` lặp lại liên tục | Mạng chặn WebSocket. Dữ liệu vẫn đủ và đúng, chỉ trễ thêm khoảng 2,5 giây; thêm `--source rest` để bỏ qua WebSocket |
| Cảnh báo `Đồng hồ máy lệch` | Windows: Settings > Time & language > Date & time > Sync now |
| Thiếu topic | Chạy `docker compose up redpanda-init` |
