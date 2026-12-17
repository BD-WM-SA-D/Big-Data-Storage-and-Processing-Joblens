# Hướng dẫn chạy demo – cho thành viên nhóm

Tài liệu này để **một thành viên bất kỳ** tự chạy được buổi demo Big Data. Kịch bản trình bày từng phút (nói gì,
chỉ vào đâu): [`chay-demo.md`](chay-demo.md). Yêu cầu môn học ↔ bằng chứng: [`yeu-cau-mon-hoc.md`](yeu-cau-mon-hoc.md).

Buổi demo dùng hai dashboard Grafana và một lệnh bật luồng:

| | Địa chỉ | Dùng để |
|---|---|---|
| **JobLens – Live** | http://localhost:3000/d/joblens-live | Giảng viên yêu cầu bật streaming → 5 ô đường ống Kafka → Spark → Iceberg / MongoDB / cảnh báo chuyển từ xám sang màu, tin thật và cảnh báo thật hiện ra |
| **JobLens – Course requirements** | http://localhost:3000/d/joblens-yeu-cau (trang chủ Grafana) | Đi qua 7 nhóm yêu cầu môn học, mỗi nhóm có số đọc trực tiếp từ cụm |
| `scripts/demo-live.sh` | terminal | `prepare` · `start` · `rate` · `kill` · `resume` · `stop` · `status` |

---

## 0. Chọn trường hợp

| Trường hợp | Làm |
|---|---|
| Chạy trên máy **đã có cụm và dữ liệu** (máy đã chạy demo trước đó) | Mục 2 → 3 → 4 (~30 phút chuẩn bị + 15 phút demo) |
| **Máy mới**, chưa có cụm | Mục 1 trước – **làm trước buổi demo ít nhất một ngày** (3–4 giờ, phần lớn là chờ), rồi mục 2 → 4 |
| Máy dưới 16 GB RAM | Không đủ chạy luồng + Trino + Grafana cùng lúc. Dùng máy của bạn khác trong nhóm |

**Quy ước.** Mọi lệnh chạy trong terminal Ubuntu (WSL), ở gốc repo:
```bash
cd ~/joblens/Big-Data-Storage-and-Processing-joblens
```
T1, T2, T3 = ba tab Ubuntu trong Windows Terminal (nút **˅** cạnh **+** → *Ubuntu*). Trình duyệt mở trên Windows,
`http://localhost:…` dùng được trực tiếp. ✅ = dấu hiệu đúng.

**Không bao giờ:** commit `.env`, dữ liệu trong `data/` hay `build/`; dán mật khẩu (Grafana, Airflow, MongoDB…) vào
nhóm chat hoặc chiếu lên màn hình. Dữ liệu Tinix theo giấy phép CC BY-NC 4.0 – chỉ dùng học tập, không phát tán.

---

## 1. Dựng cụm và dữ liệu trên máy mới (một lần)

> Trình tự này ghép từ các lần chạy thật trên máy của Dũng (10–12/2026). Chưa ai chạy lại cả chuỗi từ đầu trên
> máy trống trong một lượt – gặp lỗi thì xem cột "Nếu lỗi" và mục 5, chụp màn hình gửi nhóm.

**Cần:** Windows 10/11 + WSL2 Ubuntu; Docker Desktop (Settings → Resources → WSL integration bật cho Ubuntu);
RAM máy ≥ 16 GB, cấp cho WSL ≥ 11 GB (file `%UserProfile%\.wslconfig`: `memory=11GB`); trống ≥ 40 GB đĩa. Trong
Ubuntu cài `k3d`, `kubectl`, `helm`, `uv` theo [`../deploy/README.md`](../deploy/README.md).

| Bước | Lệnh (T1) | Thời gian | ✅ khi | Nếu lỗi |
|---|---|---|---|---|
| 1.1 Lấy mã | `mkdir -p ~/joblens && cd ~/joblens`<br>`git clone https://github.com/BD-WM-SA-D/joblens.git`<br>`git clone https://github.com/BD-WM-SA-D/Big-Data-Storage-and-Processing-joblens.git`<br>`cd Big-Data-Storage-and-Processing-joblens && uv sync && cp .env.example .env` | 5 phút | không báo lỗi | – |
| 1.2 Hạ tầng + dữ liệu mẫu VietJobs | `bash scripts/bootstrap-all.sh` | 30–40 phút | dòng cuối `########## Xong ##########` | chạy lại đúng lệnh (mỗi bước bỏ qua phần đã có) |
| 1.3 Tải Tinix lên S3 của cụm | `bash deploy/data/upload-tinix.sh` | 5–15 phút (tải từ Hugging Face) | in danh sách file trong `s3://joblens/raw/tinix/` | đã có file `data.parquet` từ nhóm thì đặt vào `data/tinix/` rồi chạy lại |
| 1.4 Tắt Airflow trong lúc nạp nặng | `bash scripts/demo-mode.sh streaming` | 1–5 phút | `==> Tắt Airflow scheduler + dag-processor` | đợi task đang chạy xong |
| 1.5 Tin 2022–2025 vào bronze (lô) | `for y in 2022 2023 2024 2025; do DRIVER_MEMORY=2g bash deploy/spark/submit.sh ingest_tinix --sink bronze --years $y; done` | 40–60 phút | mỗi năm kết thúc `==> … Succeeded` | năm nào hỏng chạy lại riêng năm đó (MERGE – không sinh trùng) |
| 1.6 Tin 2026 vào bronze (luồng) | `bash deploy/data/replay-tinix.sh 0 200` rồi `bash deploy/spark/submit.sh bronze_jobs --once` | 10 phút | replay `đã gửi 46727/46727`; bronze_jobs `Succeeded` | – |
| 1.7 Silver → gold, phân tích | `bash deploy/airflow/install.sh && bash scripts/demo-mode.sh airflow`, rồi `bash scripts/demo-ui.sh` (để mở), vào http://localhost:8082 → `joblens_pipeline` → **Trigger** | 30–60 phút | 8 ô xanh | ô đỏ: bấm ô → **Clear** (bật *Downstream*) – xem [`van-hanh-tinix.md`](van-hanh-tinix.md) mục 2 |
| 1.8 GraphFrames | `bash scripts/demo-mode.sh streaming`<br>`EXECUTORS=0 DRIVER_MEMORY=2g bash deploy/spark/submit.sh graph_provinces --min-shared 100` | 2 phút | log `Tóm tắt: {…}` có `"failed": {}` | – |
| 1.9 Thí nghiệm nhiễu (hàng ⑦ của dashboard) | `for r in 0 0.1 0.2 0.4; do EXECUTORS=0 DRIVER_MEMORY=2g bash deploy/spark/submit.sh noise_lab inject --rate $r --seed 42; done`<br>`EXECUTORS=0 DRIVER_MEMORY=2g bash deploy/spark/submit.sh noise_lab clean`<br>`EXECUTORS=0 DRIVER_MEMORY=2g bash deploy/spark/submit.sh noise_lab evaluate` | 20–30 phút | mỗi lệnh `==> Xong` | chi tiết: [`thi-nghiem-nhieu.md`](thi-nghiem-nhieu.md) |
| 1.10 Kiểm tra | mở http://localhost:3000/d/joblens-yeu-cau | – | các ô có số, **không ô nào có ⚠ đỏ** (bảng cảnh báo trên dashboard Live trống là đúng – chưa bật luồng) | rê chuột vào ⚠ đọc lỗi, gửi nhóm |

Xong mục 1 thì tắt máy được: `k3d cluster stop joblens`. Dữ liệu còn nguyên cho lần sau.

---

## 2. Trước buổi demo (30 phút trước giờ)

1. Mở **Docker Desktop**, đợi *Engine running*. Tắt ứng dụng nặng trên Windows (game, nhiều tab Chrome).
2. **T1** – bật cụm và lấy mã mới:
   ```bash
   git pull
   k3d cluster start joblens
   ```
   Đợi 3–5 phút, rồi `kubectl get pods -A | grep -v -E "Running|Completed"` ✅ chỉ còn dòng tiêu đề.
3. **T1** – chuẩn bị (tạm dừng Airflow, build image Spark, gửi 5 đăng ký cảnh báo mẫu, xóa đăng ký `nguoi-xem-…`
   của các lần chạy thử trước):
   ```bash
   bash scripts/demo-live.sh prepare
   ```
   ✅ `Đã gửi 5 đăng ký` và `Sẵn sàng`. Lần đầu sau khi có mã mới mất 2–5 phút (build và nạp image).
4. **T2** – mở giao diện, **để nguyên terminal này đến hết buổi**:
   ```bash
   bash scripts/demo-ui.sh
   ```
5. Trình duyệt, mở sẵn các tab theo thứ tự: (1) sơ đồ kiến trúc `docs/kien-truc.md` trên GitHub, (2)
   http://localhost:3000/d/joblens-live – góc phải trên chọn **Last 15 minutes**, (3)
   http://localhost:3000/d/joblens-yeu-cau, (4) Kafka UI http://localhost:8081. Ẩn menu Grafana khi chiếu: thêm
   `?kiosk` vào cuối địa chỉ (Esc để thoát). Phóng to chữ (`Ctrl` + `+`) cả terminal lẫn trình duyệt.
6. **Chạy thử 3 phút** (lần đầu sau khi bật cụm, Spark và Trino chậm – để lần thật nhanh):
   ```bash
   bash scripts/demo-live.sh start
   ```
   ✅ `stream_demo Running`, rồi `replay 50 tin/giây`; ~1 phút sau tab (2) có 5 ô màu, hai bảng có dòng. Rồi:
   ```bash
   bash scripts/demo-live.sh stop
   ```
   Đợi 1 phút, `bash scripts/demo-live.sh status` ✅ dòng `stream_demo` trống, `replay` trống.

---

## 3. Trong buổi demo (15 phút) – bảng lệnh

Kịch bản lời nói và chỉ ô nào: [`chay-demo.md`](chay-demo.md). Lệnh theo thứ tự (gõ ở **T1**; T2 đang mở giao diện):

| Lúc | Lệnh | Trên dashboard Live |
|---|---|---|
| Giảng viên: "bật streaming" | `bash scripts/demo-live.sh start` | 1–2 phút sau: ① Kafka ~50 msg/s, ② 3 / 3 queries, ③④⑤ tăng; bảng *Latest jobs* có tin thật |
| Người xem tự đặt cảnh báo | `bash scripts/demo-job-alerts.sh add "kế toán" "Đà Nẵng" 10` (hỏi giảng viên từ khóa, tỉnh, lương triệu/tháng; bỏ điều kiện nào thì để `""`) | 1–2 micro-batch sau, bảng *Job alerts just sent* có dòng `nguoi-xem-…` chữ cam ở đầu bảng (điều kiện quá hẹp – tỉnh nhỏ + lương cao – có thể vài phút chưa khớp tin nào) |
| Tăng tải | `bash scripts/demo-live.sh rate 100` (tối đa 100 – 17/12 máy 11 GB đứng ở 200) | ① lên ~100 msg/s sau 20–30 giây; *Micro-batch time* vẫn dưới 10 s |
| Chịu lỗi | `bash scripts/demo-live.sh kill` | ② về 0 / 3, ③ ngừng tăng, ① vẫn có tin |
| ~20 giây sau | `bash scripts/demo-live.sh resume` | ~1 phút: ② về 3 / 3, ③ tăng vọt rồi về nhịp; **Duplicates in bronze = 0** |
| Đi qua yêu cầu môn học | tab (3), cuộn từ ① đến ⑦ | – |
| Kết thúc | `bash scripts/demo-live.sh stop` | các ô về xám sau ~1 phút |

---

## 4. Sau buổi demo

```bash
bash scripts/demo-mode.sh airflow     # bật lại Airflow, bỏ tạm dừng DAG
```
Ghi một dòng vào `deploy/compat.md` (ngày, `git log --oneline -1`, số đọc trên dashboard hôm đó,
`kiểm tra: <người kiểm tra>`), commit và push. Tắt: Ctrl+C ở T2, rồi `k3d cluster stop joblens`.

---

## 5. Sự cố hay gặp (đã gặp khi tập dượt 16/12)

| Dấu hiệu | Nguyên nhân | Làm ngay |
|---|---|---|
| `demo-ui.sh` in "chưa cài" cho mọi dịch vụ | Cụm đang tắt (sau khi khởi động lại máy/Docker) | `k3d cluster start joblens`, đợi 3–5 phút, chạy lại |
| `start` báo `KHÔNG LÊN` | Thường do RAM hoặc nạp image | `bash scripts/demo-live.sh stop`, đợi 1 phút, `start` lại; xem `~/.cache/joblens/demo-live-stream_demo.log` |
| Log có `Conflict … k3d-joblens-tools … already in use` | Lần nạp image trước bị ngắt giữa chừng | `docker rm -f k3d-joblens-tools` rồi chạy lại lệnh |
| Lỗi `exit code '137'` khi nạp image | Hết RAM | Dừng luồng (`stop`), đóng ứng dụng nặng trên Windows, chạy lại |
| Sau `rate`, ô ① tụt xuống rồi 1–2 phút sau mới lên | Bình thường: `rate` xóa replay cũ, replay mới phải khởi động pod và đọc 46.727 tin từ S3 trước khi gửi | Đợi; nói trước với người xem "tốc độ mới hiện sau khoảng 1 phút" |
| Ô ① đứng 0 msg/s mấy phút sau `start` | Replay đang build/nạp image (lần đầu với mã mới) | Đợi; xem `~/.cache/joblens/demo-live-replay.log`. Luôn chạy `prepare` trước buổi demo để tránh |
| Ô ⑤ / bảng cảnh báo báo `job_alerts does not exist` | Truy vấn cảnh báo chưa chạy lần nào trên máy này | Tự hết sau lần `start` đầu tiên |
| Bảng cảnh báo không có dòng chữ cam sau `add` | Điều kiện quá hẹp, hoặc còn đăng ký `nguoi-xem-…` cũ lấn chỗ | Đợi 2–3 phút; `bash scripts/demo-job-alerts.sh clear` rồi `add` lại với điều kiện rộng hơn (tỉnh lớn, từ khóa phổ biến) |
| Ô có ⚠ đỏ | Trino vừa khởi động, hoặc dashboard cũ | F5 sau 30 giây; vẫn lỗi: `bash deploy/monitoring/install.sh` |
| Dashboard vẫn chữ tiếng Việt / thiếu ô mới | Grafana chưa nạp bản dashboard mới | `bash deploy/monitoring/install.sh` |
| Mất kết nối `localhost` | port-forward ở T2 bị rơi | T2: Ctrl+C rồi `bash scripts/demo-ui.sh` |
| Máy đứng hẳn (chuột, cửa sổ không phản hồi) | Hết RAM – Windows đổi trang ra đĩa | Grafana: nút **10s/15s** cạnh Refresh → **Off**; đợi 1–2 phút; Ctrl+C lệnh đang treo; `bash scripts/demo-live.sh stop`. Quá 5 phút vẫn đứng: PowerShell `wsl --shutdown`, làm lại mục 2 từ bước bật cụm |
| Máy chậm, quạt kêu to | Luồng + Trino + Grafana tốn RAM | `bash scripts/demo-live.sh status`; giảm tốc độ: `bash scripts/demo-live.sh rate 50` |
| Mọi cách đều hỏng | – | Chiếu video dự phòng |

Gặp lỗi khác: chụp màn hình lệnh + đầu ra (che mật khẩu), ghi đang ở bước nào, gửi nhóm chat.
