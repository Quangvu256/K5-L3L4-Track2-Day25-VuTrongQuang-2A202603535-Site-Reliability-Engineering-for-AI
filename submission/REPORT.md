# Báo cáo Day 25: SRE cho dịch vụ LLM

Họ tên: Vũ Trọng Quang · MSSV: 2A202603535 · Máy đo: AMD Ryzen 7 7735HS (8 lõi / 16 luồng), Windows 11 (10.0.26300), Python 3.12.10

Mọi số liệu dẫn kèm đường dẫn tệp trong `results/`.

## Phần A: SLI, SLO và baseline

**A1.** SLI đã chọn và lý do tách TTFT/TPOT:
- **SLI đã chọn** (`submission/slo.json`, `results/baseline.json`):
  - **Availability SLI:** tỉ lệ request trả HTTP `200` trên tổng số request hợp lệ; mục tiêu SLO `availability ≥ 0.99` trong cửa sổ 30 ngày (`success_rate = 1.0`, `137/137` ở `results/baseline.json`).
  - **Latency SLI:** tách riêng **TTFT** (*Time To First Token*, `ttft_ms`, mục tiêu `p95 ≤ 800 ms`; baseline đạt `p50 = 125.0 ms`, `p95 = 187.0 ms`, `p99 = 265.0 ms`) và theo dõi **TPOT** (*Time Per Output Token*, `tpot_ms`; baseline đạt `p50 = 8.55 ms`, `p95 = 8.58 ms`) như chỉ số chất lượng stream.
  - **Good Request SLI (`good_rate`):** tỉ lệ request vừa trả `200` vừa đạt `ttft_ms ≤ 800 ms` (`good_rate = 1.0`, `meets_slo = true` ở `results/baseline.json`).
- **Vì sao không gộp TTFT và TPOT thành một "latency" chung:** Với streaming LLM cho CSKH, cảm nhận phản hồi tức thì của người dùng phụ thuộc vào **TTFT** (gồm thời gian xếp hàng slot + prefill + retry/backoff ở gateway), trong khi **TPOT** phản ánh tốc độ decode từng token (~8,5 ms/token) và tổng thời gian sinh (`total_ms`) lại phụ thuộc tuyến tính vào độ dài câu trả lời (`output_tokens`). Hai chỉ số này tối ưu theo hai trục khác nhau (hàng đợi/routing/shedding cho TTFT vs batch size/GPU decode cho TPOT); gộp thành một con số tổng sẽ bị độ dài output che khuất nghẽn hàng đợi ở TTFT.

**A2.** p95 TTFT tự tính và so với `results/baseline.json`:
Đọc trực tiếp `results/baseline.requests.jsonl` (137 dòng đều `status == 200`):

```python
import json
from pathlib import Path

ttfts = sorted(
    json.loads(line)["ttft_ms"]
    for line in Path("results/baseline.requests.jsonl").read_text(encoding="utf-8").splitlines()
    if line.strip() and json.loads(line)["status"] == 200
)
n = len(ttfts)  # 137
p95_index = ttfts[min(n - 1, int(0.95 * n))]  # index = 130 -> 187.0 ms
```

- Kết quả tự tính theo đúng công thức chỉ số của `vlab/gateway.py` (`s[min(n-1, int(0.95*n))]`, chỉ số 130/137) là **187.0 ms**, khớp hoàn toàn với `ttft_ms.p95 = 187.0` trong `results/baseline.json` (và cũng trùng phương pháp nearest-rank `ceil(0.95 * 137) - 1 = 130`).
- *Lưu ý:* Nếu tính bằng nội suy tuyến tính (`0.95 * (n - 1) = 129.2`), giá trị thu được là **175.0 ms**, lệch 12 ms so với `187.0 ms` do quy ước lấy chỉ số phần tử rời rạc trên mẫu nhỏ (n = 137).

**A3.** Error budget 30 ngày (phút, số request lỗi ở 300 req/phút):
- Với SLO khả dụng `99%`, error budget là `1 - 0.99 = 1% = 0.01`.
- **Theo thời gian:** `30 ngày × 24 giờ × 60 phút = 43.200 phút` → budget = `43.200 × 0.01 =` **432 phút** (tức 7,2 giờ downtime tương đương trong 30 ngày).
- **Theo số request ở 300 req/phút:** tổng lưu lượng 30 ngày = `43.200 × 300 = 12.960.000 request` → budget = `12.960.000 × 0.01 =` **129.600 request lỗi** (trung bình tối đa 3 request lỗi/phút).

## Phần B: Resilience dưới chaos

**B1.** Bảng trước/sau theo từng hook (`submission/policy.py`, định dạng `success_rate / p95 TTFT (ms) / amplification`):

| Thay đổi (nguồn file trong `results/`) | `errors` (20% 503) | `outage` (`main-large` sập) | `ratelimit` (ITPM 15k/key) |
|---|---|---|---|
| Starter (`results/before/chaos.json`) | 0.7681 / 157.0 / 1.000 | 0.0000 / None / 1.000 | 0.8519 / 172.0 / 1.000 |
| + Retry `max_attempts=3`, `is_retryable`, full jitter, tôn trọng `retry-after` ≤ 2.0s (`results/steps/b1_retry_honour_ra/chaos.json`) | 1.0000 / 219.0 / 1.290 | 0.0000 / None / 3.000 | 0.9259 / 2235.0 / 1.333 |
| + Retry như trên nhưng trần `retry-after` ≤ 0.30s–0.45s (`results/steps/b1_retry_capped_ra/chaos.json`, cap 0.45s) | 1.0000 / 250.0 / 1.290 | 0.0000 / None / 3.000 | 0.8765 / 531.0 / 1.383 |
| + `CircuitBreaker` 3 trạng thái, ngưỡng 5, `reset_s=5.0` (`results/steps/b2_breaker/chaos.json`) | 1.0000 / 219.0 / 1.290 | 0.0000 / None / 0.130 | 0.8642 / 500.0 / 1.395 |
| + `fallback_model="fallback-small"`, cap `retry-after` 0.45s (`results/steps/b3_fallback/chaos.json`) | 1.0000 / 234.0 / 1.290 | 1.0000 / 94.0 / 1.130 | 0.8642 / 907.0 / 1.642 |
| + So sánh: `fallback_model` + tôn trọng `retry-after` ≤ 2.0s (`results/steps/b3_honour_ra/chaos.json`) | 1.0000 / 219.0 / 1.290 | 1.0000 / 141.0 / 1.174 | 0.9630 / 2250.0 / 1.543 |
| **Bản cuối** (`fallback-small`, cap `retry-after` 0.30s + Part C, `results/chaos.json`) | **1.0000 / 204.0 / 1.290** | **1.0000 / 79.0 / 1.130** | **0.8642 / 391.0 / 1.395** |

Nhận xét cơ chế: (1) Retry + full jitter đưa `errors.success_rate` từ `0.7681` lên `1.0000`, nhưng khi `outage` thì phóng đại tải lên `3.0x`; (2) `CircuitBreaker` ngắt mạch `main-large` sau 5 lỗi liên tiếp, kéo `outage.amplification` từ `3.0` xuống `0.13`; (3) `fallback-small` khôi phục `outage.success_rate` từ `0.0` lên `1.0000` (`fallback_share = 1.0`, `p95 TTFT = 79.0 ms`, `amplification = 1.130`).

**B2.** Status được retry và lý do:
- **Retry `{429, 500, 502, 503, 504}`:** đây là lỗi tạm thời (*transient errors*): quá tải nhất thời (`503`), lỗi gateway/upstream thoáng qua (`500/502/504`), hoặc cạn token bucket tạm thời (`429`).
- **Không retry `4xx` khác (`400, 401, 403, 404, 422`):** đây là lỗi xác định (*deterministic client errors*), gọi lại không bao giờ thành công.
  - **Retry `400`:** lãng phí slot decode/băng thông mạng và tự nhân `amplification` lên `max_attempts` lần mà vẫn trả lỗi cho khách.
  - **Retry `401`:** làm cạn rate-limit của hệ thống xác thực/IAM, có thể kích hoạt khóa tài khoản hoặc tạo nhiễu cảnh báo bất thường (nhầm với tấn công brute-force/credential stuffing).

**B3.** Đánh đổi `retry-after` với TTFT ở `ratelimit`:
- Khi provider trả `429` kèm `retry-after ≥ 1 s` (do cắt ITPM còn 15k/key, bucket gắn theo `api_key` dùng chung cho cả `main-large` và `fallback-small`):
  - **Phương án A (tôn trọng đầy đủ `retry-after` đến 2.0s, `results/steps/b3_honour_ra/chaos.json`):** `success_rate` đạt **0.9630** (chỉ 3/81 lỗi 429) vì bucket có thời gian nạp lại token, nhưng `ttft_ms.p95` vọt lên **2250.0 ms** (gấp 2,8 lần SLO 800 ms), nên `good_rate` chỉ còn **0.8148**. Ngoài ra, việc sleep giữ request ở trạng thái `inflight` lâu làm tăng áp lực đồng thời lên gateway.
  - **Phương án B (giới hạn trần `retry-after` ở `0.30s` với jitter `0.10–0.30s`, `results/chaos.json`):** `success_rate = 0.8642` (thấp hơn 0.0988), nhưng các request thành công giữ `ttft_ms.p95 = 391.0 ms ≤ 800 ms`, đẩy `good_rate` lên **0.8642** (cao hơn Phương án A) với `amplification = 1.395`.
- **Lựa chọn:** Chọn **Phương án B** (giới hạn trần delay retry `0.30s`) vì agent CSKH là tác vụ tương tác thời gian thực ưu tiên `good_rate` trong ngưỡng TTFT 800 ms; nếu để chờ `retry-after ≥ 1s`, request có trả `200` vẫn vi phạm SLO độ trễ và kẹt kết nối.

## Phần C: Công bằng giữa tenant và load shedding

**C1.** Cách chọn `tenant_rate_per_s`, `tenant_burst`:
- **Công suất provider (`vlab/provider.py`):** `main-large` có `S = 6` decode slot, thời gian phục vụ trung bình không nghẽn đo được từ `results/baseline.requests.jsonl` là `W = 395.28 ms` (`0.395 s`), nên thông lượng tối đa lý thuyết `S / W ≈ 15.18 req/s` (thực nghiệm đạt ~16 req/s).
- **Chọn `tenant_rate_per_s = 9.5`, `tenant_burst = 15`, `max_inflight = 10`:**
  - Trong `fairness`, `shop` gửi `5 req/s` và `noisy` spam `30 req/s`. Khống chế mỗi tenant ở `9.5 req/s` giữ tổng tải đi qua được xuống `5 + 9.5 = 14.5 req/s < 15.18 req/s`, đảm bảo `shop` không bị tranh slot.
  - Trong `baseline` và `chaos`, `shop` gửi `8 req/s` theo phân phối Poisson (trong 15s sinh 137 request, tốc độ thực tế ~`9.13 req/s` có cụm burst ngắn). Mức `9.5 req/s` + `burst = 15` (chứa ~1,5s tải) đủ hấp thụ dao động Poisson mà không làm `shop` bị `429` oan (`results/baseline.json`: `0` lỗi 429, `success_rate = 1.0`).
  - `max_inflight = 10` (6 slot đang decode + tối đa 4 request chờ hàng đợi; mỗi request thêm ~`0.395/6 ≈ 66 ms` nên độ trễ chờ thêm tối đa ~260 ms, giữ tổng TTFT dưới ~450 ms << 800 ms SLO). Kèm ngưỡng phụ `recent_p95_ttft_ms > 700.0 and inflight >= 8` để cắt tải sớm nếu provider chậm bất thường.

**C2.** 503 sớm so với xếp hàng, số `shop`/`noisy` trước và sau:

| Chỉ số (`results/before/fairness.json` vs `results/fairness.json`) | `shop` trước | `shop` sau | `noisy` trước | `noisy` sau |
|---|---|---|---|---|
| `requests` | 36 | 36 | 305 | 305 |
| `success_rate` | 0.9722 | **0.9444** | 0.8951 | 0.3279 |
| `good_rate` (đạt cả `200` & TTFT ≤ 800ms) | **0.1111** | **0.9444** | 0.0557 | **0.3279** |
| `ttft_ms.p50` / `p95` (ms) | 6375.0 / **9938.0** | 140.0 / **312.0** | 5891.0 / 9890.0 | 140.0 / **328.0** |
| `status_codes` | `200: 35, 504: 1` | `200: 34, 503: 2` | `200: 273, 429: 28, 504: 4` | `200: 100, 429: 196, 503: 9` |

- **Vì sao trả `503` ngay tốt hơn xếp hàng:** Theo định luật Little `L = λ·W`, khi `noisy` đẩy tốc độ đến vượt công suất phục vụ (`35 > 15.2 req/s`), hàng đợi `L` phình vô hạn kéo `W` (TTFT) lên tới **9938.0 ms**, làm **cả `shop` lẫn `noisy` cùng chết theo**: `shop` có `97.2%` trả 200 nhưng chỉ `11.11%` kịp SLO 800 ms, còn `noisy` chỉ `5.57%` đạt SLO. Khi kết hợp token bucket + load shedding (`503` ngay khi `inflight ≥ 10`), phần lớn lưu lượng dư bị chặn ngay ngoài gateway (`429: 196, 503: 9`), hàng đợi giữ nông nên `shop.good_rate` tăng 8,5 lần lên **0.9444** (`p95 TTFT = 312.0 ms`), và ngay cả goodput tuyệt đối của `noisy` cũng tăng từ `17` lên `100` request tốt (`0.3279` đều trong SLO).

**C3.** Token bucket khi có nhiều replica và bản production:
- **Sai lệch khi chạy 3 replica gateway dùng `TokenBucket` trong RAM:** Mỗi replica giữ một bộ đếm riêng độc lập không chia sẻ trạng thái. Nếu cấu hình `9.5 req/s`, `burst = 15`, thì 3 replica cho phép tổng tốc độ lên tới `3 × 9.5 = 28.5 req/s` và burst `45` (vượt xa công suất 15 req/s của provider); nếu chia đều ngưỡng xuống `9.5 / 3` thì gặp lệch tải (*skew*) khi một replica nhận nhiều burst hơn và trả `429` sớm dù tổng toàn cụm chưa vượt hạn mức.
- **Kiến trúc bản production cần bổ sung:**
  1. **Redis tập trung + Lua script nguyên tử:** Thực hiện đọc token cũ, tính phần nạp theo `TIME` của Redis, kiểm tra và trừ token trong một lệnh `EVALSHA` nguyên tử duy nhất, loại bỏ race condition giữa nhiều replica gateway.
  2. **Giới hạn theo token LLM (ITPM / OTPM) thay vì chỉ theo request/s:** Một prompt 4.000 token và `max_tokens=1024` tiêu tốn bộ nhớ KV-cache và thời gian decode gấp hàng chục lần prompt 50 token. Gateway production cần ước lượng `input_tokens` trước khi gọi (trừ trước vào bucket ITPM) và đối soát `usage.total_tokens` thực tế sau khi stream xong để điều chỉnh số dư token.

## Phần D: Capacity, đầu gối, Little's law

**D1.** Đầu gối trước và sau, goodput theo offered (`results/before/ramp.csv`, `results/before/ramp_meta.json` vs `results/ramp.csv`, `results/ramp_meta.json`):

| `offered_rps` | Trước: `goodput_rps` | Trước: `p95 TTFT` (ms) | Trước: `good_rate` | Sau: `goodput_rps` | Sau: `p95 TTFT` (ms) | Sau: `good_rate` |
|---:|---:|---:|---:|---:|---:|---:|
| 4 | 3.50 | 157.0 | 1.0000 | 3.50 | 141.0 | 1.0000 |
| 8 | 6.33 | 188.0 | 1.0000 | 6.33 | 188.0 | 1.0000 |
| 12 | 11.83 | 406.0 | 1.0000 | 11.50 | 312.0 | 0.9718 |
| 16 | **17.00** | 766.0 | 0.9714 | 16.00 | 391.0 | 0.9143 |
| 20 | 7.33 | 1532.0 | 0.3793 | 15.67 | 406.0 | 0.8103 |
| 24 | 7.83 | 3062.0 | 0.3241 | 16.17 | 453.0 | 0.6690 |
| 28 | **3.00** | **5109.0** | 0.1017 | **16.50** | **438.0** | 0.5593 |

- **Trước khi sửa:** Đường cong goodput đạt đỉnh **17.0 req/s** tại `offered = 16 req/s` (`first_step_below_slo_rps = 16`) rồi **sụp đổ hoàn toàn** qua đầu gối: tụt xuống `7.33 req/s` ở 20 req/s và chỉ còn **3.0 req/s** (`17.6%` đỉnh) ở 28 req/s khi `p95 TTFT` phình lên **5109.0 ms** do hàng đợi không giới hạn.
- **Sau khi sửa:** Nhờ `max_inflight = 10` và token bucket, hệ thống chuyển sang trạng thái bão hòa ổn định (*plateau*) quanh **16.0–16.5 req/s** mà không bị sụp goodput: tại `28 req/s`, `goodput_rps` đạt **16.5 req/s** (**100% `max_goodput_rps`**), giữ `p95 TTFT = 438.0 ms` (vẫn nằm gọn trong SLO 800 ms cho mọi request được nhận phục vụ).

**D2.** Kiểm Little's law:
- Theo định luật Little `L = λ · W`: với `S = 6` decode slot của `main-large`, thông lượng tối đa lý thuyết là `λ_max = S / W`.
- Từ `results/baseline.requests.jsonl` (`137` request không nghẽn), thời gian lưu trung bình đo được là `W_emp = 395.28 ms = 0.39528 s` → `λ_max = 6 / 0.39528 =` **15.18 req/s** (nếu tính theo thông số thuần trong `vlab/provider.py` gồm `base_ttft = 0.12 s` + `31 × 0.008 s = 0.368 s` không tính chi phí HTTP/SSE thì `6 / 0.368 = 16.30 req/s`).
- So với thực nghiệm trong `results/ramp_meta.json`: `max_goodput_rps = 16.5 req/s` (khi có shedding) và `17.0 req/s` (bản starter ở bước 16 req/s). Con số đo ở `ramp` cao hơn nhẹ ~5–8% so với `15.18 req/s` là do hiệu ứng cửa sổ đo ngắn `6 s`: các request khởi phát ở cuối giây thứ 6 (ví dụ `99` request thành công trong bước `28 req/s`) hoàn tất nốt phần decode thêm ~`0,37 s` sau giây thứ 6, nên chia cho đúng `6 s` làm `goodput` biểu kiến nhỉnh hơn tốc độ bền vững thực (~`99 / 6.37 ≈ 15.54 req/s`). Ngoài ra, sự phân tán ngẫu nhiên của Poisson cũng tạo dao động nhỏ giữa các bậc.

**D3.** Số replica cho 60 req/s và giả định:
- **Giả định:**
  1. Tải đích là `60 req/s` trung bình với phân phối đến Poisson (`messages` và `max_tokens = 32` tương đương baseline, `W ≈ 0.395 s`).
  2. Mục tiêu SLO giữ nguyên: `TTFT p95 ≤ 800 ms` và `availability ≥ 99%`.
  3. Để hấp thụ cụm burst Poisson và giữ `p95 TTFT ≤ 800 ms` mà không phải shed tải hợp lệ, mức tải vận hành an toàn của mỗi provider tối đa **75–80% công suất** (`0.80 × 15.18 ≈ 12.1 req/s`, khớp điểm bắt đầu có queue nhẹ ở `ramp 12 req/s` đạt `good_rate ≥ 0.97`).
  4. Áp dụng dự phòng **N+1** để chịu mất 1 replica khi nâng cấp rolling hoặc lỗi node.
- **Tính số replica:**
  - **Provider (`main-large`, 6 slot/replica):** `ceil(60 / 12.1) = 5` replica phục vụ tải + `1` replica dự phòng = **6 replica provider** (tổng 36 decode slot, công suất lý thuyết ~91 req/s, vận hành ở mức ~66% tải bình thường và 79% khi mất 1 replica).
  - **Gateway:** Gateway là stateless I/O-bound (chỉ giữ kết nối HTTP/SSE, token bucket chuyển sang Redis dùng chung). Trên phần cứng tương đương (8 lõi / 16 luồng), 1 gateway chịu tốt vài trăm kết nối đồng thời, nhưng để đảm bảo **HA (N+1)** và rolling deploy không gián đoạn qua `/readyz`, cần tối thiểu **3 replica gateway** đứng sau Load Balancer + **1 cụm Redis** (Primary + Replica) cho rate limiting phân tán.

## Phần E: Cảnh báo, runbook, postmortem

**E1.** Ngưỡng và % budget mỗi rule (`submission/alerts.json`, `results/alerts.json`):

| Rule | Severity | Cửa sổ dài / ngắn | Burn rate | % budget tiêu trong cửa sổ dài | Kết quả trên `results/alerts.json` |
|---|---|---|---:|---:|---|
| `page-fast` | `page` | 60 phút / 5 phút | 14.4 | `14.4 × (60 / 43.200) =` **2.0%** | Bắt `fast_burn` sau **34 phút**; `blip`: không bắn |
| `page-slow` | `page` | 360 phút (6h) / 30 phút | 6.0 | `6.0 × (360 / 43.200) =` **5.0%** | Bắt `slow_burn` sau **273 phút**; `blip`: không bắn |
| `ticket-chronic` | `ticket` | 4320 phút (3d) / 360 phút (6h) | 1.0 | `1.0 × (4320 / 43.200) =` **10.0%** | Bắt `chronic` sau **2200 phút** (chỉ ticket, không page) |

- **Hiệu quả lọc nhiễu:** So với rule đơn 5 phút ở `results/before/alerts.json` (bị `blip_paged = True`, `chronic_paged = True`, `noise_pages = 5`), cấu hình multi-window (`short = 1/12 long`) chỉ page khi cả hai cửa sổ đồng thời vượt ngưỡng → triệt tiêu hoàn toàn spike 1 phút (`noise_pages = 0`) và `blip` 3 phút (`blip_paged = False`), đồng thời tắt cảnh báo nhanh khi sự cố kết thúc.

**E2.** Runbook cảnh báo page nhanh (`page-fast`):
- **Triệu chứng & kích hoạt:** Cảnh báo `page-fast` bắn khi burn rate error budget vượt `14.4×` (tỉ lệ lỗi ≥ `14.4%` với SLO 99%) trên cả cửa sổ dài 60 phút và cửa sổ ngắn 5 phút (tiêu ≥ 2% budget/giờ).
- **Dashboard & Log JSON cần kiểm tra ngay (`results/*.requests.jsonl`, `*.spans.jsonl`):**
  - Nhóm theo `status` và `reason` (`provider_503`, `provider_429`, `shed`, `tenant_rate_limit`, `breaker_open`) để phân biệt lỗi upstream provider, hết ITPM, hay bị tenant spam làm nghẽn gateway.
  - Kiểm tra `model`, `fallback`, `attempts`, `ttft_ms`, `tpot_ms`, `tenant`, `correlation_id` (đối chiếu OTel span `gen_ai.request.model`, `gen_ai.response.model`, `http.response.status_code`, `app.attempts`).
- **Các bước giảm thiểu theo thứ tự:**
  1. **Xác định phạm vi ảnh hưởng:** Kiểm tra xem lỗi tập trung vào một `tenant` (ví dụ `429` từ provider theo `x-api-key`) hay toàn bộ tenant trên `main-large` (`503`/`504`).
  2. **Kiểm tra circuit breaker & ép fallback:** Nếu `main-large` lỗi > 10% hoặc timeout, xác nhận breaker đã mở và `fallback_model = "fallback-small"` đang gánh tải (`fallback_share` tăng, `ttft_ms` giảm). Nếu breaker đóng chậm, hạ tạm `breaker_failure_threshold` hoặc chuyển định tuyến sang `fallback-small`.
  3. **Cô lập tenant ồn (nếu lỗi 429 hoặc `ttft_ms` tăng vọt):** Kiểm tra tenant có lượng request/token đột biến; siết tạm `tenant_rate_per_s` / `tenant_burst` hoặc chặn/giảm cấp tenant không ưu tiên (`batch`/`noisy`) để cứu `shop` và `bank`.
  4. **Siết admission control:** Nếu `ttft_ms.p95 > 800 ms` do xếp hàng ở provider, hạ `max_inflight` (ví dụ từ `10` xuống `7–8`) để fail-fast `503` sớm hơn, giữ `goodput` cho các request đã nhận.
  5. **Kiểm tra node gateway / provider:** Kiểm tra `/readyz` và `/healthz`; nếu một replica gateway lỗi kết nối nội bộ, bật drain để Load Balancer rút khỏi pool.
- **Khi nào escalate:** Sau **15 phút** giảm thiểu nếu burn rate cửa sổ 5 phút không giảm dưới `14.4×`, hoặc cả `main-large` và `fallback-small` cùng trả `503/429`, escalate ngay lên **Primary Provider On-Call / SRE Lead** và thông báo kênh `#incident-cskh`.
- **Khi nào đóng cảnh báo:** Cửa sổ ngắn 5 phút duy trì burn rate `< 1.0` (`error_rate < 1%`) và `ttft_ms.p95 ≤ 800 ms` ổn định liên tục trong **15–30 phút**; tạo ticket theo dõi postmortem trong 24 giờ.

**E3.** Postmortem sự cố `fast_burn` (≤ 1 trang):
- **Tóm tắt:** Vào ngày thứ 5 của chu kỳ 30 ngày (phút `7800–7860`, tức 10:00–11:00), gateway CSKH ghi nhận tỉ lệ lỗi `25%` kéo dài 60 phút trên hệ thống mô phỏng (`results/alerts.json`). Sự cố đã được cảnh báo `page-fast` phát hiện sau **34 phút** và tự phục hồi hoàn toàn khi nguyên nhân thượng nguồn chấm dứt.
- **Tác động:** Tiêu thụ **4,66% error budget tháng** (`budget_consumed = 0.0466` trong `results/alerts.json`). Tại lưu lượng ban ngày ~300 req/phút (~18.000 request trong 60 phút), ước tính có khoảng **~4.500 request** trả lỗi cho người dùng agent CSKH. Không mất dữ liệu, không rò rỉ thông tin nhạy cảm.
- **Timeline (phút mô phỏng theo `results/alerts.json`):**
  - `T+0m` (phút 7800, 10:00): Tỉ lệ lỗi nhảy từ nền `0.1%` lên `25%`.
  - `T+34m` (phút 7834, 10:34): Luật `page-fast` (60m/5m @ `14.4×`) kích hoạt page tới SRE trực.
  - `T+40m` (phút 7840, 10:40): SRE trực kiểm tra log JSON (`status=503`, `reason=provider_503`), xác nhận `main-large` suy giảm một phần và kích hoạt kiểm tra fallback / tải hệ thống.
  - `T+60m` (phút 7860, 11:00): Tỉ lệ lỗi thượng nguồn trở về `0.1%`; cửa sổ ngắn 5m hạ nhiệt nhanh chóng sau đó.
- **Nguyên nhân gốc (giả định kỹ thuật):** Một shard GPU của provider `main-large` gặp lỗi suy giảm sức khỏe từng phần (trả `503` ngẫu nhiên 25% số gọi). Vì lỗi mang tính rải rác (xác suất 25%, ít khi đạt 5 lỗi *liên tiếp* tuyệt đối), `CircuitBreaker` đếm lỗi liên tiếp có thể chưa bật mở hoàn toàn để chuyển toàn bộ sang `fallback-small`, đồng thời làm độ trễ phát hiện của cửa sổ dài 60 phút mất 34 phút để tích lũy đủ ngưỡng burn `14.4×`.
- **Điều làm tốt:**
  - Hệ thống cảnh báo multi-window `page-fast` bắt trúng sự cố nghiêm trọng mà không tạo cảnh báo giả trong suốt 30 ngày (`noise_pages = 0`, `blip_paged = False`).
  - Lượng budget tiêu (`4.66%`) vẫn nằm trong phạm vi an toàn của chu kỳ 30 ngày, không làm cạn kiệt budget tháng.
- **Điều cần cải thiện:**
  - Độ trễ page 34 phút ở mức lỗi 25% có thể rút ngắn thêm nếu bổ sung cơ chế circuit breaker theo **tỉ lệ lỗi cửa sổ trượt** (ví dụ mở mạch khi error rate > 15% trong 20 request gần nhất) thay vì chỉ đếm lỗi liên tiếp.
  - Cần bảng điều khiển tổng hợp tự động tách `amplification` và `fallback_share` theo từng phút để SRE trực xác định nguyên nhân trong < 2 phút.
- **Action items:**
  1. Bổ sung thiết kế sliding-window error-rate cho `CircuitBreaker` để bắt lỗi bán phần 20–30% nhanh hơn — *Chủ sở hữu: Platform SRE — Hạn: 7 ngày*.
  2. Thiết lập alert dashboard hiển thị trực tiếp `status`, `reason`, `fallback_share` theo `correlation_id` — *Chủ sở hữu: Observability Team — Hạn: 14 ngày*.
  3. Diễn tập định kỳ game-day tiêm 25% lỗi `503` trên staging để đo MTTR thực tế dưới 15 phút — *Chủ sở hữu: CSKH On-call Lead — Hạn: 30 ngày*.

## Ghi chú dùng AI

- **Công cụ sử dụng:** Antigravity (Gemini).
- **Phạm vi hỗ trợ:** Tư vấn triển khai các hook trong `submission/policy.py` (`backoff_delay`, `is_retryable`, `CircuitBreaker`, `TokenBucket`, `should_shed`), cấu hình 3 luật burn-rate trong `submission/alerts.json`, chạy các kịch bản đo trước/sau bằng `lab.py`, và hỗ trợ soạn thảo cấu trúc câu trả lời trong `submission/REPORT.md`.
- **Kiểm chứng:** Toàn bộ số liệu trong báo cáo được sinh trực tiếp từ `lab.py all` và các lượt chạy `lab.py chaos --out results/before` / `results/steps/*`; tự viết script đối chiếu `results/baseline.requests.jsonl` với `results/baseline.json` (khớp `187.0 ms`), kiểm tra lại công thức Little's Law và chạy `python -m labkit` để xác nhận toàn bộ tệp frozen còn nguyên và mọi kết quả khớp SHA-256 của `policy.py` và `alerts.json`.
