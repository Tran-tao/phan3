# Số liệu cho báo cáo

Xuất lúc 24/12/2026 10:18 (giờ Việt Nam).

## Dữ liệu giá

| Khung | Tổng số nến | Có tải bù | Từ | Đến |
| --- | --- | --- | --- | --- |
| 1s | 218,335 | 5 | 22/12/2026 14:14 | 23/12/2026 02:22 |
| 5s | 43,660 | 0 | 22/12/2026 14:14 | 23/12/2026 02:22 |
| 1m | 54,025 | 50,390 | 15/12/2026 14:17 | 23/12/2026 02:22 |

Cột "Có tải bù" gồm nến lấy qua REST sau khi mất kết nối và lịch sử nến 1 phút do Binance tổng hợp sẵn (không qua Flink).

## Tin tức theo nguồn

| Nguồn | Số tin |
| --- | --- |
| cryptopotato | 45 |
| decrypt | 42 |
| cointelegraph | 42 |
| cryptoslate | 21 |
| newsbtc | 20 |
| bitcoinist | 14 |

## Độ trễ, 72 giờ gần nhất

| Khung | Số nến | p50 (giây) | p95 (giây) | Lớn nhất (giây) |
| --- | --- | --- | --- | --- |
| 1s | 218,330 | 0.12 | 0.28 | 345.33 |
| 5s | 43,660 | 1.25 | 1.45 | 339.43 |
| 1m | 3,635 | 1.25 | 1.45 | 279.41 |

## Độ trễ tin tức

| Chặng | Số tin | p50 (giây) | p95 (giây) | Lớn nhất (giây) |
| --- | --- | --- | --- | --- |
| Báo đăng → producer nhận (gồm chờ RSS và nhịp quét 60 giây) | 54 | 261.1 | 492.7 | 10,869.6 |
| Producer nhận → có điểm trong PostgreSQL | 54 | 0.4 | 0.6 | 0.6 |
| Tổng cộng | 54 | 261.4 | 493.0 | 10,870.0 |

## Tương quan cảm xúc và lợi suất sau tin

| Phạm vi | Mô hình | Sau (phút) | n | Spearman | p-value |
| --- | --- | --- | --- | --- | --- |
| Tin chung (so với BTC) | finbert | 5 | 91 | 0.014 | 0.898 |
| Tin chung (so với BTC) | finbert | 15 | 90 | 0.115 | 0.279 |
| Tin chung (so với BTC) | finbert | 60 | 89 | 0.022 | 0.830 |
| Tin chung (so với BTC) | vader | 5 | 91 | 0.046 | 0.658 |
| Tin chung (so với BTC) | vader | 15 | 90 | -0.007 | 0.951 |
| Tin chung (so với BTC) | vader | 60 | 89 | 0.039 | 0.724 |
| Tin nhắc đích danh | finbert | 5 | 105 | 0.122 | 0.210 |
| Tin nhắc đích danh | finbert | 15 | 105 | 0.021 | 0.837 |
| Tin nhắc đích danh | finbert | 60 | 101 | -0.022 | 0.837 |
| Tin nhắc đích danh | vader | 5 | 105 | -0.056 | 0.571 |
| Tin nhắc đích danh | vader | 15 | 105 | 0.073 | 0.455 |
| Tin nhắc đích danh | vader | 60 | 101 | 0.016 | 0.883 |

Đã làm 12 phép kiểm định; p-value nhỏ nhất là 0.210. Theo hiệu chỉnh Bonferroni, ngưỡng có ý nghĩa ở mức 5% là 0.0042, nên không kết quả nào đạt ngưỡng này.

## Dự báo hướng giá, có và không có cảm xúc

### Cảm xúc từ finbert (đơn vị: %, chênh lệch là điểm %)

| Dự báo sau (phút) | Luôn đoán một chiều | Lặp lại hướng trước | Chỉ giá | Giá + cảm xúc | Chênh lệch | KTC 95% dưới | KTC 95% trên | Mẫu train | Mẫu test | Mẫu test có tin |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 49.83 | 47.96 | 51.98 | 51.54 | -0.44 | -1.65 | 0.64 | 28,702 | 12,305 | 76.20 |
| 15 | 47.41 | 48.41 | 49.28 | 48.77 | -0.51 | -1.06 | -0.02 | 30,153 | 12,957 | 75.83 |

Sau 1 phút: chưa thấy cảm xúc cải thiện dự báo. Sau 15 phút: cảm xúc làm dự báo kém đi.

### Cảm xúc từ vader (đơn vị: %, chênh lệch là điểm %)

| Dự báo sau (phút) | Luôn đoán một chiều | Lặp lại hướng trước | Chỉ giá | Giá + cảm xúc | Chênh lệch | KTC 95% dưới | KTC 95% trên | Mẫu train | Mẫu test | Mẫu test có tin |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 49.83 | 47.96 | 51.98 | 51.40 | -0.58 | -1.70 | 0.47 | 28,702 | 12,305 | 76.20 |
| 15 | 47.41 | 48.41 | 49.28 | 48.82 | -0.46 | -1.35 | 0.44 | 30,153 | 12,957 | 75.83 |

Sau 1 phút: chưa thấy cảm xúc cải thiện dự báo. Sau 15 phút: chưa thấy cảm xúc cải thiện dự báo.
