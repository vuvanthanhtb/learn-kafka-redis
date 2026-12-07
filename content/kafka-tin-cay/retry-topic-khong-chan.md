---
objectives:
  - Hiểu retry không chặn: chuyển bản ghi lỗi sang các topic retry có độ trễ tăng dần
  - Cấu hình @RetryableTopic với attempts, backoff luỹ thừa, exclude và @DltHandler (case K09)
  - Biết đánh đổi: không chặn partition nhưng mất thứ tự giữa bản ghi lỗi và bản ghi mới
---

## Vì sao cần retry không chặn?

Ở bài trước, trong lúc một bản ghi retry, **mọi bản ghi phía sau phải chờ**. Với thanh toán: một giao dịch bị cổng thanh toán timeout không nên làm hàng nghìn giao dịch khác đứng yên.

Ý tưởng: lỗi → **gửi bản ghi sang một topic khác** (`...-retry-1000`) và commit offset ở topic chính ngay. Một consumer khác đọc topic retry, **chờ đủ độ trễ** rồi xử lý lại. Lỗi tiếp → sang `...-retry-2000`, rồi `...-retry-4000`, cuối cùng `...-dlt`.

![Topic chính lab.payments → retry-1000 → retry-2000 → retry-4000 → dlt; partition chính không bị chặn](/images/diagrams/kafka-retry-topic.svg "Retry topic: backoff 1s → 2s → 4s rồi DLT")

## Case K09 — thanh toán

```java
@RetryableTopic(
        attempts = "4",                                          // 1 lần chính + 3 lần retry
        backOff = @BackOff(delay = 1000, multiplier = 2.0),      // 1s, 2s, 4s
        exclude = IllegalArgumentException.class,                // lỗi này → DLT ngay
        dltStrategy = DltStrategy.FAIL_ON_ERROR,
        numPartitions = "1", replicationFactor = "1")
@KafkaListener(id = "k09-payments", topics = PAYMENTS, groupId = "lab-payments")
public void onPayment(PaymentEvent payment, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
    int attempt = attempts.merge(payment.paymentId(), 1, Integer::sum);
    if (payment.failTimes() < 0) throw new IllegalArgumentException("thẻ bị từ chối – không retry");
    if (attempt <= payment.failTimes()) throw new IllegalStateException("cổng thanh toán timeout");
    log.add("kafka.k09", "%s THÀNH CÔNG ở lần %d", payment.paymentId(), attempt);
}

@DltHandler
public void onDlt(PaymentEvent payment, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) { ... }
```

Spring Kafka **tự tạo** các topic `lab.payments-retry-1000`, `-retry-2000`, `-retry-4000`, `lab.payments-dlt` và các listener tương ứng. Tham số `failTimes` trong payload cho biết payment sẽ lỗi bao nhiêu lần đầu.

```bash
curl -X POST 'localhost:8080/api/kafka/k09/payments?amount=150000&failTimes=2'
curl -X POST 'localhost:8080/api/kafka/k09/payments?amount=990000&failTimes=9'
curl -X POST 'localhost:8080/api/kafka/k09/payments?amount=50000&failTimes=-1'
sleep 10
curl 'localhost:8080/api/logs?channel=kafka.k09'
```

![Kết quả K09: pay-0a1985 thành công lần 3 trên retry-2000; pay-6e7b41 qua retry-1000/2000/4000 rồi DLT sau 4 lần; pay-5c4bc4 DLT ngay sau 1 lần](/images/results/K09.png "K09 — ba payment, ba số phận")

Theo dõi từng payment trong log:

| Payment | failTimes | Hành trình | Kết cục |
|---|---|---|---|
| `pay-0a1985` | 2 | `lab.payments` → `retry-1000` → `retry-2000` | **Thành công ở lần 3** |
| `pay-6e7b41` | 9 | `lab.payments` → `retry-1000` → `retry-2000` → `retry-4000` | **DLT sau 4 lần** |
| `pay-5c4bc4` | -1 | `lab.payments` | **DLT ngay sau 1 lần** (`IllegalArgumentException` bị `exclude`) |

Quan sát quan trọng: ở lần 1, **cả ba payment được xử lý liên tiếp** trên `lab.payments` (luồng `kafka-3`) — payment lỗi không chặn payment sau. Các lần retry chạy trên **luồng khác** (`kafka-31`, `kafka-12`, `kafka-13`) tương ứng từng topic retry.

Trên Kafka UI, lọc `lab.payments` sẽ thấy đủ chuỗi topic và số message đi qua mỗi topic: 3 message vào topic chính, 2 vào `retry-1000`, 2 vào `retry-2000`, 1 vào `retry-4000`, 2 vào `dlt`.

![Kafka UI: các topic lab.payments, -retry-1000, -retry-2000, -retry-4000, -dlt và số message](/images/ui/ku-payments-topics.png "Chuỗi topic do @RetryableTopic tạo")

![Kafka UI: bản ghi trong lab.payments-dlt](/images/ui/ku-payments-dlt.png "lab.payments-dlt — hai payment thất bại")

## Retry chặn hay không chặn?

| | Retry chặn (K08) | Retry topic (K09) |
|---|---|---|
| Bản ghi sau có phải chờ? | Có | Không |
| Giữ thứ tự theo key? | Có | **Không** — bản ghi mới cùng key có thể được xử lý trước bản đang retry |
| Số topic | 1 + DLT | 1 + N retry + DLT |
| Phù hợp | Lỗi hiếm, thứ tự quan trọng | Lỗi tạm thời phổ biến, mỗi bản ghi độc lập (thanh toán, gửi email) |

> Lưu ý: topic retry thực hiện "chờ" bằng cách **pause partition** tới khi đến hạn, không phải `Thread.sleep`. Độ trễ thực tế ≥ backoff.

## Bài tập

1. Gửi 20 payment `failTimes=1` cùng lúc với 20 payment `failTimes=0`. Đo thời gian tới khi tất cả thành công và so với K08 (retry chặn).
2. Đổi `attempts = "3"` — topic nào không còn được tạo? (Chú ý: topic cũ vẫn tồn tại trên broker.)
3. Nếu payment `P1` của khách A đang retry và `P2` (hoàn tiền P1) của khách A tới — chuyện gì có thể sai? Đề xuất cách thiết kế.

```quiz
[
  {"q": "Với attempts=4 và backoff 1000ms x2, các topic retry là?", "options": ["retry-1000, retry-1000, retry-1000", "retry-1000, retry-2000, retry-4000", "retry-0, retry-1, retry-2", "Chỉ có DLT"], "answer": 1, "explain": "Mỗi lần retry có topic riêng với độ trễ nhân đôi."},
  {"q": "Ưu điểm lớn nhất của retry topic so với retry chặn?", "options": ["Giữ thứ tự tuyệt đối", "Bản ghi lỗi không chặn các bản ghi khác trong partition", "Ít topic hơn", "Không cần DLT"], "answer": 1, "explain": "Bản ghi lỗi được chuyển đi, offset topic chính commit ngay."},
  {"q": "pay-5c4bc4 (failTimes=-1) vào DLT sau mấy lần?", "options": ["1", "2", "4", "9"], "answer": 0, "explain": "IllegalArgumentException nằm trong exclude."},
  {"q": "Nhược điểm của retry topic?", "options": ["Mất dữ liệu", "Có thể mất thứ tự giữa các bản ghi cùng key", "Không chạy được với Spring", "Tốn nhiều RAM Redis"], "answer": 1, "explain": "Bản ghi mới có thể được xử lý trước bản đang retry."}
]
```
