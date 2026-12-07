---
objectives:
  - Hiểu producer idempotent, transactional producer và isolation level read_committed/read_uncommitted
  - Quan sát bản ghi của transaction bị abort: vẫn nằm trên log nhưng consumer read_committed không thấy (case K10)
  - Dựng luồng exactly-once consume → process → produce với KafkaTransactionManager
  - Biết giới hạn của exactly-once: chỉ trong phạm vi Kafka
---

## Ba tầng đảm bảo

1. **Producer idempotent** (`enable.idempotence=true`, lab đã bật): broker gắn `producerId + sequence` cho mỗi bản ghi, retry của producer không tạo bản trùng **trong một partition**.
2. **Transactional producer** (`transactional.id`): ghi vào **nhiều partition/topic** theo kiểu *tất cả hoặc không gì cả*. Broker ghi thêm *control record* COMMIT/ABORT.
3. **Consumer `isolation.level=read_committed`**: chỉ đọc bản ghi của transaction đã COMMIT; bản ghi bị ABORT bị lọc bỏ.

![Transaction: begin → send bước 1, bước 2 → commit/abort; read_committed chỉ thấy commit, read_uncommitted thấy tất cả](/images/diagrams/kafka-transaction.svg "Transaction Kafka và isolation level")

## Case K10 (phần 1) — commit và abort

```java
@Bean
ProducerFactory<String, Object> txProducerFactory(KafkaProperties properties) {
    var pf = new DefaultKafkaProducerFactory<String, Object>(properties.buildProducerProperties());
    pf.setTransactionIdPrefix("lab-tx-");      // bật transaction
    return pf;
}

txKafka.executeInTransaction(t -> {
    t.send(TX, id, "tx " + id + " – bước 1");
    t.send(TX, id, "tx " + id + " – bước 2");
    t.flush();                                  // đẩy lên broker trước để thấy rõ chúng bị ABORT
    if (fail) throw new IllegalStateException("lỗi giữa transaction");
    return null;
});

@KafkaListener(..., groupId = "lab-tx-committed",   properties = "isolation.level=read_committed")
@KafkaListener(..., groupId = "lab-tx-uncommitted", properties = "isolation.level=read_uncommitted")
```

```bash
curl -X POST 'localhost:8080/api/kafka/k10/tx?fail=false'
curl -X POST 'localhost:8080/api/kafka/k10/tx?fail=true'
```

Kết quả (xem ảnh tổng hợp bên dưới):

- tx `94eced` **COMMITTED** → cả hai consumer đều nhận "bước 1" và "bước 2".
- tx `8f93ec` **ABORTED** → chỉ consumer `read_uncommitted` nhận; consumer `read_committed` **không thấy gì**.

Bản ghi của transaction bị abort **vẫn nằm trên log** — Kafka UI (đọc kiểu uncommitted) hiển thị đủ 4 bản ghi. Để ý offset nhảy từ 1 lên 3: offset 2 bị *control record* COMMIT chiếm.

![Kafka UI: lab.tx có offset 0,1 (tx 94eced) và 3,4 (tx 8f93ec), offset 2 là control record](/images/ui/ku-tx-messages.png "lab.tx — bản ghi bị abort vẫn ở trên log")

## Case K10 (phần 2) — exactly-once consume → process → produce

Bài toán kinh điển: đọc từ `lab.tx.in`, biến đổi, ghi ra `lab.tx.out`. Nếu crash sau khi ghi output nhưng trước khi commit offset input → xử lý lại → **output trùng**. Giải pháp: đưa **offset của input** vào **cùng transaction** với output (`sendOffsetsToTransaction`). Spring làm việc này khi container có `KafkaTransactionManager`:

```java
@KafkaListener(id = "k10-eos", topics = TX_IN, groupId = "lab-tx-eos", containerFactory = "eosFactory",
        properties = "isolation.level=read_committed")
public void process(String text, @Header(KafkaHeaders.OFFSET) long offset) {
    txKafka.send(TX_OUT, text.toUpperCase());        // tham gia transaction của container
    if (text.contains("boom")) throw new IllegalStateException("lỗi sau khi gửi → rollback");
}
```

```bash
curl -X POST 'localhost:8080/api/kafka/k10/eos?text=exactly once'
curl -X POST 'localhost:8080/api/kafka/k10/eos?text=boom'
sleep 8
curl 'localhost:8080/api/logs?channel=kafka.k10'
```

![Kết quả K10: COMMITTED thấy ở cả hai consumer, ABORTED chỉ read_uncommitted; EOS: EXACTLY ONCE được commit, BOOM gửi 3 lần đều rollback rồi bị bỏ qua](/images/results/K10.png "K10 — transaction, isolation level và exactly-once")

- `exactly once` → gửi `EXACTLY ONCE` trong transaction → consumer output (read_committed) nhận **đúng một lần**.
- `boom` → listener gửi `BOOM` rồi ném lỗi → transaction rollback, `BOOM` bị huỷ. Error handler thử lại → **3 lần** "đã gửi 'BOOM'" nhưng **không lần nào** tới consumer output. Sau 3 lần, offset input được bỏ qua.

![Kafka UI: lab.tx.out chỉ có một bản ghi EXACTLY ONCE ở offset 0](/images/ui/ku-tx-out.png "lab.tx.out — chỉ bản ghi đã commit hiển thị, không có BOOM")

Trên `lab.tx.out`, Kafka UI chỉ liệt kê **một** bản ghi `EXACTLY ONCE`. Khác với phần 1 (có `flush()` nên bản ghi bị abort đã lên broker), ở đây `BOOM` còn nằm trong bộ đệm producer khi transaction bị huỷ: `abortTransaction()` bỏ luôn các batch chưa gửi, nên chúng không bao giờ xuất hiện trên log. Dù ở trường hợp nào, consumer `read_committed` cũng không thấy dữ liệu của transaction bị abort.

## Giới hạn của exactly-once

- Chỉ đúng khi **cả input và output đều là Kafka**. Nếu listener ghi DB, gọi API, cộng điểm trong Redis… các tác động đó **không** được rollback cùng transaction Kafka → cần **idempotency** (bài C01) hoặc mẫu *outbox*.
- Transaction tốn thêm round-trip tới transaction coordinator: request `fail=false` mất ~540 ms ở lần đầu (khởi tạo producer giao dịch), các lần sau nhanh hơn nhiều.
- Mọi consumer phía sau phải dùng `read_committed`, nếu không vẫn đọc được bản ghi bị abort.

## Bài tập

1. Gọi `tx?fail=true` 5 lần rồi xem `lab.tx` trên Kafka UI: offset tăng bao nhiêu mỗi lần? Vì sao?
2. Trong `process()`, thêm một lệnh `INCR` Redis trước khi ném lỗi với `boom`. Sau 3 lần rollback, giá trị Redis là bao nhiêu? Rút ra kết luận.
3. Kafka Streams bật exactly-once bằng cấu hình nào? (Gợi ý: `processing.guarantee`.)

```quiz
[
  {"q": "Consumer read_committed đọc gì từ transaction bị ABORT?", "options": ["Tất cả bản ghi", "Không bản ghi nào", "Chỉ bản ghi đầu", "Chỉ control record"], "answer": 1, "explain": "Bản ghi bị abort được lọc bỏ."},
  {"q": "Bản ghi của transaction bị abort có còn trên log không?", "options": ["Bị xoá ngay", "Vẫn còn, kèm control record ABORT", "Chuyển sang DLT", "Bị compaction"], "answer": 1, "explain": "Kafka UI và consumer read_uncommitted vẫn thấy."},
  {"q": "Exactly-once consume→process→produce đạt được nhờ?", "options": ["Commit offset trước khi xử lý", "Gửi output và offset input trong cùng một transaction", "Dùng Redis lock", "Tăng retries"], "answer": 1, "explain": "sendOffsetsToTransaction gắn commit offset vào transaction."},
  {"q": "Listener EOS ghi thêm vào PostgreSQL. Transaction Kafka có rollback bản ghi DB không?", "options": ["Có", "Không — cần idempotency hoặc outbox", "Có nếu dùng read_committed", "Chỉ khi DB cùng máy"], "answer": 1, "explain": "Exactly-once của Kafka chỉ trong phạm vi Kafka."}
]
```
