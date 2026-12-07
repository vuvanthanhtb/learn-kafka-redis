---
objectives:
  - Hiểu vấn đề cache cũ khi nhiều service cùng dùng một dữ liệu
  - Phát sự kiện thay đổi lên Kafka và huỷ cache Redis ở phía tiêu thụ (case C02)
  - Biết vì sao mỗi instance dùng group id riêng và auto.offset.reset=latest cho mẫu broadcast này
---

## Bài toán

Ở bài Spring Cache (R09), `@CachePut` cập nhật cache **ngay trong service vừa ghi DB**. Thực tế:

- Giá sản phẩm có thể bị sửa bởi **service khác** (back-office, job đồng bộ ERP), không đi qua `@CachePut`.
- Mỗi instance có thể có **cache local** (Caffeine) mà Redis không biết.

Kết quả: người dùng thấy giá cũ tới khi cache hết TTL (10 phút). Giải pháp: **bên ghi phát sự kiện "đã thay đổi"**, mọi bên giữ cache **lắng nghe và huỷ**.

![Admin cập nhật giá → ghi DB → gửi ProductChanged lên Kafka → listener evict products::3 trong Redis → lần GET sau MISS và nạp giá mới](/images/diagrams/combo-cache-invalidation.svg "Huỷ cache theo sự kiện")

## Case C02

Bên ghi **chỉ** cập nhật DB và gửi sự kiện, **không** đụng cache:

```java
public Map<String, Object> updatePrice(long id, BigDecimal price) throws Exception {
    var product = repository.updatePrice(id, price);                         // chỉ ghi DB
    kafka.send(PRODUCT_CHANGED, String.valueOf(id), new ProductChanged(id, "price=" + price)).get();
    ...
}
```

Bên giữ cache lắng nghe và huỷ:

```java
@KafkaListener(id = "c02-cache-invalidation", topics = PRODUCT_CHANGED,
        groupId = "lab-cache-invalidation-#{T(java.util.UUID).randomUUID()}",   // mỗi instance một group
        properties = "auto.offset.reset=latest")                                  // chỉ quan tâm thay đổi mới
public void onChanged(ProductChanged event) {
    cacheManager.getCache("products").evict(event.productId());
    cacheManager.getCache("product-search").clear();
}
```

- **Group id ngẫu nhiên** cho mỗi instance → mỗi instance đều nhận **mọi** sự kiện (broadcast, bài K05). Nếu dùng chung group, chỉ một instance được huỷ cache local của nó.
- `auto.offset.reset=latest` → instance mới khởi động không cần xử lý lại lịch sử thay đổi (cache của nó vốn trống).

## Chạy lab

```bash
curl localhost:8080/api/redis/r09/products/3                                  # MISS 500ms → nạp cache
curl localhost:8080/api/redis/r09/products/3                                  # HIT 0ms
curl -X PUT 'localhost:8080/api/combo/c02/products/3/price?price=12345'       # đổi giá qua "service khác"
sleep 1
curl localhost:8080/api/redis/r09/products/3                                  # MISS → giá mới 12345
curl 'localhost:8080/api/logs?channel=combo.c02'
```

![Kết quả C02: Phở bò 30000 MISS 500ms → HIT 0ms; PUT giá 12345 gửi sự kiện; listener evict products::3; GET tiếp theo MISS 501ms trả giá 12345](/images/results/C02.png "C02 — huỷ cache ngay khi giá đổi")

| Bước | Nguồn | Giá | Thời gian |
|---|---|---|---|
| GET lần 1 | DATABASE (miss) | 30 000 | 500 ms |
| GET lần 2 | REDIS (hit) | 30 000 | 0 ms |
| PUT qua C02 | DB + sự kiện Kafka | → 12 345 | — |
| *listener* | `evict products::3 (price=12345)` | | |
| GET lần 3 | DATABASE (miss) | **12 345** | 501 ms |

Không có C02, lần GET thứ 3 sẽ là HIT với **giá cũ 30 000** trong tối đa 10 phút.

## Thiết kế thực tế

- **Huỷ (evict) thay vì cập nhật (put)** trong listener: đơn giản và an toàn hơn khi sự kiện tới không theo thứ tự — lần đọc sau luôn lấy dữ liệu mới nhất từ DB.
- **Vẫn giữ TTL** làm lưới an toàn: nếu một sự kiện bị mất (listener lỗi), cache cũ cũng chỉ sống tới hết TTL.
- Để không mất sự kiện khi DB commit nhưng gửi Kafka lỗi: dùng **Transactional Outbox** (ghi sự kiện vào bảng outbox cùng transaction DB, rồi Debezium/CDC đẩy lên Kafka) hoặc CDC trực tiếp từ binlog.
- Có khoảng **race nhỏ**: request đọc DB (giá cũ) → evict xảy ra → request ghi giá cũ vào cache. Giảm thiểu bằng *delayed double delete* (evict lần hai sau vài trăm ms) hoặc version trong cache.

## Bài tập

1. Chạy hai instance app (cổng 8080 và 8090). Cập nhật giá qua instance 1 và kiểm tra cache của instance 2 cũng bị huỷ (gợi ý: thêm Caffeine local cache để thấy rõ).
2. Đổi listener sang dùng chung một `groupId` cố định và lặp lại bài 1. Điều gì xảy ra?
3. Phác thảo bảng `outbox` và job đẩy sự kiện lên Kafka.

```quiz
[
  {"q": "Vì sao listener C02 dùng group id ngẫu nhiên cho mỗi instance?", "options": ["Để chia tải", "Để mọi instance đều nhận mọi sự kiện và huỷ cache của chính mình", "Để đọc từ đầu topic", "Do Kafka bắt buộc"], "answer": 1, "explain": "Khác group = broadcast."},
  {"q": "auto.offset.reset=latest trong C02 có ý nghĩa gì?", "options": ["Đọc lại toàn bộ lịch sử", "Instance mới chỉ nhận thay đổi từ thời điểm khởi động", "Không commit offset", "Bỏ qua mọi sự kiện"], "answer": 1, "explain": "Cache của instance mới vốn trống, không cần lịch sử."},
  {"q": "Vì sao vẫn giữ TTL dù đã huỷ cache theo sự kiện?", "options": ["Không cần thiết", "Làm lưới an toàn nếu sự kiện bị mất", "Để Kafka nhanh hơn", "Để tiết kiệm CPU"], "answer": 1, "explain": "Cache cũ chỉ sống tới hết TTL."},
  {"q": "Transactional Outbox giải quyết vấn đề gì?", "options": ["Cache stampede", "DB commit thành công nhưng gửi sự kiện Kafka thất bại (hoặc ngược lại)", "Mất thứ tự partition", "Rate limit"], "answer": 1, "explain": "Ghi sự kiện cùng transaction DB rồi đẩy lên Kafka."}
]
```
