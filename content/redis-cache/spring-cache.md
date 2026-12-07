---
objectives:
  - Hiểu mẫu cache-aside và lý do cache làm giảm độ trễ, giảm tải database
  - Dùng @Cacheable, @CachePut, @CacheEvict, @Caching với RedisCacheManager (case R09)
  - Cấu hình TTL riêng cho từng cache, tiền tố key và serializer JSON
  - Nhận ra vấn đề nhất quán cache khi dữ liệu thay đổi
---

## Cache-aside trong một hình

![Cache-aside: đọc Redis trước; miss thì đọc DB rồi ghi Redis kèm TTL; ghi DB thì xoá/ghi đè cache](/images/diagrams/redis-cache-aside.svg "Mẫu cache-aside")

1. Đọc cache. **HIT** → trả ngay (≈ 1 ms).
2. **MISS** → đọc DB (chậm), ghi vào cache kèm TTL, trả kết quả.
3. Khi dữ liệu đổi → **xoá** hoặc **ghi đè** entry trong cache.

Spring Cache gói mẫu này thành annotation; Redis là nơi lưu chung cho mọi instance của ứng dụng.

## Cấu hình trong lab

```java
@Bean
RedisCacheManagerBuilderCustomizer cacheCustomizer(GenericJacksonJsonRedisSerializer json) {
    RedisCacheConfiguration defaults = RedisCacheConfiguration.defaultCacheConfig()
            .entryTtl(Duration.ofMinutes(5))                 // TTL mặc định
            .prefixCacheNameWith("lab:cache:")               // key: lab:cache:products::1
            .serializeValuesWith(SerializationPair.fromSerializer(json));
    return builder -> builder
            .cacheDefaults(defaults)
            .withCacheConfiguration("products", defaults.entryTtl(Duration.ofMinutes(10))
                    .serializeValuesWith(SerializationPair.fromSerializer(new JacksonJsonRedisSerializer<>(Product.class))))
            .withCacheConfiguration("product-search", defaults.entryTtl(Duration.ofSeconds(30)) ...)
            .enableStatistics();
}
```

`ProductRepository` giả lập DB chậm: mỗi truy vấn `sleep 500 ms` và đếm `totalDbQueries`.

```java
@Cacheable(cacheNames = "products", key = "#id", unless = "#result == null")
public Product find(long id) { return repository.findById(id); }

@Cacheable(cacheNames = "product-search", key = "#keyword.toLowerCase()", sync = true)
public List<Product> search(String keyword) { return repository.search(keyword); }

@Caching(put   = @CachePut(cacheNames = "products", key = "#id"),
         evict = @CacheEvict(cacheNames = "product-search", allEntries = true))
public Product updatePrice(long id, BigDecimal price) { return repository.updatePrice(id, price); }
```

- `unless = "#result == null"` — không cache kết quả rỗng.
- `sync = true` — nhiều request cùng miss **trong một JVM** thì chỉ một request gọi DB (chống *cache stampede* cục bộ).
- `@CachePut` — luôn chạy method rồi **ghi đè** cache bằng kết quả mới (write-through). Kèm `@CacheEvict(allEntries)` cho cache tìm kiếm vì kết quả tìm kiếm cũ có thể chứa giá cũ.

## Chạy lab

```bash
curl -X DELETE localhost:8080/api/redis/r09/products/cache
curl localhost:8080/api/redis/r09/products/1                       # MISS
curl localhost:8080/api/redis/r09/products/1                       # HIT
curl -X PUT 'localhost:8080/api/redis/r09/products/1/price?price=99000'
curl localhost:8080/api/redis/r09/products/1                       # HIT với giá mới
curl 'localhost:8080/api/redis/r09/products?keyword=bún'           # MISS
curl 'localhost:8080/api/redis/r09/products?keyword=bún'           # HIT
```

![Kết quả R09: MISS 505ms → HIT 1ms; PUT price 99000 ghi đè cache; HIT giá mới 0ms; tìm 'bún' MISS 505ms → HIT 0ms; totalDbQueries 1→2→3](/images/results/R09.png "R09 — độ trễ HIT/MISS và số truy vấn DB")

| Bước | Nguồn | Thời gian | `totalDbQueries` |
|---|---|---|---|
| GET 1 lần 1 | DATABASE (miss) | 505 ms | 1 |
| GET 1 lần 2 | REDIS (hit) | 1 ms | 1 |
| PUT giá 99000 | DB + `@CachePut` | 501 ms | 2 |
| GET 1 lần 3 | REDIS (hit), **giá 99000** | 0 ms | 2 |
| tìm "bún" lần 1 | DATABASE (miss) | 505 ms | 3 |
| tìm "bún" lần 2 | REDIS (hit) | 0 ms | 3 |

Sau `PUT`, lần đọc kế tiếp là **HIT với giá mới** — nhờ `@CachePut`, người dùng không bao giờ thấy giá cũ, và cũng không phải trả thêm 500 ms để nạp lại.

RedisInsight hiển thị key `lab:cache:products::1` dạng JSON **không có `@class`** (cache `products` dùng serializer có kiểu cố định) và TTL ~600 giây:

![RedisInsight: key lab:cache:products::1 dạng JSON với TTL](/images/ui/ri-cache-product.png "RedisInsight — entry của Spring Cache")

## Bẫy thường gặp

- **Self-invocation**: gọi `this.find(id)` từ trong cùng class sẽ **bỏ qua** cache (annotation hoạt động qua proxy).
- **Cache object mutable**: sửa object lấy từ cache local không ảnh hưởng Redis, nhưng dễ gây nhầm lẫn — dùng `record` bất biến như lab.
- **Nhiều service cùng sửa dữ liệu**: `@CachePut` chỉ chạy ở service đã cập nhật. Service khác sửa DB trực tiếp → cache cũ tới khi hết TTL. Giải pháp: phát sự kiện thay đổi qua Kafka và huỷ cache ở mọi nơi (bài **C02**).

## Bài tập

1. Gọi `GET /actuator/metrics/cache.gets?tag=cache:products&tag=result:hit` sau vài lần đọc để xem thống kê hit/miss.
2. Viết endpoint `@CacheEvict` theo id rồi kiểm tra key biến mất trong RedisInsight.
3. Tạo 10 request song song `GET /products?keyword=phở` khi cache trống (`xargs -P 10`). `totalDbQueries` tăng bao nhiêu? Bỏ `sync = true` và thử lại.

```quiz
[
  {"q": "@CachePut khác @Cacheable ở điểm nào?", "options": ["@CachePut không bao giờ chạy method", "@CachePut luôn chạy method và ghi đè cache bằng kết quả", "@CachePut xoá cache", "Không khác"], "answer": 1, "explain": "@Cacheable bỏ qua method khi HIT; @CachePut luôn chạy."},
  {"q": "sync=true trong @Cacheable bảo vệ khỏi điều gì?", "options": ["Mất dữ liệu Redis", "Nhiều request cùng miss gọi DB đồng thời (stampede) trong một JVM", "Lỗi serializer", "Key quá dài"], "answer": 1, "explain": "Chỉ trong một JVM; nhiều instance cần mutex Redis (bài R10)."},
  {"q": "Gọi this.find(id) bên trong ProductService có dùng cache không?", "options": ["Có", "Không, vì gọi nội bộ bỏ qua proxy AOP", "Chỉ khi sync=true", "Chỉ lần đầu"], "answer": 1, "explain": "Annotation cache hoạt động qua proxy Spring."},
  {"q": "Key Redis của cache products id=1 trong lab là?", "options": ["products:1", "lab:cache:products::1", "cache:1", "lab:products:1"], "answer": 1, "explain": "prefixCacheNameWith(\"lab:cache:\") + tên cache + :: + key."}
]
```
