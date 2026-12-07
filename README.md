# learn-kafka-redis

Khóa học **Kafka & Redis từ cơ bản đến thực chiến**, song ngữ Việt – Anh (tiếng Việt là bản chính và mặc định), xây dựng bằng **Next.js**. Mọi kết quả minh họa trong bài lấy từ phòng lab [kafka-redis-lab](https://github.com/vuvanthanhtb/kafka-redis-lab) (Spring Boot 4.1, Kafka 4.1 KRaft, Redis 7.4) và có hình ảnh chi tiết.

*A bilingual Kafka & Redis course (Vietnamese is the primary, default language; every lesson also has an English version) built with Next.js. Every illustrated result comes from the kafka-redis-lab project and is shown with detailed images.*

## Nội dung / Contents

| Cấp độ / Level | Module | Bài học / Lessons | Case |
|---|---|---|---|
| 1. Nền tảng | M01 Chuẩn bị lab | Tổng quan khóa học & dựng lab | — |
| | M02 Kafka cơ bản | Kiến trúc Kafka · Key, partition & thứ tự · Producer: kiểu gửi & header · Consumer group & batch | K01–K06, K18 |
| | M03 Redis cơ bản | Redis & String · Hash, List, Set · Sorted Set & bảng xếp hạng · HyperLogLog, Bitmap, Geo | R01–R08, R20 |
| 2. Trung cấp | M04 Kafka tin cậy | Commit offset & replay · Retry & Dead Letter Topic · Retry topic không chặn · Transaction & exactly-once | K07–K10, K14 |
| | M05 Redis làm cache | Spring Cache · Cache-aside nâng cao · Repository & keyspace event | R09, R10, R18, R19 |
| 3. Nâng cao | M06 Kafka nâng cao | Mẫu giao tiếp (request/reply, filter, đa kiểu) · Kafka Streams · Compaction & quản trị | K11–K13, K15–K17 |
| | M07 Redis nâng cao | Khoá phân tán · Rate limiting · Transaction, pipeline & Lua · Pub/Sub & Streams | R11–R17 |
| 4. Thực chiến | M08 Kafka kết hợp Redis | Consumer idempotent · Huỷ cache theo sự kiện · Phân tích thời gian thực · Tổng kết production | C01–C03 |

- **27 bài học**, **41 case** của lab; mỗi bài có mục tiêu, lý thuyết, sơ đồ, mã nguồn trích từ lab, lệnh `curl`, ảnh kết quả, phân tích, bài tập và quiz.
- **Hình ảnh** (`public/images/`):
  - `results/<CASE>.png` — 41 thẻ kết quả: request, response và log phía consumer của từng case.
  - `ui/*.png` — ảnh chụp Kafka UI (kafbat), RedisInsight và Swagger UI.
  - `diagrams/*.svg` — 19 sơ đồ khái niệm.
- Trang **/lab** liệt kê toàn bộ case kèm ảnh kết quả và liên kết tới bài học tương ứng.
- Song ngữ đầy đủ: 27 bài tiếng Việt + 27 bản tiếng Anh, chuyển VI/EN ở góc trên.
- Theo dõi tiến độ (localStorage), chế độ sáng/tối.

## Chạy dự án / Getting started

```bash
cd learn-kafka-redis
npm install --no-bin-links   # ổ exFAT không hỗ trợ symlink / exFAT drives have no symlinks
npm run dev                  # http://localhost:3000
npm run build && npm start   # bản production
```

> Các script trong `package.json` gọi trực tiếp `node node_modules/next/dist/bin/next` nên vẫn chạy được khi cài với `--no-bin-links`. Trên ổ đĩa thường (ext4/NTFS/APFS) có thể dùng `npm install` bình thường.

Docker:

```bash
docker compose up -d --build   # http://localhost:3002 (đổi bằng APP_PORT)
```

## Chạy phòng lab đi kèm / Running the lab

```bash
git clone https://github.com/vuvanthanhtb/kafka-redis-lab && cd kafka-redis-lab
docker compose --profile ui up -d   # Kafka :9092, Redis :6380, Kafka UI :8081, RedisInsight :5540
mvn spring-boot:run                 # http://localhost:8080 (JDK 21+); Swagger: /swagger-ui.html
```

Không có JDK 21 thì chạy Maven trong container — xem bài *Tổng quan khóa học & dựng lab*.

## Cấu trúc / Structure

```text
app/                      # App Router: trang chủ, /learn, /learn/<module>/<lesson>, /lab
components/
  Markdown.tsx            # render markdown + highlight + ```quiz; ảnh → <figure> có nhãn loại ảnh
  Quiz.tsx, T.tsx         # quiz trắc nghiệm, văn bản song ngữ <T vi en />
content/<module>/<lesson>.md      # nội dung tiếng Việt
content/<module>/<lesson>.en.md   # (tùy chọn) bản tiếng Anh
lib/course.ts             # cấu trúc khóa học, ánh xạ bài học ↔ case
lib/cases.ts              # danh mục 41 case của lab
public/images/            # results/, ui/, diagrams/
```

## Viết thêm bài / Authoring

Mỗi bài là một file markdown có frontmatter `objectives`. Ảnh chỉ đứng một mình trong đoạn văn được hiển thị thành hình có chú thích (lấy từ `title`, hoặc `alt`); nhãn tự chọn theo thư mục: `results/` → *Kết quả lab*, `ui/` → *Ảnh giao diện*, còn lại → *Sơ đồ*.

````markdown
![Mô tả chi tiết cho alt](/images/results/K08.png "Chú thích hiển thị dưới ảnh")

```quiz
[{"q": "Câu hỏi?", "options": ["A", "B"], "answer": 1, "explain": "Giải thích"}]
```
````

**Song ngữ / Bilingual:** tiếng Việt là bản chính (`<lesson>.md`); mỗi bài có bản tiếng Anh `<lesson>.en.md` cùng cấu trúc (cùng ảnh, cùng số mục, cùng đáp án quiz). Khi sửa bài, sửa bản tiếng Việt trước rồi cập nhật bản tiếng Anh. Nhãn ảnh (*Kết quả lab / Lab result*…) tự đổi theo ngôn ngữ. Ảnh kết quả giữ nguyên log tiếng Việt của lab; bản tiếng Anh giải thích nghĩa các dòng log đó.

## License

© 2026 Vũ Văn Thanh. Phát hành theo giấy phép [MIT](./LICENSE) / Released under the [MIT License](./LICENSE).
