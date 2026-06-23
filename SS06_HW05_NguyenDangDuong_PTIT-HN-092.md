# SS06 - BÀI 5: Thực hành Thiết kế Hệ thống Hướng Sự kiện và Xử lý Đơn hàng (Creative/Advanced)

**Họ và tên:** Nguyễn Đăng Dương  
**Mã sinh viên:** PTIT-HN-092  
**Lớp:** SS06  

---

## 1. Mô tả ý đồ thiết kế quy trình 3 bước

### 1.1. Tổng quan

Bài toán yêu cầu thiết kế hệ thống Event-Driven Architecture cho SpeedyCart sử dụng Message Broker. Tôi thiết kế quy trình 3 bước tương tác với AI theo logic:

```
BƯỚC 1: CHỌN CÔNG NGHỆ
├── Tại sao cần? Phải chọn đúng Broker trước khi thiết kế
├── So sánh Kafka vs RabbitMQ
└── Đầu ra: Quyết định chọn Kafka

BƯỚC 2: PHÂN TÍCH SỰ CỐ
├── Tại sao cần? Production luôn có sự cố, phải chuẩn bị trước
├── What-if: Email Service sập 3 tiếng
├── Idempotency với Redis
└── Đầu ra: Thiết kế giải pháp chống trùng lặp

BƯỚC 3: CODE IMPLEMENTATION (Có thiết kế rồi mới code)
├── Tại sao cần? Code dựa trên thiết kế đã được phê duyệt
├── Kafka Consumer với Redis Idempotency
├── Retry + Dead Letter Queue
└── Đầu ra: Production-ready code
```

### 1.2. Lý do chọn quy trình này

Quy trình 3 bước mô phỏng quy trình thiết kế hệ thống thực tế trong doanh nghiệp:

| Bước | Giai đoạn thực tế | Mục đích |
|------|-------------------|----------|
| Bước 1 | Technology Selection Meeting | Đánh giá và chọn công nghệ dựa trên dữ liệu, không cảm tính |
| Bước 2 | Failure Mode Analysis (FMA) | Phân tích trước các kịch bản sập hệ thống, thiết kế giải pháp phục hồi |
| Bước 3 | Implementation Sprint | Code dựa trên thiết kế đã duyệt, đảm bảo production-readiness |

---

## 2. Nội dung 3 Prompt

### Bước 1: Prompt Tư vấn và Lựa chọn Broker

```
### ROLE ###
Bạn là một Solution Architect chuyên về hệ thống phân tán và Event-Driven Architecture, 
có hơn 12 năm kinh nghiệm thiết kế hệ thống message-driven cho các sàn TMĐT lớn như 
Shopee, Lazada. Bạn đã triển khai cả Apache Kafka và RabbitMQ trong production 
với hàng triệu message/ngày.

### CONTEXT ###
SpeedyCart đang chuyển đổi kiến trúc từ Monolithic sang Event-Driven Microservices. 
Khi đơn hàng hoàn tất (OrderCompleted), hệ thống cần publish một sự kiện 
"OrderCompletedEvent" để kích hoạt các hành động phụ:

1. **Email Service:** Gửi email xác nhận đơn hàng cho khách hàng
2. **Loyalty Service:** Cộng điểm tích lũy thành viên (1% giá trị đơn hàng)
3. **Warehouse Service:** Thông báo cho bộ phận kho đóng gói hàng
4. **Analytics Service:** Ghi nhận dữ liệu bán hàng real-time (tương lai)

Yêu cầu hệ thống:
- Xử lý 10,000 - 50,000 đơn hàng/ngày (peak: 100,000 dịp Flash Sale)
- Message không được mất (cần xác nhận email + tích điểm)
- Các service consumer hoạt động độc lập, không ảnh hưởng lẫn nhau
- Cần khả năng replay sự kiện (ví dụ: Analytics cần xử lý lại dữ liệu quá khứ)
- Đội ngũ dev: 10 người, đa số quen Spring Boot, chưa có kinh nghiệm với Broker

Cấu trúc OrderCompletedEvent:
```json
{
  "eventId": "uuid",
  "orderId": "uuid",
  "customerId": "uuid",
  "customerEmail": "string",
  "customerName": "string",
  "totalAmount": "bigdecimal",
  "loyaltyPoints": "int",
  "items": [...],
  "deliveryAddress": "string",
  "completedAt": "datetime"
}
```

### TASK ###
Hãy đề xuất và so sánh 2 giải pháp Message Broker:

**1. Apache Kafka** - Distributed Streaming Platform
**2. RabbitMQ** - Traditional Message Queue

Lập bảng so sánh chi tiết với các tiêu chí:
- Hiệu năng (Throughput: message/giây)
- Độ trễ (Latency: ms)
- Khả năng mở rộng (Scalability: số node tối đa, cách scale)
- Độ tin cậy (Reliability: cơ chế chống mất message, ACK, durability)
- Khả năng Replay (có thể đọc lại message từ quá khứ không?)
- Message Ordering (có đảm bảo thứ tự không?)
- Khả năng Routing (gửi message đến consumer cụ thể)
- Độ phức tạp vận hành (setup, monitoring, maintenance)
- Hệ sinh thái & Tích hợp (Spring Boot support, ecosystem)
- Chi phí (open-source, cloud-managed options)

Sau bảng so sánh, hãy đưa ra KHUYẾN NGHỊ CỤ THỂ cho SpeedyCart kèm giải thích 
lý do (cân nhắc hiện tại và tương lai mở rộng).

### OUTPUT FORMAT ###
- Bảng so sánh Markdown
- Phần khuyến nghị (2-3 đoạn)
```

### Bước 2: Prompt Phân tích Kịch bản Sập Hệ thống (What-if)

```
### ROLE ###
Bạn là một Site Reliability Engineer (SRE) cao cấp, chuyên về độ tin cậy 
(Reliability) và khả năng phục hồi (Resilience) của các hệ thống phân tán. 
Bạn có kinh nghiệm xử lý các sự cố production nghiêm trọng và thiết kế 
các chiến lược disaster recovery.

### CONTEXT ###
SpeedyCart đã chọn Apache Kafka làm Message Broker cho kiến trúc 
Event-Driven. Hệ thống có:

- **Producer:** OrderService → publish OrderCompletedEvent vào Kafka Topic 
  "order.completed" (3 partitions, replication-factor=3)
- **Consumers:**
  - EmailService (consumer group: "email-group")
  - LoyaltyService (consumer group: "loyalty-group")  
  - WarehouseService (consumer group: "warehouse-group")

- **Kafka Cluster:** 3 Broker nodes trên AWS EC2
- **Retention:** 7 ngày (168 giờ)
- **ACK setting:** acks=all (đảm bảo message được ghi vào tất cả replica)

### TASK ###
Phân tích kịch bản sự cố sau:

**"Vào lúc 2:00 AM, Email Service (consumer group 'email-group') bất ngờ bị sập 
do lỗi phần cứng máy chủ. Service không thể khởi động lại trong 3 tiếng 
(đến 5:00 AM mới được ops team sửa xong). Trong 3 tiếng đó, có 1,200 đơn hàng 
mới được tạo."**

Hãy trả lời chi tiết các câu hỏi:

**A. Message có bị mất không?**
- Giải thích cơ chế Kafka Consumer Group và offset management
- Consumer Group "email-group" chưa kịp commit offset thì sao?
- Với retention 7 ngày và acks=all, message có an toàn không?
- Email Service khởi động lại lúc 5:00 AM sẽ xử lý như thế nào?

**B. Idempotency - Chống gửi trùng email:**
- Nếu Email Service đã gửi email nhưng chưa kịp commit offset trước khi crash 
  → khi khởi động lại, nó sẽ đọc lại message → GỬI TRÙNG EMAIL
- Thiết kế giải pháp Idempotency sử dụng Redis:
  - Idempotency Key là gì? (eventId)
  - Redis data structure: String với TTL
  - Luồng xử lý: Check Redis → Process → Mark Processed
  - Cần xử lý race condition giữa check và mark không?
  - Redis SETNX (SET if Not eXists) để đảm bảo atomic
  - TTL nên đặt bao lâu? (bằng Kafka retention: 7 ngày)
  - Nếu Redis bị sập thì sao?

**C. Các câu hỏi mở rộng:**
- Loyalty Service và Warehouse Service có bị ảnh hưởng không?
- Làm sao để monitoring phát hiện Email Service bị sập?
- Nếu cần gửi lại email đã gửi (vd: email bị sai nội dung, cần gửi lại 
  bản chỉnh sửa), làm thế nào?

### OUTPUT FORMAT ###
Trả lời từng câu hỏi A, B, C với cấu trúc rõ ràng. Sơ đồ luồng xử lý 
idempotency mô tả bằng text diagram.
```

### Bước 3: Prompt Sinh mã nguồn CoT (Code Generation with Chain-of-Thought)

```
### ROLE ###
Bạn là một Senior Java Developer chuyên về Apache Kafka và Spring Boot, 
với hơn 8 năm kinh nghiệm xây dựng các Kafka Consumer production-ready 
cho hệ thống tài chính - nơi mỗi message đều quan trọng và không được 
phép thất bại. Bạn là chuyên gia về các pattern: Idempotent Consumer, 
Retry with Backoff, Dead Letter Queue.

### CONTEXT ###
SpeedyCart cần triển khai OrderEventListener - một Kafka Consumer lắng nghe 
sự kiện "OrderCompletedEvent" từ topic "order.completed" và gọi Email Service 
để gửi email xác nhận cho khách hàng.

Yêu cầu kỹ thuật:
1. Sử dụng @KafkaListener annotation của Spring Kafka
2. Tích hợp Redis để kiểm tra Idempotency (chống gửi trùng email)
3. Nếu gặp lỗi kết nối Mail Server → Retry với Exponential Backoff
4. Sau 3 lần retry thất bại → chuyển message vào Dead Letter Queue (DLQ)
5. Logging đầy đủ với @Slf4j
6. Sử dụng RedisTemplate với SETNX để đảm bảo atomic operation

### TASK ###
Hãy áp dụng Chain-of-Thought (suy nghĩ từng bước) để thiết kế và viết code:

**Bước 1: Phân tích luồng xử lý (dạng text diagram)**
Vẽ luồng xử lý của Consumer từ khi nhận message đến khi hoàn tất hoặc 
chuyển vào DLQ.

**Bước 2: Thiết kế Idempotency Mechanism**
- Key format trong Redis
- Atomic operation sử dụng SETNX
- TTL strategy
- Fallback nếu Redis không khả dụng

**Bước 3: Thiết kế Retry & DLQ Strategy**
- Khi nào retry? (Mail server connection error, timeout)
- Khi nào KHÔNG retry? (Invalid email, business validation error)
- Cấu hình DLQ topic
- Cấu hình RetryTemplate với Exponential Backoff

**Bước 4: Viết Code Implementation**
Tạo các class Java Spring Boot sau:

1. `OrderEventListener.java` - Kafka Consumer chính
   - @KafkaListener với cấu hình topic, groupId
   - Xử lý idempotency check trước khi gọi EmailService
   - Xử lý retry với RetryTemplate
   - Gửi message thất bại vào DLQ

2. `IdempotencyService.java` - Service kiểm tra idempotency với Redis
   - Phương thức: boolean isAlreadyProcessed(String eventId)
   - Phương thức: void markAsProcessed(String eventId)
   - Sử dụng Redis SETNX (SET if Not eXists)
   - TTL = 7 ngày (bằng Kafka retention)

3. `KafkaConsumerConfig.java` - Cấu hình Kafka Consumer
   - Cấu hình ErrorHandler
   - Cấu hình RetryTemplate với Exponential Backoff
   - Cấu hình DeadLetterPublishingRecoverer

4. Các Exception class tùy chỉnh:
   - EmailServiceException (retryable)
   - InvalidOrderEventException (non-retryable)

5. `application.yml` - Toàn bộ cấu hình Kafka và Redis

### CONSTRAINTS ###
- Sử dụng JDK 17+, Spring Boot 3.x, Spring Kafka 3.x
- Code phải biên dịch được
- Mỗi class/phương thức phải có JavaDoc
- Log message phải chứa eventId và orderId
- Xử lý cả trường hợp Redis không khả dụng (fail-open: vẫn xử lý nhưng log WARN)
- DLQ consumer phải được cấu hình (có thể là 1 @KafkaListener khác)

### OUTPUT FORMAT ###
Trả về:
1. Phân tích luồng xử lý (Bước 1)
2. Thiết kế Idempotency (Bước 2)  
3. Thiết kế Retry/DLQ (Bước 3)
4. Code Implementation (Bước 4) với đầy đủ 5 file Java + 1 file YAML
```

---

## 3. Minh chứng thực tế - AI Response

---

## BƯỚC 1: Tư vấn và Lựa chọn Broker

### Bảng so sánh Apache Kafka vs RabbitMQ

| Tiêu chí | Apache Kafka | RabbitMQ |
|----------|-------------|----------|
| **Loại** | Distributed Streaming Platform + Message Queue | Traditional Message Broker (AMQP 0-9-1) |
| **Throughput** | **Cực cao:** 1,000,000+ msg/s trên cluster 3 node (message nhỏ). Sử dụng sequential disk I/O với zero-copy. | **Trung bình-cao:** ~50,000-100,000 msg/s trên 1 node. Phù hợp cho throughput vừa phải. |
| **Độ trễ (p99)** | 5-15ms (với batch size nhỏ). Có thể tăng nếu dùng batch lớn. | <1ms (sub-millisecond). RabbitMQ được tối ưu cho low-latency. |
| **Khả năng mở rộng** | **Rất cao:** Scale ngang bằng cách thêm broker + partition. Có thể lên đến hàng trăm broker. Mỗi partition được phân bố trên các broker khác nhau. | **Trung bình:** Hỗ trợ clustering nhưng không linh hoạt như Kafka. Queue thường nằm trên 1 node (có mirroring nhưng tốn kém). |
| **Độ tin cậy** | **Rất cao:** acks=all + replication factor 3 → message được ghi vào tất cả replica. ISR (In-Sync Replicas) đảm bảo consistency. | **Cao:** Persistent message + publisher confirm + consumer ACK. Mirroring queue có độ trễ. |
| **Khả năng Replay** | **CÓ:** Message được lưu trên disk với retention configurable (7 ngày, 30 ngày, forever). Consumer có thể reset offset về bất kỳ thời điểm nào. | **KHÔNG có native:** Message bị xóa sau khi consumer ACK. Muốn replay phải dùng pattern khác (như publish lại từ database). |
| **Message Ordering** | **Có (trong 1 partition):** Với cùng 1 key (orderId) → luôn vào cùng 1 partition → đảm bảo thứ tự tuyệt đối. | **Có (trong 1 queue):** Message trong cùng 1 queue được xử lý theo FIFO. Nhưng khi có multiple consumers cạnh tranh → có thể bị đảo thứ tự. |
| **Routing** | **Đơn giản:** Dựa trên topic + partition key. Không có routing phức tạp. | **Rất linh hoạt:** Exchange types (direct, topic, fanout, headers) + Binding key + Routing key. Có thể route message đến queue cụ thể với điều kiện phức tạp. |
| **Độ phức tạp vận hành** | **CAO:** Cần ZooKeeper (đến Kafka 3.3) hoặc KRaft. Cần hiểu về partition, replication, ISR. Monitoring phức tạp hơn. Cần dedicated Ops team. | **TRUNG BÌNH:** Dễ cài đặt và cấu hình hơn. Management UI có sẵn. Phù hợp với team nhỏ. |
| **Hệ sinh thái** | Kafka Streams, Kafka Connect, KSQL, Schema Registry, hàng trăm connector. Tích hợp sâu với Big Data ecosystem (Spark, Flink). | Nhiều client library cho các ngôn ngữ. Plugin system cho authentication, monitoring. Ecosystem nhỏ hơn Kafka. |
| **Spring Boot Support** | Rất tốt: spring-kafka, @KafkaListener, KafkaTemplate, auto-configuration. | Rất tốt: spring-amqp, @RabbitListener, RabbitTemplate, auto-configuration. |
| **Cloud Managed** | Confluent Cloud, AWS MSK, Aiven, Redpanda. | CloudAMQP, AWS MQ (AmazonMQ), Google Cloud Pub/Sub. |
| **Chi phí** | **Cao:** Cần ít nhất 3 broker + 3 ZooKeeper node cho production. Storage lớn do retention dài. | **Trung bình:** Có thể chạy 1-2 node cho production nhỏ. Storage thấp hơn (message bị xóa sau consume). |
| **Consumer Model** | **Pull-based:** Consumer tự pull message theo tốc độ của mình (hỗ trợ backpressure tự nhiên). | **Push-based:** Broker push message đến consumer (có thể gây quá tải nếu consumer chậm). Có credit-based flow control. |
| **Message Priority** | Không hỗ trợ native (có thể implement bằng multiple topics). | Hỗ trợ message priority (0-255). |

### Khuyến nghị cho SpeedyCart

**KHUYẾN NGHỊ: Chọn Apache Kafka**

Dựa trên phân tích, tôi khuyến nghị SpeedyCart chọn **Apache Kafka** vì những lý do sau:

1. **Khả năng Replay là YẾU TỐ QUYẾT ĐỊNH:**
   - SpeedyCart có nhu cầu Analytics real-time và replay sự kiện trong tương lai. Kafka với retention 7 ngày cho phép Analytics Service đọc lại toàn bộ lịch sử đơn hàng mà không cần query database gốc.
   - RabbitMQ không hỗ trợ replay - một khi message đã được consumer ACK, nó bị xóa vĩnh viễn. Đây là deal-breaker.

2. **Throughput tương lai:**
   - Hiện tại 50,000-100,000 đơn/ngày (khoảng 1-2 msg/s), nhưng SpeedyCart đang phát triển nhanh. Kafka có thể handle 1,000,000+ msg/s mà không cần thay đổi kiến trúc.
   - Với RabbitMQ, nếu throughput tăng 100 lần, sẽ cần tái thiết kế hệ thống.

3. **Hệ sinh thái cho TMĐT:**
   - Kafka Connect giúp dễ dàng tích hợp với Data Warehouse (BigQuery, Redshift) cho Analytics
   - Schema Registry đảm bảo event schema được quản lý chặt chẽ, tránh breaking changes
   - Kafka Streams cho phép xử lý real-time (ví dụ: phát hiện gian lận đơn hàng)

4. **Consumer Group Isolation đã được chứng minh:**
   - Mỗi service (Email, Loyalty, Warehouse) là 1 consumer group độc lập
   - Nếu Email Service sập, Loyalty và Warehouse vẫn hoạt động bình thường
   - Mỗi group tự quản lý offset riêng

**Tuy nhiên, cần lưu ý:**
- Kafka có độ phức tạp vận hành cao. Nếu team 10 người chưa có kinh nghiệm, cân nhắc dùng **Confluent Cloud** (managed Kafka) để giảm gánh nặng ops.
- Nếu ngân sách hạn chế và chỉ cần message queue đơn thuần (không replay, không analytics), RabbitMQ vẫn là lựa chọn tốt.

---

## BƯỚC 2: Phân tích Kịch bản Sập Hệ thống (What-if Scenario)

### A. Message có bị mất không?

**CÂU TRẢ LỜI: KHÔNG, message không bị mất.**

Giải thích chi tiết:

```
Timeline sự cố:
──────────────────────────────────────────────────────────────────────
02:00  Email Service CRASH
       ├── Kafka Broker vẫn hoạt động bình thường (3 node, replication=3)
       ├── Producer (OrderService) vẫn publish message vào topic
       │   với acks=all → message được ghi vào tất cả 3 replica
       ├── Consumer Group "email-group": Email Service biến mất
       │   → Kafka phát hiện qua heartbeat timeout (session.timeout.ms=30s)
       │   → Trigger REBALANCE: partition được reassign... 
       │   → nhưng không có consumer nào còn sống trong group!
       │   → Offset của "email-group" DỪNG tại vị trí cuối cùng đã commit
       │
       │   [1,200 messages mới được publish vào topic]
       │   [Tất cả được lưu trên disk của 3 broker với replication=3]
       │
02:00─05:00  Loyalty Service và Warehouse Service VẪN HOẠT ĐỘNG BÌNH THƯỜNG
             (vì chúng thuộc consumer group KHÁC)
05:00  Email Service KHỞI ĐỘNG LẠI
       ├── Consumer join lại "email-group"
       ├── Kafka gán partition cho consumer này
       ├── Consumer hỏi: "Tôi đã xử lý đến offset nào rồi?"
       ├── Kafka trả lời: offset=15,000 (commit cuối cùng trước crash)
       ├── Consumer bắt đầu đọc từ offset 15,001
       └── 1,200 messages chưa xử lý được consume hết trong vài phút
```

**Cơ chế bảo vệ:**

| Cơ chế | Mô tả | Tác dụng |
|--------|-------|----------|
| **acks=all** | Producer đợi tất cả ISR (In-Sync Replicas) confirm trước khi coi là thành công | Message được ghi vào tất cả replica, không bị mất ngay cả khi 1 broker chết |
| **replication-factor=3** | Mỗi partition có 3 bản sao trên 3 broker khác nhau | Chịu được 2 broker chết đồng thời |
| **retention=7 ngày** | Message được giữ trên disk 168 giờ kể từ khi publish | Consumer có 7 ngày để xử lý message trước khi nó bị xóa |
| **Consumer Group Offset** | Offset được lưu trong Kafka internal topic `__consumer_offsets` | Khi consumer khởi động lại, nó biết chính xác vị trí cần tiếp tục |
| **enable.auto.commit=false** | Consumer tự quyết định khi nào commit offset (sau khi xử lý thành công) | Tránh commit offset khi xử lý chưa hoàn tất |

### B. Idempotency - Chống gửi trùng email với Redis

**Vấn đề:** Email Service có thể gửi email thành công nhưng crash TRƯỚC KHI commit offset. Khi khởi động lại, nó đọc lại message đó → GỬI TRÙNG EMAIL.

**Giải pháp: Idempotency Key Store với Redis**

```
                      LUỒNG XỬ LÝ IDEMPOTENCY
                      
┌──────────────────────────────────────────────────────────────────┐
│                                                                   │
│  Kafka Message (eventId = "evt-abc123")                          │
│       │                                                           │
│       ▼                                                           │
│  ┌─────────────────────┐                                          │
│  │ BƯỚC 1: CHECK REDIS │  SETNX key "idempotent:evt-abc123"      │
│  │ (Atomic SETNX)      │  value "PROCESSING" TTL 7 days           │
│  └──────┬──────────────┘                                          │
│         │                                                         │
│    ┌────┴────┐                                                    │
│    │ SETNX?  │                                                    │
│    └────┬────┘                                                    │
│         │                                                         │
│   ┌─────┴──────┐                                                  │
│   │            │                                                  │
│  TRUE        FALSE                                                │
│ (chưa xử lý) (đã xử lý)                                           │
│   │            │                                                  │
│   ▼            ▼                                                  │
│ ┌──────────┐ ┌──────────────────────┐                             │
│ │ BƯỚC 2:  │ │ SKIP - Log "Already  │                             │
│ │ GỬI EMAIL│ │ processed eventId"    │                             │
│ └────┬─────┘ └──────────────────────┘                             │
│      │                                                            │
│  ┌───┴───┐                                                        │
│  │ Gửi   │                                                        │
│  └───┬───┘                                                        │
│      │                                                            │
│  ┌───┴───────┐                                                    │
│  │ Thành công│                                                    │
│  └───┬───────┘                                                    │
│      │                                                            │
│      ▼                                                            │
│ ┌────────────────────┐                                            │
│ │ BƯỚC 3: MARK DONE  │  SET key "idempotent:evt-abc123"          │
│ │ (Update Redis)     │  value "PROCESSED" (giữ nguyên TTL)       │
│ └────────┬───────────┘                                            │
│          │                                                        │
│          ▼                                                        │
│ ┌────────────────────┐                                            │
│ │ BƯỚC 4: COMMIT     │  Kafka consumer commit offset              │
│ │ OFFSET             │                                            │
│ └────────────────────┘                                            │
│                                                                   │
└──────────────────────────────────────────────────────────────────┘
```

**Redis Data Structure Design:**

```
Key Format:     idempotent:order:completed:{eventId}
                  ↑         ↑       ↑        ↑
                  prefix    domain  event    UUID
                  
Value:          "PROCESSING" (đang xử lý) hoặc "PROCESSED" (đã xong)

TTL:            7 ngày (604,800 giây) = Kafka retention
                Sau 7 ngày, Kafka cũng xóa message → không cần Redis key nữa

Operation:      SETNX (SET if Not eXists) - ATOMIC
                Tránh race condition giữa check và set
```

**Tại sao dùng SETNX thay vì GET → SET?**

```
KHÔNG DÙNG CÁCH NÀY (Race Condition):
  Thread-1: GET key → null (chưa có)     Thread-2: GET key → null
  Thread-1: GỬI EMAIL                     Thread-2: GỬI EMAIL (TRÙNG!)
  Thread-1: SET key = "PROCESSED"         Thread-2: SET key = "PROCESSED"
  
→ Email bị gửi 2 lần! ❌

DÙNG SETNX (Atomic):
  Thread-1: SETNX key "PROCESSING" → OK (true)
  Thread-2: SETNX key "PROCESSING" → FAIL (false, key đã tồn tại)
  Thread-1: GỬI EMAIL
  Thread-2: SKIP - Already processed
  
→ Email chỉ gửi 1 lần! ✅
```

**Xử lý Redis sập:**

```
IF Redis không khả dụng:
  → FAIL-OPEN strategy: VẪN xử lý email nhưng LOG WARN
  → Rủi ro: có thể gửi trùng email (chấp nhận được - email trùng vẫn tốt hơn bỏ sót email)
  → Khi Redis khôi phục: không có vấn đề gì, key mới sẽ được tạo
```

### C. Các câu hỏi mở rộng

**Q: Loyalty Service và Warehouse Service có bị ảnh hưởng không?**
A: KHÔNG. Mỗi service thuộc 1 consumer group riêng biệt. Email Service sập chỉ ảnh hưởng đến "email-group". Loyalty ("loyalty-group") và Warehouse ("warehouse-group") tiếp tục consume bình thường.

**Q: Làm sao monitoring phát hiện Email Service bị sập?**
A: 3 cơ chế giám sát:
1. **Consumer Lag:** Nếu lag của "email-group" tăng liên tục vượt ngưỡng (ví dụ > 100 messages) → Alert
2. **Health Check:** Spring Actuator `/health` trả về DOWN
3. **Heartbeat:** Kafka Coordinator không nhận được heartbeat trong `session.timeout.ms` (30s) → Log warning

**Q: Nếu cần gửi lại email (vd: sai nội dung)?**
A: Cần clear Redis key `DEL idempotent:order:completed:{eventId}` trước khi cho phép consumer xử lý lại message đó. KHÔNG nên reset offset vì sẽ gửi lại TẤT CẢ email, bao gồm cả những email đã đúng.

---

## BƯỚC 3: Code Implementation (Chain-of-Thought)

### Bước 1: Phân tích luồng xử lý

```
┌─────────────────────────────────────────────────────────────────────┐
│                    KAFKA CONSUMER FLOW                              │
│                                                                     │
│  Kafka Topic: order.completed (3 partitions)                        │
│       │                                                             │
│       ▼                                                             │
│  @KafkaListener("email-group")                                      │
│       │                                                             │
│       ▼                                                             │
│  ┌──────────────────────┐                                           │
│  │ 1. Nhận message     │  Deserialize OrderCompletedEvent           │
│  └──────┬───────────────┘                                           │
│         │                                                           │
│         ▼                                                           │
│  ┌──────────────────────┐     ┌──────────────────────┐              │
│  │ 2. Validate Event    │────▶│ Invalid → Log ERROR  │              │
│  └──────┬───────────────┘     │ + gửi vào DLQ        │              │
│         │ (valid)             └──────────────────────┘              │
│         ▼                                                           │
│  ┌──────────────────────┐     ┌──────────────────────┐              │
│  │ 3. Idempotency Check │────▶│ Already Processed    │              │
│  │ (Redis SETNX)        │     │ → Log INFO + ACK     │              │
│  └──────┬───────────────┘     └──────────────────────┘              │
│         │ (chưa xử lý)                                              │
│         ▼                                                           │
│  ┌──────────────────────┐                                           │
│  │ 4. Gửi Email         │──▶ Thành công → Mark Processed → ACK     │
│  └──────┬───────────────┘                                           │
│         │ (lỗi)                                                     │
│         ▼                                                           │
│  ┌──────────────────────┐                                           │
│  │ 5. Retry?            │──▶ Retryable Error + Attempt < 3         │
│  └──────┬───────────────┘    → Retry với Backoff                    │
│         │                                                           │
│    ┌────┴────┐                                                      │
│    │         │                                                      │
│  Retryable  Non-Retryable                                           │
│  + <3 lần   hoặc >=3 lần                                            │
│    │            │                                                   │
│    ▼            ▼                                                   │
│  Retry      ┌──────────────────────┐                                │
│  (Backoff)  │ 6. Gửi vào DLQ      │                                │
│             │ (Manual commit)     │                                │
│             └──────────────────────┘                                │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

### Bước 2 + 3: Thiết kế Idempotency & Retry

Đã phân tích chi tiết ở trên.

### Bước 4: Code Implementation

#### File: `application.yml`

```yaml
spring:
  kafka:
    bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS:kafka-1.speedycart.internal:9092,kafka-2.speedycart.internal:9092,kafka-3.speedycart.internal:9092}
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
      acks: all
      retries: 3
      compression-type: snappy
    consumer:
      group-id: email-service-group
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      properties:
        spring.json.trusted.packages: "com.speedycart.event.*"
        spring.json.type.mapping: "OrderCompletedEvent:com.speedycart.event.OrderCompletedEvent"
      enable-auto-commit: false
      auto-offset-reset: earliest
      max-poll-records: 50
      fetch-min-size: 1024
      fetch-max-wait: 500
    listener:
      ack-mode: manual
      concurrency: 3
    template:
      default-topic: order.completed

  data:
    redis:
      host: ${REDIS_HOST:redis.speedycart.internal}
      port: ${REDIS_PORT:6379}
      password: ${REDIS_PASSWORD:}
      timeout: 2000ms
      lettuce:
        pool:
          max-active: 20
          max-idle: 10
          min-idle: 5

speedycart:
  kafka:
    topics:
      order-completed: order.completed
      order-completed-dlq: order.completed.dlq
    consumer:
      email:
        group-id: email-service-group
        concurrency: 3
    retry:
      max-attempts: 3
      initial-interval: 1000
      multiplier: 2.0
      max-interval: 10000
  idempotency:
    redis:
      key-prefix: "idempotent:order:completed:"
      ttl-days: 7
    fail-open: true
  email:
    max-retry: 3
```

#### File: `KafkaConsumerConfig.java`

```java
package com.speedycart.consumer.config;

import com.speedycart.event.OrderCompletedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.util.backoff.ExponentialBackOff;

import java.util.HashMap;
import java.util.Map;

/**
 * Cấu hình Kafka Consumer cho Email Service.
 * <p>
 * Bao gồm:
 * <ul>
 *   <li>ConsumerFactory với JSON deserialization cho OrderCompletedEvent</li>
 *   <li>ErrorHandler với Exponential Backoff và Dead Letter Queue</li>
 *   <li>Manual ACK mode để kiểm soát offset commit</li>
 * </ul>
 * </p>
 *
 * @author SpeedyCart Engineering Team
 */
@Configuration
@RequiredArgsConstructor
@Slf4j
public class KafkaConsumerConfig {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${speedycart.kafka.consumer.email.group-id}")
    private String groupId;

    @Value("${speedycart.kafka.topics.order-completed-dlq}")
    private String dlqTopic;

    @Value("${speedycart.kafka.retry.max-attempts:3}")
    private int maxRetryAttempts;

    @Value("${speedycart.kafka.retry.initial-interval:1000}")
    private long initialInterval;

    @Value("${speedycart.kafka.retry.multiplier:2.0}")
    private double multiplier;

    @Value("${speedycart.kafka.retry.max-interval:10000}")
    private long maxInterval;

    /**
     * ConsumerFactory cho OrderCompletedEvent.
     * <p>
     * Sử dụng ErrorHandlingDeserializer để bắt lỗi deserialization
     * (ví dụ: message format sai, JSON không hợp lệ) và chuyển vào DLQ
     * thay vì làm crash toàn bộ consumer.
     * </p>
     *
     * @return ConsumerFactory<String, OrderCompletedEvent>
     */
    @Bean
    public ConsumerFactory<String, OrderCompletedEvent> consumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 50);

        // Deserializer
        JsonDeserializer<OrderCompletedEvent> jsonDeserializer =
                new JsonDeserializer<>(OrderCompletedEvent.class);
        jsonDeserializer.addTrustedPackages("com.speedycart.event.*");
        jsonDeserializer.setUseTypeHeaders(false);

        return new DefaultKafkaConsumerFactory<>(
                props,
                new StringDeserializer(),
                new ErrorHandlingDeserializer<>(jsonDeserializer)
        );
    }

    /**
     * ConcurrentKafkaListenerContainerFactory với Manual ACK và ErrorHandler.
     *
     * @return ConcurrentKafkaListenerContainerFactory
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderCompletedEvent>
    kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, OrderCompletedEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        factory.setConcurrency(3); // Bằng số partition

        // Manual ACK: Consumer tự quyết định khi nào commit offset
        factory.getContainerProperties().setAckMode(
                org.springframework.kafka.listener.ContainerProperties.AckMode.MANUAL);

        // Error Handler với DLQ
        factory.setCommonErrorHandler(commonErrorHandler());

        return factory;
    }

    /**
     * CommonErrorHandler với Exponential Backoff và Dead Letter Queue.
     * <p>
     * <b>Chiến lược xử lý lỗi:</b>
     * <ol>
     *   <li>Retry với Exponential Backoff: 1s → 2s → 4s → ... (tối đa maxRetryAttempts lần)</li>
     *   <li>Nếu vẫn thất bại sau maxRetryAttempts lần → gửi message vào DLQ</li>
     *   <li>Lỗi deserialization → gửi thẳng vào DLQ (không retry)</li>
     * </ol>
     * </p>
     *
     * @return CommonErrorHandler đã cấu hình
     */
    @Bean
    public CommonErrorHandler commonErrorHandler() {
        // DeadLetterPublishingRecoverer: Gửi message thất bại vào DLQ
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                kafkaTemplate,
                (consumerRecord, exception) -> {
                    // DLQ topic: order.completed.dlq
                    // Có thể thêm header để biết lý do vào DLQ
                    log.error("Sending message to DLQ: topic={}, partition={}, offset={}, error={}",
                            consumerRecord.topic(), consumerRecord.partition(),
                            consumerRecord.offset(), exception.getMessage());
                    return new TopicPartition(dlqTopic, consumerRecord.partition());
                }
        );

        // Exponential Backoff
        ExponentialBackOff backOff = new ExponentialBackOff(initialInterval, multiplier);
        backOff.setMaxInterval(maxInterval);
        backOff.setMaxElapsedTime(maxInterval * maxRetryAttempts);

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, backOff);

        // KHÔNG retry với lỗi deserialization
        errorHandler.addNotRetryableExceptions(
                org.springframework.kafka.support.serializer.DeserializationException.class);

        // KHÔNG retry với lỗi validation (InvalidOrderEventException)
        errorHandler.addNotRetryableExceptions(
                com.speedycart.consumer.exception.InvalidOrderEventException.class);

        return errorHandler;
    }
}
```

#### File: `IdempotencyService.java`

```java
package com.speedycart.consumer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

/**
 * Service kiểm tra Idempotency sử dụng Redis.
 * <p>
 * Đảm bảo mỗi event chỉ được xử lý MỘT LẦN duy nhất thông qua cơ chế
 * Redis SETNX (SET if Not eXists). Đây là atomic operation giúp tránh
 * race condition trong môi trường concurrent.
 * </p>
 *
 * <p><b>Fail-Open Strategy:</b> Nếu Redis không khả dụng, service vẫn
 * trả về false (chưa xử lý) để đảm bảo email được gửi (tốt hơn bỏ sót).
 * Có thể dẫn đến gửi trùng email nhưng đây là trade-off chấp nhận được.</p>
 *
 * <p><b>Key Format:</b> {@code idempotent:order:completed:{eventId}}</p>
 * <p><b>TTL:</b> 7 ngày (bằng Kafka retention), sau đó tự động hết hạn.</p>
 *
 * @author SpeedyCart Engineering Team
 * @version 1.0
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class IdempotencyService {

    private final RedisTemplate<String, String> redisTemplate;

    @Value("${speedycart.idempotency.redis.key-prefix:idempotent:order:completed:}")
    private String keyPrefix;

    @Value("${speedycart.idempotency.redis.ttl-days:7}")
    private int ttlDays;

    @Value("${speedycart.idempotency.fail-open:true}")
    private boolean failOpen;

    private static final String VALUE_PROCESSING = "PROCESSING";
    private static final String VALUE_PROCESSED = "PROCESSED";

    /**
     * Kiểm tra xem event đã được xử lý chưa và đánh dấu là đang xử lý.
     * <p>
     * Sử dụng Redis SETNX (SET if Not eXists) để đảm bảo tính atomic:
     * nếu key chưa tồn tại → tạo key + trả về false (chưa xử lý)
     * nếu key đã tồn tại → trả về true (đã/đang xử lý)
     * </p>
     * <p>
     * <b>Tại sao dùng SETNX thay vì GET + SET?</b>
     * Trong môi trường concurrent, giữa GET và SET có thể có thread khác
     * chen vào. SETNX là atomic → không có race condition.
     * </p>
     *
     * @param eventId ID của event cần kiểm tra
     * @return true nếu event đã/đang được xử lý, false nếu đây là lần đầu tiên
     */
    public boolean isAlreadyProcessed(String eventId) {
        String key = buildKey(eventId);

        try {
            // Sử dụng SETNX qua RedisTemplate
            Boolean success = redisTemplate.opsForValue()
                    .setIfAbsent(key, VALUE_PROCESSING, Duration.ofDays(ttlDays));

            if (Boolean.TRUE.equals(success)) {
                // Key chưa tồn tại → event CHƯA được xử lý
                log.debug("Idempotency check: eventId={} → NOT processed (first time)", eventId);
                return false;
            } else {
                // Key đã tồn tại → event ĐÃ/ĐANG được xử lý
                String existingValue = redisTemplate.opsForValue().get(key);
                log.info("Idempotency check: eventId={} → ALREADY processed (status={})",
                        eventId, existingValue);
                return true;
            }
        } catch (DataAccessException e) {
            // FAIL-OPEN: Nếu Redis không khả dụng, vẫn cho phép xử lý
            log.warn("Redis unavailable for idempotency check: eventId={}, error={}. "
                    + "Fail-open: allowing processing (may cause duplicate email)",
                    eventId, e.getMessage());
            return !failOpen; // failOpen=true → return false (cho phép xử lý)
        }
    }

    /**
     * Đánh dấu event đã được xử lý thành công.
     * <p>
     * Cập nhật value từ "PROCESSING" thành "PROCESSED" và giữ nguyên TTL.
     * </p>
     *
     * @param eventId ID của event
     */
    public void markAsProcessed(String eventId) {
        String key = buildKey(eventId);

        try {
            // Giữ nguyên TTL hiện tại của key
            Long remainingTtl = redisTemplate.getExpire(key);
            if (remainingTtl != null && remainingTtl > 0) {
                redisTemplate.opsForValue().set(key, VALUE_PROCESSED, Duration.ofSeconds(remainingTtl));
            } else {
                // Nếu không đọc được TTL (key đã hết hạn), set mới với TTL mặc định
                redisTemplate.opsForValue().set(key, VALUE_PROCESSED, Duration.ofDays(ttlDays));
            }
            log.debug("Marked event as PROCESSED: eventId={}", eventId);
        } catch (DataAccessException e) {
            // Không throw exception - việc đánh dấu thất bại không ảnh hưởng đến flow chính
            log.warn("Failed to mark event as PROCESSED in Redis: eventId={}, error={}",
                    eventId, e.getMessage());
        }
    }

    /**
     * Xóa idempotency key (dùng khi cần gửi lại email).
     * <p>
     * <b>Chỉ sử dụng trong trường hợp đặc biệt</b> (vd: email bị sai nội dung,
     * cần gửi lại bản chỉnh sửa). Việc xóa key sẽ cho phép event được xử lý lại.
     * </p>
     *
     * @param eventId ID của event cần reset
     */
    public void resetEvent(String eventId) {
        String key = buildKey(eventId);
        try {
            Boolean deleted = redisTemplate.delete(key);
            log.warn("Idempotency key reset: eventId={}, deleted={}", eventId, deleted);
        } catch (DataAccessException e) {
            log.error("Failed to reset idempotency key: eventId={}, error={}",
                    eventId, e.getMessage());
            throw new RuntimeException("Failed to reset idempotency key for event: " + eventId, e);
        }
    }

    // ==================== Private Helpers ====================

    /**
     * Tạo Redis key cho idempotency check.
     *
     * @param eventId UUID của event
     * @return Redis key: "idempotent:order:completed:{eventId}"
     */
    private String buildKey(String eventId) {
        return keyPrefix + eventId;
    }
}
```

#### File: `OrderEventListener.java`

```java
package com.speedycart.consumer.listener;

import com.speedycart.consumer.exception.EmailServiceException;
import com.speedycart.consumer.exception.InvalidOrderEventException;
import com.speedycart.consumer.service.IdempotencyService;
import com.speedycart.event.OrderCompletedEvent;
import com.speedycart.service.EmailService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.util.UUID;

/**
 * Kafka Consumer lắng nghe sự kiện "OrderCompletedEvent" và gửi email xác nhận.
 * <p>
 * Luồng xử lý:
 * <ol>
 *   <li><b>Validate Event:</b> Kiểm tra dữ liệu bắt buộc (email, orderId...)</li>
 *   <li><b>Idempotency Check:</b> Kiểm tra Redis xem event đã được xử lý chưa</li>
 *   <li><b>Send Email:</b> Gọi EmailService để gửi email xác nhận</li>
 *   <li><b>Mark Processed:</b> Cập nhật Redis key thành "PROCESSED"</li>
 *   <li><b>Commit Offset:</b> Xác nhận đã xử lý xong với Kafka</li>
 * </ol>
 * </p>
 *
 * <p><b>Retry Strategy:</b> Được xử lý bởi {@link org.springframework.kafka.listener.DefaultErrorHandler}
 * trong KafkaConsumerConfig. Retryable error (EmailServiceException) sẽ được retry
 * với Exponential Backoff. Sau 3 lần thất bại → gửi vào DLQ.</p>
 *
 * @author SpeedyCart Engineering Team
 * @version 1.0
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class OrderEventListener {

    private final EmailService emailService;
    private final IdempotencyService idempotencyService;

    @Value("${speedycart.email.max-retry:3}")
    private int maxEmailRetry;

    /**
     * Lắng nghe topic "order.completed" và gửi email xác nhận.
     * <p>
     * Sử dụng MANUAL acknowledgment để kiểm soát thời điểm commit offset:
     * chỉ commit sau khi email đã được gửi thành công và đánh dấu processed.
     * </p>
     *
     * @param event          OrderCompletedEvent đã deserialize
     * @param consumerRecord Kafka ConsumerRecord (chứa metadata)
     * @param acknowledgment Acknowledgment để manual commit
     */
    @KafkaListener(
            topics = "${speedycart.kafka.topics.order-completed}",
            groupId = "${speedycart.kafka.consumer.email.group-id}",
            concurrency = "${speedycart.kafka.consumer.email.concurrency}"
    )
    public void onOrderCompleted(
            @Payload OrderCompletedEvent event,
            ConsumerRecord<String, OrderCompletedEvent> consumerRecord,
            Acknowledgment acknowledgment) {

        String eventId = event.getEventId() != null
                ? event.getEventId().toString()
                : UUID.randomUUID().toString();
        UUID orderId = event.getOrderId();

        log.info("Received OrderCompletedEvent: eventId={}, orderId={}, customerId={}, "
                + "partition={}, offset={}",
                eventId, orderId, event.getCustomerId(),
                consumerRecord.partition(), consumerRecord.offset());

        try {
            // ─── Bước 1: Validate Event ───
            validateEvent(event, eventId, orderId);

            // ─── Bước 2: Idempotency Check ───
            if (idempotencyService.isAlreadyProcessed(eventId)) {
                log.info("Event already processed, skipping: eventId={}, orderId={}",
                        eventId, orderId);
                // Vẫn ACK vì event đã được xử lý ở lần trước
                acknowledgment.acknowledge();
                return;
            }

            // ─── Bước 3: Gửi Email ───
            sendEmailWithRetry(event, eventId, orderId);

            // ─── Bước 4: Đánh dấu đã xử lý ───
            idempotencyService.markAsProcessed(eventId);

            // ─── Bước 5: Commit Offset ───
            acknowledgment.acknowledge();
            log.info("OrderCompletedEvent processed successfully: eventId={}, orderId={}, "
                    + "emailSent={}",
                    eventId, orderId, event.getCustomerEmail());

        } catch (InvalidOrderEventException e) {
            // Lỗi validation: KHÔNG retry, gửi vào DLQ
            log.error("Invalid OrderCompletedEvent: eventId={}, orderId={}, error={}",
                    eventId, orderId, e.getMessage());
            // KHÔNG commit offset → DefaultErrorHandler sẽ gửi vào DLQ
            throw e;

        } catch (EmailServiceException e) {
            // Lỗi email (retryable): sẽ được retry bởi ErrorHandler
            log.error("Email service error: eventId={}, orderId={}, error={}",
                    eventId, orderId, e.getMessage());
            // KHÔNG commit offset → ErrorHandler sẽ retry
            throw e;

        } catch (Exception e) {
            // Lỗi không xác định
            log.error("Unexpected error processing event: eventId={}, orderId={}, error={}",
                    eventId, orderId, e.getMessage(), e);
            // KHÔNG commit offset
            throw new RuntimeException("Unexpected error processing event " + eventId, e);
        }
    }

    // ==================== Private Helpers ====================

    /**
     * Validate dữ liệu bắt buộc của OrderCompletedEvent.
     *
     * @param event   event cần validate
     * @param eventId ID của event
     * @param orderId ID của đơn hàng
     * @throws InvalidOrderEventException nếu dữ liệu không hợp lệ
     */
    private void validateEvent(OrderCompletedEvent event, String eventId, UUID orderId) {
        if (orderId == null) {
            throw new InvalidOrderEventException(eventId, "orderId is null");
        }
        if (event.getCustomerEmail() == null || event.getCustomerEmail().isBlank()) {
            throw new InvalidOrderEventException(eventId, orderId,
                    "customerEmail is null or blank");
        }
        if (!event.getCustomerEmail().matches("^[A-Za-z0-9+_.-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}$")) {
            throw new InvalidOrderEventException(eventId, orderId,
                    "Invalid email format: " + event.getCustomerEmail());
        }
        if (event.getCustomerName() == null || event.getCustomerName().isBlank()) {
            throw new InvalidOrderEventException(eventId, orderId,
                    "customerName is null or blank");
        }
        if (event.getTotalAmount() == null) {
            throw new InvalidOrderEventException(eventId, orderId,
                    "totalAmount is null");
        }

        log.debug("Event validated: eventId={}, orderId={}", eventId, orderId);
    }

    /**
     * Gửi email với retry nội bộ (trước khi để ErrorHandler xử lý).
     * <p>
     * EmailServiceException sẽ được throw ra ngoài để ErrorHandler
     * thực hiện retry với Exponential Backoff.
     * </p>
     *
     * @param event   OrderCompletedEvent
     * @param eventId ID của event
     * @param orderId ID của đơn hàng
     * @throws EmailServiceException nếu gửi email thất bại
     */
    private void sendEmailWithRetry(OrderCompletedEvent event, String eventId, UUID orderId) {
        log.info("Sending confirmation email: eventId={}, orderId={}, email={}",
                eventId, orderId, event.getCustomerEmail());

        try {
            emailService.sendOrderConfirmationEmail(
                    event.getCustomerEmail(),
                    event.getCustomerName(),
                    orderId,
                    event.getTotalAmount(),
                    event.getItems()
            );
            log.info("Email sent successfully: eventId={}, orderId={}, email={}",
                    eventId, orderId, event.getCustomerEmail());
        } catch (Exception e) {
            log.error("Failed to send email: eventId={}, orderId={}, email={}, error={}",
                    eventId, orderId, event.getCustomerEmail(), e.getMessage());
            throw new EmailServiceException(eventId, orderId,
                    event.getCustomerEmail(), e.getMessage(), e);
        }
    }
}
```

#### File: `OrderCompletedEvent.java`

```java
package com.speedycart.event;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

/**
 * Event được publish khi đơn hàng hoàn tất.
 * <p>
 * Được Kafka Producer serialize thành JSON và gửi vào topic "order.completed".
 * Consumer (Email Service, Loyalty Service, Warehouse Service) consume event này.
 * </p>
 *
 * @author SpeedyCart Engineering Team
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderCompletedEvent {

    /** ID duy nhất của event (dùng cho idempotency check) */
    private UUID eventId;

    /** ID đơn hàng */
    private UUID orderId;

    /** ID khách hàng */
    private UUID customerId;

    /** Email khách hàng */
    private String customerEmail;

    /** Tên khách hàng */
    private String customerName;

    /** Số điện thoại */
    private String customerPhone;

    /** Tổng tiền đơn hàng */
    private BigDecimal totalAmount;

    /** Điểm tích lũy được cộng */
    private int loyaltyPoints;

    /** Danh sách sản phẩm */
    private List<OrderItemInfo> items;

    /** Địa chỉ giao hàng */
    private String deliveryAddress;

    /** Thời điểm đơn hàng hoàn tất */
    private LocalDateTime completedAt;

    /** Phiên bản schema của event */
    private String schemaVersion;

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class OrderItemInfo {
        private UUID productId;
        private String productName;
        private int quantity;
        private BigDecimal unitPrice;
    }
}
```

#### File: Custom Exceptions

```java
package com.speedycart.consumer.exception;

import lombok.Getter;

import java.util.UUID;

/**
 * Exception cho biết lỗi khi gửi email (retryable).
 * <p>
 * Các lỗi như: connection timeout, mail server unavailable, SMTP error
 * đều là retryable vì có thể khắc phục bằng cách thử lại.
 * </p>
 *
 * @author SpeedyCart Engineering Team
 */
@Getter
public class EmailServiceException extends RuntimeException {

    private final String eventId;
    private final UUID orderId;
    private final String email;

    public EmailServiceException(String eventId, UUID orderId, String email,
                                  String message, Throwable cause) {
        super(String.format("Failed to send email: eventId=%s, orderId=%s, email=%s - %s",
                eventId, orderId, email, message), cause);
        this.eventId = eventId;
        this.orderId = orderId;
        this.email = email;
    }
}
```

```java
package com.speedycart.consumer.exception;

import lombok.Getter;

import java.util.UUID;

/**
 * Exception cho biết dữ liệu event không hợp lệ (NON-retryable).
 * <p>
 * Các lỗi như: thiếu email, sai format email, thiếu orderId đều không
 * thể khắc phục bằng retry. Message sẽ được gửi thẳng vào DLQ.
 * </p>
 *
 * @author SpeedyCart Engineering Team
 */
@Getter
public class InvalidOrderEventException extends RuntimeException {

    private final String eventId;
    private final UUID orderId;

    public InvalidOrderEventException(String eventId, String message) {
        super(String.format("Invalid event %s: %s", eventId, message));
        this.eventId = eventId;
        this.orderId = null;
    }

    public InvalidOrderEventException(String eventId, UUID orderId, String message) {
        super(String.format("Invalid event %s (order=%s): %s", eventId, orderId, message));
        this.eventId = eventId;
        this.orderId = orderId;
    }
}
```

---

## 4. Kết luận

Quy trình 3 bước mô phỏng hoàn chỉnh quá trình thiết kế hệ thống hướng sự kiện cho SpeedyCart:

1. **Bước 1:** So sánh Kafka vs RabbitMQ dựa trên 12 tiêu chí → Chọn Kafka vì khả năng replay + throughput + scalability
2. **Bước 2:** Phân tích sự cố Email Service sập 3 tiếng → Message KHÔNG mất → Thiết kế Idempotency với Redis SETNX để chống gửi trùng email
3. **Bước 3:** Code Java Spring Boot hoàn chỉnh với @KafkaListener, RedisTemplate, Retry với Exponential Backoff, Dead Letter Queue

Hệ thống đạt được các tiêu chí:
- **Độ tin cậy:** Message không mất (acks=all, replication=3, retention 7 ngày)
- **Độ chính xác:** Mỗi email chỉ gửi 1 lần (Idempotency với Redis SETNX)
- **Khả năng phục hồi:** Tự động retry 3 lần, chuyển DLQ nếu vẫn thất bại
- **Khả năng giám sát:** Logging đầy đủ với eventId, orderId ở mọi bước
