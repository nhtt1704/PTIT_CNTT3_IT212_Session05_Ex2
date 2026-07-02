
# BÀI 2: Tối ưu Prompt (Kỹ thuật Multiple Options, Trade-offs và Phân tích Giả định)

### 1. Nội dung Prompt sau khi tối ưu

**Prompt:**
> **[Role & Context]** Hãy đóng vai trò là một Software Architect. Tôi đang xây dựng Notification Service trong Spring Boot để gửi thông báo (Email/SMS) cho 1 triệu người dùng khi có sự kiện khuyến mãi. Việc gửi đồng bộ đang làm nghẽn API (Timeout).
> **[Multiple Options]** Hãy đề xuất ít nhất 3 phương án kiến trúc khác nhau để xử lý tiến trình gửi thông báo bất đồng bộ này (Ví dụ: sử dụng bộ nhớ trong, Message Broker, hoặc Batch Job).
> **[Trade-offs]** Hãy lập một bảng so sánh chi tiết 3 phương án trên dựa theo các tiêu chí: Ưu điểm, Nhược điểm, Độ phức tạp triển khai, và Khả năng mở rộng (Scalability).
> **[What-if Scenario]** Thực hiện phân tích giả định (What-if): Điều gì sẽ xảy ra với luồng xử lý của từng phương án nếu server (node) đột ngột bị crash hoặc tắt ngang khi đang gửi dở dang 1 triệu thông báo? Phương án nào chống mất mát dữ liệu (data loss) tốt nhất?
> **[Format]** Trình bày bảng so sánh, bài phân tích giả định, và cuối cùng cung cấp một đoạn mã nguồn Java (cấu hình/hàm xử lý cơ bản) cho phương án mà bạn đánh giá là tối ưu nhất.

### 2. Phản hồi từ AI (Bảng so sánh, Phân tích và Mã nguồn)

Chào bạn, đối với bài toán gửi thông báo khối lượng lớn (1 triệu users), việc chọn sai kiến trúc bất đồng bộ có thể dẫn đến thảm họa mất dữ liệu hoặc sập hệ thống. Dưới đây là 3 phương án kiến trúc, bảng phân tích Trade-offs và kịch bản rủi ro để bạn cân nhắc.

#### A. Bảng so sánh các giải pháp kiến trúc (Trade-offs)

| Tiêu chí | Phương án 1: Spring `@Async` (Thread Pool) | Phương án 2: Message Broker (RabbitMQ / Kafka) | Phương án 3: Batch Processing (Spring Batch) |
| :--- | :--- | :--- | :--- |
| **Cơ chế hoạt động** | Đẩy task vào Thread Pool cục bộ trên RAM của JVM. | Đẩy message vào một hàng đợi (Queue) độc lập bên ngoài. | Đọc/Ghi dữ liệu theo lô (chunk) từ Database. |
| **Ưu điểm** | Cực kỳ dễ triển khai, không cần cài đặt thêm hạ tầng. | Tách biệt hoàn toàn (Decoupled), chịu tải cực tốt, hỗ trợ Retry dễ dàng. | Quản lý trạng thái tốt, dễ dàng theo dõi tiến độ (success/fail) của từng lô. |
| **Nhược điểm** | Rủi ro mất dữ liệu cao, khó mở rộng theo chiều ngang (Scale-out). | Phải quản lý thêm hạ tầng bên thứ 3 (RabbitMQ/Kafka cluster). | Có độ trễ (latency) nhất định, setup cấu hình Job khá phức tạp. |
| **Độ phức tạp** | Thấp | Cao | Trung bình - Cao |
| **Khả năng mở rộng**| Kém (Chỉ scale-up RAM/CPU) | Xuất sắc (Có thể thêm nhiều Worker nodes để consume) | Tốt |

#### B. Phân tích giả định (What-if Scenario): Server đột ngột bị Crash

* **Nếu dùng `@Async`:** **THẢM HỌA.** Các task gửi email đang nằm trong hàng đợi của Thread Pool (trên RAM). Khi server crash, toàn bộ bộ nhớ bị xóa sạch. Hàng trăm ngàn email chưa kịp gửi sẽ **bị mất vĩnh viễn** mà hệ thống không hề hay biết để gửi lại.
* **Nếu dùng Spring Batch:** **AN TOÀN.** Trạng thái của từng lô (chunk) được lưu xuống Database (bảng meta-data). Khi server khởi động lại, Job có thể chạy tiếp (Resume) chính xác từ lô đang bị lỗi mà không gửi trùng lặp.
* **Nếu dùng RabbitMQ / Kafka:** **AN TOÀN & TỐI ƯU NHẤT.** Message nằm an toàn trên ổ cứng của Broker. Nếu Worker (Spring Boot) đang xử lý message mà bị crash (chưa kịp gửi tín hiệu `ACK`), Broker sẽ hiểu là message đó chưa được xử lý xong và tự động phân phát lại (requeue) cho một Worker khác đang rảnh. 

👉 **Kết luận:** Với tải 1 triệu người dùng, **Phương án 2 (RabbitMQ / Kafka)** là sự lựa chọn tối ưu nhất về cả hiệu năng, khả năng mở rộng (thêm node xử lý) và đảm bảo tính toàn vẹn dữ liệu.

#### C. Mã nguồn mẫu cho phương án tối ưu (RabbitMQ)

Dưới đây là cấu hình cơ bản cho Message Producer (đẩy thông báo vào hàng đợi) và Message Consumer (Worker lấy thông báo ra để gửi) trong Spring Boot.

**1. Producer (Nhận request và đẩy vào Queue cực nhanh để không nghẽn API)**
```java
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

@Service
public class NotificationProducer {

    private final RabbitTemplate rabbitTemplate;
    public static final String EXCHANGE_NAME = "notification.exchange";
    public static final String ROUTING_KEY = "notification.email";

    public NotificationProducer(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;
    }

    // API Controller chỉ cần gọi hàm này, mất vài mili-giây để đẩy 1 message
    public void enqueueEmailNotification(Long userId, String email, String content) {
        NotificationMessage message = new NotificationMessage(userId, email, content);
        rabbitTemplate.convertAndSend(EXCHANGE_NAME, ROUTING_KEY, message);
    }
}