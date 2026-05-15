package com.example.rabbitmq.consumer.listener;

import com.rabbitmq.client.Channel;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

/**
 * 演示3: 消息顺序性
 *
 * 对应配置：
 *   spring.rabbitmq.listener.simple.prefetch: 1
 *   spring.rabbitmq.listener.simple.concurrency: 1
 *
 * RabbitMQ 的顺序性保证：
 *   1. 单个队列内的消息天然是 FIFO（先进先出）
 *   2. 但"多个消费者"会破坏顺序 —— 消息被轮询分发到不同消费者，处理速度不同
 *   3. 要保证严格顺序：单队列 + 单消费者 + prefetch=1
 *
 * prefetch=1 的作用：
 *   消费者每次只从队列取 1 条消息，处理完 ACK 后才取下一条
 *   这确保了消息按顺序逐条处理
 *
 * 验证方法：调用 POST /api/order/send?count=10
 *   → 观察消费者日志，消息编号应该是 1,2,3,4,5,6,7,8,9,10 的顺序
 */
@Slf4j
@Component
public class OrderListener {

    @RabbitListener(queues = "demo.order.queue")
    public void handle(String msg, Channel channel,
                       @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws Exception {
        log.info("[OrderListener] 按顺序消费: {}", msg);

        // 模拟短暂处理时间，体现顺序性
        Thread.sleep(100);

        channel.basicAck(deliveryTag, false);
    }
}
