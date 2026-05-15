package com.example.rabbitmq.consumer.listener;

import com.rabbitmq.client.Channel;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

/**
 * 演示2: 手动 ACK 的三种操作
 *
 * 对应配置：spring.rabbitmq.listener.simple.acknowledge-mode: manual
 *
 * deliveryTag 是 RabbitMQ 在投递消息给消费者时自动生成的一个递增序号（long 类型）
 *      它的作用是标识一次投递，消费者用它告诉 RabbitMQ "我要确认/拒绝的是哪一条"
 *      它是Channel 级别的（每个 AMQP Channel 独立计数，从 1 开始递增）
 *
 *
 * 手动 ACK 的三个 API：
 *   channel.basicAck(deliveryTag, multiple)
 *     → 确认消息处理成功
 *     → deliveryTag: 消息的唯一标识（由 RabbitMQ 自动分配）
 *     → multiple: false=只确认当前消息, true=确认当前及之前所有未确认的消息
 *
 *   channel.basicNack(deliveryTag, multiple, requeue)
 *     → 否定消息（可批量）
 *     → requeue: true=消息重新入队（会被再次投递）, false=丢弃或进死信队列
 *
 *   channel.basicReject(deliveryTag, requeue)
 *     → 拒绝单条消息（与 nack 的区别是不能批量）
 *     → requeue: 同上
 *
 * 对应生产者端 AckController，通过消息头 x-action 控制行为
 */
@Slf4j
@Component
public class ManualAckListener {

    /**
     * 手动 ACK 演示
     *
     * 根据生产者在消息头 x-action 中设置的值来决定行为：
     *   "success"      → 模拟处理成功，执行 basicAck
     *   "fail-requeue" → 模拟处理失败，执行 basicNack(requeue=true)，消息重新入队
     *   "fail-reject"  → 模拟处理失败，执行 basicReject(requeue=false)，消息进入死信队列
     */
    @RabbitListener(queues = "demo.ack.queue")
    public void handle(Message message, Channel channel,
                       @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws Exception {
        String action = (String) message.getMessageProperties().getHeader("x-action");
        String body = new String(message.getBody());

        log.info("[ManualAckListener] 收到消息: {}, action={}", body, action);

        try {
            switch (action) {
                case "success":
                    // 模拟业务处理成功
                    log.info("[ManualAckListener] 处理成功! 执行 channel.basicAck(deliveryTag={}, false)", deliveryTag);
                    channel.basicAck(deliveryTag, false);
                    break;

                case "fail-requeue":
                    // 模拟处理失败，消息重新入队
                    // requeue=true: 消息回到队列尾部，会被重新投递（可能是给同一个或另一个消费者）
                    // ⚠️ 注意：如果失败原因没解决，消息会反复入队，形成"无限循环"
                    //    通常配合重试次数限制或 TTL 使用
                    log.warn("[ManualAckListener] 处理失败! 执行 channel.basicNack(deliveryTag={}, false, requeue=true)", deliveryTag);
                    channel.basicNack(deliveryTag, false, true);
                    break;

                case "fail-reject":
                    // 模拟处理失败，拒绝消息且不重新入队
                    // requeue=false: 消息不会重新入队
                    //   如果队列配置了死信交换机 → 消息进入死信队列
                    //   如果没有配置死信交换机 → 消息被直接丢弃
                    log.warn("[ManualAckListener] 拒绝消息! 执行 channel.basicReject(deliveryTag={}, requeue=false)", deliveryTag);
                    channel.basicReject(deliveryTag, false);
                    break;

                default:
                    log.info("[ManualAckListener] 未知 action，默认 ACK: {}", action);
                    channel.basicAck(deliveryTag, false);
            }
        } catch (Exception e) {
            log.error("[ManualAckListener] 处理异常，拒绝消息: {}", body, e);
            channel.basicReject(deliveryTag, false);
        }
    }
}
