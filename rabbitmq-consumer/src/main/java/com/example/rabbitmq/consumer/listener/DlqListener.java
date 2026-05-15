package com.example.rabbitmq.consumer.listener;

import com.rabbitmq.client.Channel;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;

/**
 * 演示4: 死信队列消费者
 *
 * 监听 demo.dlx.dead.queue，处理所有成为"死信"的消息
 *
 * 消息进入死信队列的三种途径：
 *   1. 消费者 basicReject/basicNack 且 requeue=false（本演示中通过重试耗尽触发）
 *   2. 消息 TTL 过期
 *   3. 队列达到最大长度
 *
 * 死信消息的特殊属性（由 RabbitMQ 自动添加）：
 *   x-death:         包含原始队列名、交换机名、路由键、死亡时间、死亡原因等信息
 *   x-first-death-queue:   消息第一次死亡的队列名
 *   x-first-death-reason:  消息第一次死亡的原因（rejected / expired / maxlen）
 */
@Slf4j
@Component
public class DlqListener {

    @RabbitListener(queues = "demo.dlx.dead.queue")
    public void handle(Message message, Channel channel,
                       @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws Exception {
        String body = new String(message.getBody());
        String deathReason = getDeathReason(message);

        log.warn("========== [死信消费者] 收到死信消息 ==========");
        log.warn("  消息体: {}", body);
        log.warn("  死亡原因: {}", deathReason);
        log.warn("  接收时间: {}", LocalDateTime.now());
        log.warn("  原始交换机: {}", message.getMessageProperties().getReceivedExchange());
        log.warn("  原始路由键: {}", message.getMessageProperties().getReceivedRoutingKey());
        log.warn("==============================================");

        // 在实际业务中，这里可以做：
        //   1. 记录到日志/数据库（告警）
        //   2. 人工补偿处理
        //   3. 通知运维人员

        channel.basicAck(deliveryTag, false);
    }

    /**
     * 从消息属性中提取死亡原因
     */
    private String getDeathReason(Message message) {
        Object xDeath = message.getMessageProperties().getHeader("x-death");
        if (xDeath instanceof java.util.List<?> deathList && !deathList.isEmpty()) {
            Object first = deathList.get(0);
            if (first instanceof java.util.Map<?, ?> deathMap) {
                String reason = String.valueOf(deathMap.get("reason"));
                String queue = String.valueOf(deathMap.get("queue"));
                return "reason=" + reason + ", original-queue=" + queue;
            }
        }
        return "unknown";
    }
}
