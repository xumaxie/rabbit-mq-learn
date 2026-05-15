package com.example.rabbitmq.consumer.listener;

import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/**
 * 演示4: 死信队列 —— 正常队列的消费者
 *
 * 对应生产者端 DeadLetterController 发送的消息
 *
 * 队列配置：
 *   demo.dlx.normal.queue 绑定了死信交换机 demo.dlx.dead.exchange
 *   → 消费失败或 TTL 过期后，消息自动转发到 demo.dlx.dead.queue
 *
 * 使用 retryContainerFactory（自定义容器工厂，配置了重试拦截器）
 *   → 消费者抛异常时，自动本地重试 3 次
 *   → 重试耗尽后，RejectAndDontRequeueRecoverer 拒绝消息（requeue=false）
 *   → 消息进入死信队列 demo.dlx.dead.queue
 */
@Slf4j
@Component
public class DeadLetterListener {

    /**
     * 正常队列消费者 —— 根据 x-action 决定行为
     *
     * 使用 containerFactory = "retryContainerFactory"
     *   → 开启了自动重试（3次），重试耗尽后消息自动进入死信队列
     */
    @RabbitListener(queues = "demo.dlx.normal.queue", containerFactory = "retryContainerFactory")
    public void handle(Message message) {
        String action = (String) message.getMessageProperties().getHeader("x-action");
        String body = new String(message.getBody());
        String expiration = message.getMessageProperties().getExpiration();

        // TTL 过期场景：消息到达时已经过期，直接由 RabbitMQ 转到死信队列
        // 但实际上 TTL 过期的消息不会被投递给消费者，直接成为死信
        if (expiration != null) {
            log.info("[DeadLetterListener] 收到带 TTL 的消息: {}，TTL={}ms（但消费者仍然收到了，说明没过期）", body, expiration);
            return;
        }

        if ("retry".equals(action)) {
            // 故意抛异常，触发重试机制
            // 重试拦截器会自动重试 3 次（间隔 1s → 2s → 4s）
            // 3 次都失败后，RejectAndDontRequeueRecoverer 拒绝消息，进入死信队列
            log.warn("[DeadLetterListener] 故意抛异常! 消息: {}，即将触发重试...", body);
            throw new RuntimeException("模拟消费失败，触发重试机制");
        }

        if ("reject".equals(action)) {
            // 直接拒绝（不重试）
            // 这里抛出特定异常，配合 retryContainerFactory 中的异常分类，
            // 可以跳过重试拦截器，直接走 reject(requeue=false) → 死信队列。
            log.warn("[DeadLetterListener] 直接拒绝消息: {}", body);
            throw new AmqpRejectAndDontRequeueException("直接拒绝，不重试");
        }

        log.info("[DeadLetterListener] 正常消费: {}", body);
    }
}
