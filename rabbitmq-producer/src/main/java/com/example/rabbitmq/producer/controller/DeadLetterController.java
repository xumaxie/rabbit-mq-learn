package com.example.rabbitmq.producer.controller;

import com.example.rabbitmq.producer.config.RabbitProducerConfig;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * 演示4: 死信队列 + 消费者重试
 *
 * 对应配置（消费者端）：
 *   自定义 retryContainerFactory，配置了 RetryInterceptor：
 *     maxAttempts=3, initialInterval=1000, multiplier=2.0, maxInterval=10000
 *
 * 队列配置：
 *   demo.dlx.normal.queue 绑定了死信交换机 demo.dlx.dead.exchange
 *   消费失败（重试耗尽）后消息自动进入死信队列 demo.dlx.dead.queue
 *
 * 接口列表：
 *   POST /api/dead-letter/retry?msg=xxx       → 触发消费者重试（3次后进入死信队列）
 *   POST /api/dead-letter/reject?msg=xxx       → 消费者直接拒绝（进入死信队列）
 *   POST /api/dead-letter/ttl?msg=xxx&ttlMs=5000 → 消息 TTL 过期后进入死信队列
 */
@Slf4j
@RestController
@RequestMapping("/api/dead-letter")
public class DeadLetterController {

    private final RabbitTemplate rabbitTemplate;

    public DeadLetterController(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;
    }

    /**
     * 发送消息到重试演示队列
     * 消费者会故意抛异常 → 触发本地重试 3 次 → 全部失败后消息进入死信队列
     */
    @PostMapping("/retry")
    public String retry(@RequestParam String msg) {
        rabbitTemplate.convertAndSend(
                RabbitProducerConfig.DLX_NORMAL_EXCHANGE,
                RabbitProducerConfig.DLX_NORMAL_KEY,
                msg,
                message -> {
                    // 通过 header 告诉消费者：这条消息请故意抛异常
                    message.getMessageProperties().setHeader("x-action", "retry");
                    return message;
                }
        );
        log.info("[生产者] 重试演示消息已发送: {}", msg);
        return "已发送，消费者将重试 3 次后消息进入死信队列。观察消费者日志";
    }

    /**
     * 发送消息，消费者直接 reject(requeue=false)
     * 消息不经过重试，直接进入死信队列
     */
    @PostMapping("/reject")
    public String reject(@RequestParam String msg) {
        rabbitTemplate.convertAndSend(
                RabbitProducerConfig.DLX_NORMAL_EXCHANGE,
                RabbitProducerConfig.DLX_NORMAL_KEY,
                msg,
                message -> {
                    message.getMessageProperties().setHeader("x-action", "reject");
                    return message;
                }
        );
        log.info("[生产者] 直接拒绝演示消息已发送: {}", msg);
        return "已发送，消费者将直接 reject。观察死信队列消费者日志";
    }

    /**
     * 发送带 TTL 的消息
     * 消息在队列中等待 TTL 过期后，自动成为死信，进入死信队列
     *
     * 这也是一种"延迟消费"的方式：消息到达后不被消费，等 TTL 过期后由死信消费者处理
     */
    @PostMapping("/ttl")
    public String ttl(@RequestParam String msg,
                      @RequestParam(defaultValue = "5000") long ttlMs) {
        rabbitTemplate.convertAndSend(
                RabbitProducerConfig.DLX_NORMAL_EXCHANGE,
                RabbitProducerConfig.DLX_NORMAL_KEY,
                msg,
                message -> {
                    // 设置单条消息的 TTL（单位：毫秒）
                    // 过期后消息成为死信，进入 demo.dlx.dead.queue
                    message.getMessageProperties().setExpiration(String.valueOf(ttlMs));
                    return message;
                }
        );
        log.info("[生产者] TTL 演示消息已发送: {}，TTL={}ms", msg, ttlMs);
        return "已发送，消息将在 " + ttlMs + "ms 后过期并进入死信队列";
    }
}
