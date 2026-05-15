package com.example.rabbitmq.producer.controller;

import com.example.rabbitmq.producer.config.RabbitProducerConfig;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * 演示3: 消息顺序性 + Prefetch
 *
 * 对应配置（消费者端）：
 *   spring.rabbitmq.listener.simple.prefetch: 1
 *     → 每次只预取 1 条消息，实现公平分发
 *     → 配合单消费者，保证 FIFO 顺序消费
 *
 *   spring.rabbitmq.listener.simple.concurrency: 1
 *     → 单消费者线程，确保顺序
 *
 * RabbitMQ 顺序性原理：
 *   - 单个队列内的消息天然是 FIFO（先进先出）
 *   - 但如果有多个消费者，消息会被轮询分发，无法保证顺序
 *   - 因此要保证顺序：单队列 + 单消费者
 *
 * 验证方法：调用接口后观察消费者日志中的消息编号是否按 1,2,3... 顺序
 *
 * 接口列表：
 *   POST /api/order/send?count=10  → 发送 count 条编号消息
 */
@Slf4j
@RestController
@RequestMapping("/api/order")
public class OrderController {

    private final RabbitTemplate rabbitTemplate;

    public OrderController(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;
    }

    @PostMapping("/send")
    public String send(@RequestParam(defaultValue = "10") int count) {
        for (int i = 1; i <= count; i++) {
            String msg = "消息-" + i;
            rabbitTemplate.convertAndSend(
                    RabbitProducerConfig.ORDER_EXCHANGE,
                    RabbitProducerConfig.ORDER_KEY,
                    msg
            );
            log.info("[生产者] 已发送: {}", msg);
        }
        return "已发送 " + count + " 条消息，观察消费者日志中的消费顺序";
    }
}
