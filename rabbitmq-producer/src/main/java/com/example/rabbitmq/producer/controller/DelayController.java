package com.example.rabbitmq.producer.controller;

import com.example.rabbitmq.producer.config.RabbitProducerConfig;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDateTime;

/**
 * 演示5: 延迟队列（两种实现方式）
 *
 * 方式一: TTL + 死信交换机（经典方案，不需要额外插件）
 *   原理：消息发到"等待队列"（无消费者），设 TTL，过期后成为死信 → 转到消费队列
 *   流程：生产者 → delay.ttl.exchange → delay.ttl.queue(TTL过期) → delay.consume.exchange → delay.consume.queue → 消费者
 *
 * 方式二: delayed-message-exchange 插件（推荐方案）
 *   原理：使用自定义交换机类型 x-delayed-message，消息在交换机中延迟后才路由到队列
 *   优势：不需要额外的等待队列，每条消息独立延迟，不存在 TTL 方式的"后进先出"问题
 *
 * 接口列表：
 *   POST /api/delay/ttl?msg=xxx&delayMs=10000          → TTL 方式延迟
 *   POST /api/delay/plugin?msg=xxx&delayMs=10000        → 插件方式延迟
 */
@Slf4j
@RestController
@RequestMapping("/api/delay")
public class DelayController {

    private final RabbitTemplate rabbitTemplate;

    public DelayController(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;
    }

    /**
     * 方式一: TTL + 死信实现延迟
     *
     * 消息发到 demo.delay.ttl.queue（没有消费者监听）
     * 设置 per-message TTL → 消息过期后成为死信 → 转发到 demo.delay.consume.queue → 消费者处理
     *
     * ⚠️ TTL 方式的注意事项：
     *   如果队列中有多条消息，RabbitMQ 只检查队列头部的消息是否过期
     *   如果前面的消息 TTL 更长，后面的短 TTL 消息会被"堵住"
     *   例如：消息A(TTL=60s) 先入队，消息B(TTL=5s) 后入队
     *         消息B 要等消息A 过期后才会被检查，实际延迟远超 5s
     *   这就是 TTL 方式的"后进先出"问题，插件方式可以解决
     */
    @PostMapping("/ttl")
    public String ttl(@RequestParam String msg,
                      @RequestParam(defaultValue = "10000") long delayMs) {
        rabbitTemplate.convertAndSend(
                RabbitProducerConfig.DELAY_TTL_EXCHANGE,
                RabbitProducerConfig.DELAY_TTL_KEY,
                msg,
                message -> {
                    message.getMessageProperties().setExpiration(String.valueOf(delayMs));
                    return message;
                }
        );
        log.info("[生产者] TTL延迟消息已发送: {}，延迟={}ms，时间={}", msg, delayMs, LocalDateTime.now());
        return "TTL 延迟消息已发送，" + delayMs + "ms 后消费者会收到。观察消费者日志";
    }

    /**
     * 方式二: 插件实现延迟（推荐）
     *
     * 消息发到 x-delayed-message 类型的交换机
     * 通过 x-delay 消息头指定延迟时间（毫秒）
     * 交换机在延迟结束后才将消息路由到队列
     *
     * 优势：
     *   1. 不需要额外的等待队列和死信配置
     *   2. 每条消息独立延迟，不存在"堵住"问题
     *   3. 延迟精度更高
     */
    @PostMapping("/plugin")
    public String plugin(@RequestParam String msg,
                         @RequestParam(defaultValue = "10000") int delayMs) {
        rabbitTemplate.convertAndSend(
                RabbitProducerConfig.DELAY_PLUGIN_EXCHANGE,
                RabbitProducerConfig.DELAY_PLUGIN_KEY,
                msg,
                message -> {
                    // x-delay 消息头：指定延迟时间（毫秒）
                    message.getMessageProperties().setDelay(delayMs);
                    return message;
                }
        );
        log.info("[生产者] 插件延迟消息已发送: {}，延迟={}ms，时间={}", msg, delayMs, LocalDateTime.now());
        return "插件延迟消息已发送，" + delayMs + "ms 后消费者会收到。观察消费者日志";
    }
}
