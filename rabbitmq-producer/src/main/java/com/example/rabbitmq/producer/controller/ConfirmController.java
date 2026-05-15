package com.example.rabbitmq.producer.controller;

import com.example.rabbitmq.producer.config.RabbitProducerConfig;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

/**
 * 演示1: 生产者消息可靠性 —— Confirm + Return 回调
 *
 * 对应配置：
 *   spring.rabbitmq.publisher-confirm-type: correlated
 *   spring.rabbitmq.publisher-returns: true
 *   spring.rabbitmq.template.mandatory: true
 *
 * 验证方法：调用接口后观察【生产者控制台日志】
 *
 * 接口列表：
 *   POST /api/confirm/send              → 正常发送，观察 confirm(ack=true)
 *   POST /api/confirm/send-fake-exchange → 发到不存在的交换机，观察 confirm(ack=false)
 *   POST /api/confirm/send-fake-routing  → 发到不存在的路由键，观察 return callback
 */
@Slf4j
@RestController
@RequestMapping("/api/confirm")
public class ConfirmController {

    private final RabbitTemplate rabbitTemplate;

    public ConfirmController(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;
    }

    /**
     * 正常发送消息 → confirm(ack=true)
     *
     * 发送到 demo.reliability.exchange + routing key = "reliability"
     * 交换机和队列都存在 → 消息成功路由 → ConfirmCallback 打印 ack=true
     */
    @PostMapping("/send")
    public String send(@RequestParam String msg) {
        CorrelationData correlationData = new CorrelationData(UUID.randomUUID().toString());
        rabbitTemplate.convertAndSend(
                RabbitProducerConfig.RELIABILITY_EXCHANGE,
                RabbitProducerConfig.RELIABILITY_KEY,
                msg,
                correlationData
        );
        log.info("[生产者] 正常消息已发送: id={}, body={}", correlationData.getId(), msg);
        return "已发送，请观察生产者控制台的 ConfirmCallback 日志";
    }

    /**
     * 发送到【不存在的交换机】→ confirm(ack=false)
     *
     * 交换机 "nonexistent.exchange" 根本不存在
     * → RabbitMQ 回调 ConfirmCallback，ack=false，cause 中包含原因
     * → ⚠️ 不会触发 ReturnCallback（消息连交换机都没到，更谈不上路由）
     */
    @PostMapping("/send-fake-exchange")
    public String sendToFakeExchange(@RequestParam String msg) {
        CorrelationData correlationData = new CorrelationData(UUID.randomUUID().toString());
        rabbitTemplate.convertAndSend(
                "nonexistent.exchange",
                "any-key",
                msg,
                correlationData
        );
        log.info("[生产者] 消息已发送到不存在的交换机: id={}", correlationData.getId());
        return "已发送到不存在的交换机，请观察 ConfirmCallback(ack=false) 日志";
    }

    /**
     * 发送到【存在的交换机 + 不存在的路由键】→ 触发 ReturnCallback
     *
     * 交换机 demo.reliability.exchange 存在，但 routing key = "wrong-key" 没有对应的绑定
     * → 消息到达交换机：ConfirmCallback(ack=true)
     * → 但交换机无法路由到任何队列：ReturnCallback 被触发，消息被退回
     */
    @PostMapping("/send-fake-routing")
    public String sendToFakeRouting(@RequestParam String msg) {
        CorrelationData correlationData = new CorrelationData(UUID.randomUUID().toString());
        rabbitTemplate.convertAndSend(
                RabbitProducerConfig.RELIABILITY_EXCHANGE,
                "wrong-routing-key",
                msg,
                correlationData
        );
        log.info("[生产者] 消息已发送到不存在的路由键: id={}", correlationData.getId());
        return "已发送到不存在的路由键，请观察 ConfirmCallback(ack=true) + ReturnCallback 日志";
    }
}
