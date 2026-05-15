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
 * 演示2: 消费者手动 ACK
 *
 * 对应配置（消费者端）：
 *   spring.rabbitmq.listener.simple.acknowledge-mode: manual
 *
 * 本控制器通过消息头 x-action 控制消费者的行为：
 *   "success"     → 消费者处理成功，执行 basicAck
 *   "fail-requeue"  → 消费者处理失败，执行 basicNack(requeue=true)，消息重新入队
 *   "fail-reject" → 消费者拒绝消息，执行 basicReject(requeue=false)，消息进入死信队列
 *
 * 验证方法：调用接口后观察【消费者控制台日志】
 *
 * 接口列表：
 *   POST /api/ack/success?msg=xxx       → 消费者 basicAck
 *   POST /api/ack/fail-requeue?msg=xxx  → 消费者 basicNack(requeue=true)
 *   POST /api/ack/fail-reject?msg=xxx   → 消费者 basicReject(requeue=false)
 */
@Slf4j
@RestController
@RequestMapping("/api/ack")
public class AckController {

    private final RabbitTemplate rabbitTemplate;

    public AckController(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;
    }

    @PostMapping("/success")
    public String success(@RequestParam String msg) {
        CorrelationData id = new CorrelationData(UUID.randomUUID().toString());
        rabbitTemplate.convertAndSend(RabbitProducerConfig.ACK_EXCHANGE, RabbitProducerConfig.ACK_KEY, msg,
                message -> {
                    message.getMessageProperties().setHeader("x-action", "success");
                    return message;
                }, id);
        log.info("[生产者] 发送成功场景消息: {}", msg);
        return "已发送(success)，消费者将执行 basicAck";
    }

    @PostMapping("/fail-requeue")
    public String failRequeue(@RequestParam String msg) {
        CorrelationData id = new CorrelationData(UUID.randomUUID().toString());
        rabbitTemplate.convertAndSend(RabbitProducerConfig.ACK_EXCHANGE, RabbitProducerConfig.ACK_KEY, msg,
                message -> {
                    message.getMessageProperties().setHeader("x-action", "fail-requeue");
                    return message;
                }, id);
        log.info("[生产者] 发送失败重入队场景消息: {}", msg);
        return "已发送(fail-requeue)，消费者将执行 basicNack(requeue=true)";
    }

    @PostMapping("/fail-reject")
    public String failReject(@RequestParam String msg) {
        CorrelationData id = new CorrelationData(UUID.randomUUID().toString());
        rabbitTemplate.convertAndSend(RabbitProducerConfig.ACK_EXCHANGE, RabbitProducerConfig.ACK_KEY, msg,
                message -> {
                    message.getMessageProperties().setHeader("x-action", "fail-reject");
                    return message;
                }, id);
        log.info("[生产者] 发送拒绝场景消息: {}", msg);
        return "已发送(fail-reject)，消费者将执行 basicReject(requeue=false)";
    }
}
