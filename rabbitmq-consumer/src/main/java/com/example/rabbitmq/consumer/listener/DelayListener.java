package com.example.rabbitmq.consumer.listener;

import com.rabbitmq.client.Channel;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;

/**
 * 演示5: 延迟队列消费者
 *
 * 监听两种延迟队列的消费者：
 *   1. demo.delay.consume.queue —— TTL + 死信方式的延迟消息
 *   2. demo.delay.plugin.queue  —— 插件方式的延迟消息
 */
@Slf4j
@Component
public class DelayListener {

    /**
     * TTL + 死信方式的延迟消息消费者
     *
     * 消息流程：
     *   生产者 → delay.ttl.exchange → delay.ttl.queue（无消费者，等待 TTL 过期）
     *   → TTL 过期后成为死信 → delay.consume.exchange → delay.consume.queue → 这里消费
     */
    @RabbitListener(queues = "demo.delay.consume.queue")
    public void handleTtlDelay(String msg, Channel channel,
                                @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws Exception {
        log.info("[TTL延迟消费者] 收到延迟消息: {}，时间={}", msg, LocalDateTime.now());
        channel.basicAck(deliveryTag, false);
    }

    /**
     * 插件方式的延迟消息消费者
     *
     * 消息流程：
     *   生产者 → delay.plugin.exchange(x-delayed-message)（在交换机中等待延迟）
     *   → 延迟结束后路由到 delay.plugin.queue → 这里消费
     */
    @RabbitListener(queues = "demo.delay.plugin.queue")
    public void handlePluginDelay(String msg, Channel channel,
                                   @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws Exception {
        log.info("[插件延迟消费者] 收到延迟消息: {}，时间={}", msg, LocalDateTime.now());
        channel.basicAck(deliveryTag, false);
    }
}
