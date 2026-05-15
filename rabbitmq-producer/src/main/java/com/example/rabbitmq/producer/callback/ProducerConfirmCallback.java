package com.example.rabbitmq.producer.callback;

import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.ReturnedMessage;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;

/**
 * 生产者消息确认回调
 *
 * 对应配置：
 *   spring.rabbitmq.publisher-confirm-type: correlated  → 触发 confirm()
 *   spring.rabbitmq.publisher-returns: true              → 触发 returnedMessage()
 *
 * 这两个回调共同保证了生产者端的消息可靠性：
 *   confirm()   → 确认消息是否到达交换机
 *   returned()  → 确认消息是否从交换机路由到了队列
 */
@Slf4j
@Component
public class ProducerConfirmCallback implements RabbitTemplate.ConfirmCallback, RabbitTemplate.ReturnsCallback {

    /**
     * ConfirmCallback —— 消息到达交换机后的回调
     *
     * 不论消息是否成功到达交换机，这个方法都会被调用：
     *   ack=true  → 消息成功到达交换机
     *   ack=false → 消息未到达交换机（比如交换机不存在）
     *
     * @param correlationData 发送时附带的关联数据（用于标识是哪条消息）
     * @param ack             是否成功到达交换机
     * @param cause           失败原因（成功时为 null）
     */
    @Override
    public void confirm(CorrelationData correlationData, boolean ack, String cause) {
        String id = correlationData != null ? correlationData.getId() : "unknown";
        if (ack) {
            log.info("[ConfirmCallback] 消息成功到达交换机! id={}", id);
        } else {
            log.error("[ConfirmCallback] 消息未到达交换机! id={}, 原因: {}", id, cause);
        }
    }

    /**
     * ReturnsCallback —— 消息无法路由到队列时的退回回调
     *
     * 触发条件：消息成功到达了交换机，但交换机根据 routing key 找不到任何队列
     * 如果不开启这个回调，路由失败的消息会被静默丢弃
     *
     * @param returned 包含被退回的消息及退回原因
     */
    @Override
    public void returnedMessage(ReturnedMessage returned) {
        log.warn("[ReturnCallback] 消息被退回! 无法路由到任何队列!");
        log.warn("  交换机: {}", returned.getExchange());
        log.warn("  路由键: {}", returned.getRoutingKey());
        log.warn("  消息体: {}", new String(returned.getMessage().getBody()));
        log.warn("  回复码: {}", returned.getReplyCode());
        log.warn("  回复信息: {}", returned.getReplyText());
    }
}
