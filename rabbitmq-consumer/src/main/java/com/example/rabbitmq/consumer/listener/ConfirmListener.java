package com.example.rabbitmq.consumer.listener;

import com.rabbitmq.client.Channel;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

/**
 * 演示1 的消费者 —— 简单接收消息
 *
 * 对应生产者端 ConfirmController 发送的消息
 * 这里只是简单接收，Confirm/Return 回调在生产者端已经演示完了
 */
@Slf4j
@Component
public class ConfirmListener {

    @RabbitListener(queues = "demo.reliability.queue")
    public void handle(String msg, Channel channel,
                       @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws Exception {
        log.info("[ConfirmListener] 收到消息: {}", msg);
        channel.basicAck(deliveryTag, false);
    }
}
