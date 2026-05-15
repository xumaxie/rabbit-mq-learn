package com.example.rabbitmq.consumer.config;

import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.config.RetryInterceptorBuilder;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.retry.RejectAndDontRequeueRecoverer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.retry.interceptor.RetryOperationsInterceptor;
import org.springframework.retry.policy.SimpleRetryPolicy;

import java.util.HashMap;
import java.util.Map;

/**
 * 消费者 RabbitMQ 配置
 *
 * 职责：
 * 1. 重新声明队列/交换机/绑定（确保消费者先启动也不会报错）
 * 2. 自定义容器工厂（带重试的 vs 普通手动 ACK 的）
 */
@Configuration
public class RabbitConsumerConfig {

    // ======================== 队列/交换机/绑定声明 ========================
    // 与 Producer 端保持一致，确保即使 Consumer 先启动也能创建队列

    // ----- 演示1: Confirm/Return（消费者只负责接收，不需要特殊配置）-----
    @Bean
    public DirectExchange reliabilityExchange() {
        return new DirectExchange("demo.reliability.exchange");
    }
    @Bean
    public Queue reliabilityQueue() {
        return QueueBuilder.durable("demo.reliability.queue").build();
    }
    @Bean
    public Binding reliabilityBinding() {
        return BindingBuilder.bind(reliabilityQueue()).to(reliabilityExchange()).with("reliability");
    }

    // ----- 演示2: 手动 ACK -----
    @Bean
    public DirectExchange ackExchange() {
        return new DirectExchange("demo.ack.exchange");
    }
    @Bean
    public Queue ackQueue() {
        return QueueBuilder.durable("demo.ack.queue").build();
    }
    @Bean
    public Binding ackBinding() {
        return BindingBuilder.bind(ackQueue()).to(ackExchange()).with("ack");
    }

    // ----- 演示3: 消息顺序性 -----
    @Bean
    public DirectExchange orderExchange() {
        return new DirectExchange("demo.order.exchange");
    }
    @Bean
    public Queue orderQueue() {
        return QueueBuilder.durable("demo.order.queue").build();
    }
    @Bean
    public Binding orderBinding() {
        return BindingBuilder.bind(orderQueue()).to(orderExchange()).with("order");
    }

    // ----- 演示4: 死信队列 + 重试 -----
    @Bean
    public DirectExchange dlxNormalExchange() {
        return new DirectExchange("demo.dlx.normal.exchange");
    }
    @Bean
    public Queue dlxNormalQueue() {
        return QueueBuilder.durable("demo.dlx.normal.queue")
                .withArgument("x-dead-letter-exchange", "demo.dlx.dead.exchange")
                .withArgument("x-dead-letter-routing-key", "dlx.dead")
                .build();
    }
    @Bean
    public Binding dlxNormalBinding() {
        return BindingBuilder.bind(dlxNormalQueue()).to(dlxNormalExchange()).with("dlx.normal");
    }
    @Bean
    public DirectExchange dlxDeadExchange() {
        return new DirectExchange("demo.dlx.dead.exchange");
    }
    @Bean
    public Queue dlxDeadQueue() {
        return QueueBuilder.durable("demo.dlx.dead.queue").build();
    }
    @Bean
    public Binding dlxDeadBinding() {
        return BindingBuilder.bind(dlxDeadQueue()).to(dlxDeadExchange()).with("dlx.dead");
    }

    // ----- 演示5: 延迟队列（TTL + 死信） -----
    @Bean
    public DirectExchange delayTtlExchange() {
        return new DirectExchange("demo.delay.ttl.exchange");
    }
    @Bean
    public Queue delayTtlQueue() {
        return QueueBuilder.durable("demo.delay.ttl.queue")
                .withArgument("x-dead-letter-exchange", "demo.delay.consume.exchange")
                .withArgument("x-dead-letter-routing-key", "delay.consume")
                .build();
    }
    @Bean
    public Binding delayTtlBinding() {
        return BindingBuilder.bind(delayTtlQueue()).to(delayTtlExchange()).with("delay.ttl");
    }
    @Bean
    public DirectExchange delayConsumeExchange() {
        return new DirectExchange("demo.delay.consume.exchange");
    }
    @Bean
    public Queue delayConsumeQueue() {
        return QueueBuilder.durable("demo.delay.consume.queue").build();
    }
    @Bean
    public Binding delayConsumeBinding() {
        return BindingBuilder.bind(delayConsumeQueue()).to(delayConsumeExchange()).with("delay.consume");
    }

    // ----- 演示5: 延迟队列（插件） -----
    @Bean
    public CustomExchange delayPluginExchange() {
        Map<String, Object> args = new HashMap<>();
        args.put("x-delayed-type", "direct");
        return new CustomExchange("demo.delay.plugin.exchange", "x-delayed-message", true, false, args);
    }
    @Bean
    public Queue delayPluginQueue() {
        return QueueBuilder.durable("demo.delay.plugin.queue").build();
    }
    @Bean
    public Binding delayPluginBinding() {
        return BindingBuilder.bind(delayPluginQueue()).to(delayPluginExchange()).with("delay.plugin").noargs();
    }

    // ======================== 自定义容器工厂 ========================

    /**
     * 带重试机制的容器工厂
     *
     * 对应 application.yml 中的配置（这里用代码实现，效果等价）：
     *   spring.rabbitmq.listener.simple.retry.enabled: true
     *   spring.rabbitmq.listener.simple.retry.max-attempts: 3
     *   spring.rabbitmq.listener.simple.retry.initial-interval: 1000
     *   spring.rabbitmq.listener.simple.retry.multiplier: 2.0
     *   spring.rabbitmq.listener.simple.retry.max-interval: 10000
     *
     * 为什么用自定义工厂而不是 yml 全局配置？
     *   → 因为不同监听器需要不同的重试策略：
     *     - ManualAckListener：不需要重试，手动控制 ACK
     *     - RetryListener：需要自动重试，重试耗尽后进入死信队列
     *
     * 重试耗尽后的处理：RejectAndDontRequeueRecoverer
     *   → 拒绝消息且不重新入队（requeue=false）
     *   → 如果队列配置了死信交换机，消息会自动进入死信队列
     */
    @Bean("retryContainerFactory")
    public SimpleRabbitListenerContainerFactory retryContainerFactory(ConnectionFactory connectionFactory) {
        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(connectionFactory);
        factory.setAcknowledgeMode(org.springframework.amqp.core.AcknowledgeMode.AUTO);
        factory.setPrefetchCount(1);

        Map<Class<? extends Throwable>, Boolean> retryableExceptions = new HashMap<>();
        // 显式标记为 "直接拒绝" 的异常不参与重试，立刻进入死信流程。
        retryableExceptions.put(AmqpRejectAndDontRequeueException.class, false);
        SimpleRetryPolicy retryPolicy = new SimpleRetryPolicy(3, retryableExceptions, true, true);

        // 配置重试拦截器：
        //   - 普通业务异常：最多 3 次
        //   - AmqpRejectAndDontRequeueException：0 次重试，直接 reject(requeue=false)
        RetryOperationsInterceptor retryInterceptor = RetryInterceptorBuilder.stateless()
                .retryPolicy(retryPolicy)
                .backOffOptions(1000, 2.0, 10000)        // 初始间隔1s, 倍数2.0, 最大间隔10s
                .recoverer(new RejectAndDontRequeueRecoverer()) // 重试耗尽后拒绝消息（进入死信队列）
                .build();
        factory.setAdviceChain(retryInterceptor);

        return factory;
    }
}
