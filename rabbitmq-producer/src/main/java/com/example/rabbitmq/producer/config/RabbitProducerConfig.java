package com.example.rabbitmq.producer.config;

import com.example.rabbitmq.producer.callback.ProducerConfirmCallback;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.HashMap;
import java.util.Map;

/**
 * 生产者 RabbitMQ 配置
 *
 * 职责：
 * 1. 注册 ConfirmCallback / ReturnsCallback 到 RabbitTemplate
 * 2. 声明所有演示用的交换机、队列、绑定关系
 */
@Configuration
public class RabbitProducerConfig {

    // ======================== 通用常量 ========================

    /** 演示1: 生产者可靠性（Confirm + Return） */
    public static final String RELIABILITY_EXCHANGE = "demo.reliability.exchange";
    public static final String RELIABILITY_QUEUE = "demo.reliability.queue";
    public static final String RELIABILITY_KEY = "reliability";

    /** 演示2: 手动 ACK（消费者端可靠性） */
    public static final String ACK_EXCHANGE = "demo.ack.exchange";
    public static final String ACK_QUEUE = "demo.ack.queue";
    public static final String ACK_KEY = "ack";

    /** 演示3: 消息顺序性 */
    public static final String ORDER_EXCHANGE = "demo.order.exchange";
    public static final String ORDER_QUEUE = "demo.order.queue";
    public static final String ORDER_KEY = "order";

    /** 演示4: 死信队列 + 重试 */
    public static final String DLX_NORMAL_EXCHANGE = "demo.dlx.normal.exchange";
    public static final String DLX_NORMAL_QUEUE = "demo.dlx.normal.queue";
    public static final String DLX_NORMAL_KEY = "dlx.normal";
    public static final String DLX_DEAD_EXCHANGE = "demo.dlx.dead.exchange";
    public static final String DLX_DEAD_QUEUE = "demo.dlx.dead.queue";
    public static final String DLX_DEAD_KEY = "dlx.dead";

    /** 演示5: 延迟队列（TTL + 死信方式） */
    public static final String DELAY_TTL_EXCHANGE = "demo.delay.ttl.exchange";
    public static final String DELAY_TTL_QUEUE = "demo.delay.ttl.queue";
    public static final String DELAY_TTL_KEY = "delay.ttl";
    public static final String DELAY_CONSUME_EXCHANGE = "demo.delay.consume.exchange";
    public static final String DELAY_CONSUME_QUEUE = "demo.delay.consume.queue";
    public static final String DELAY_CONSUME_KEY = "delay.consume";

    /** 演示5: 延迟队列（插件方式） */
    public static final String DELAY_PLUGIN_EXCHANGE = "demo.delay.plugin.exchange";
    public static final String DELAY_PLUGIN_QUEUE = "demo.delay.plugin.queue";
    public static final String DELAY_PLUGIN_KEY = "delay.plugin";

    // ======================== RabbitTemplate 配置 ========================

    /**
     * 自定义 RabbitTemplate，设置 Confirm 和 Return 回调
     *
     * 对应 application.yml 中的配置：
     *   publisher-confirm-type: correlated  → 使 ConfirmCallback 生效
     *   publisher-returns: true              → 使 ReturnsCallback 生效
     *   template.mandatory: true             → 消息无法路由时触发 return（而不是静默丢弃）
     */
    @Bean
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory,
                                          ProducerConfirmCallback callback) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        // 设置确认回调：消息到达交换机后触发
        template.setConfirmCallback(callback);
        // 设置退回回调：消息无法路由到队列时触发
        template.setReturnsCallback(callback);
        return template;
    }

    // ======================== 演示1: 可靠性 Confirm/Return ========================

    @Bean
    public DirectExchange reliabilityExchange() {
        return new DirectExchange(RELIABILITY_EXCHANGE);
    }

    @Bean
    public Queue reliabilityQueue() {
        return QueueBuilder.durable(RELIABILITY_QUEUE).build();
    }

    @Bean
    public Binding reliabilityBinding() {
        return BindingBuilder.bind(reliabilityQueue()).to(reliabilityExchange()).with(RELIABILITY_KEY);
    }

    // ======================== 演示2: 手动 ACK ========================

    @Bean
    public DirectExchange ackExchange() {
        return new DirectExchange(ACK_EXCHANGE);
    }

    @Bean
    public Queue ackQueue() {
        return QueueBuilder.durable(ACK_QUEUE).build();
    }

    @Bean
    public Binding ackBinding() {
        return BindingBuilder.bind(ackQueue()).to(ackExchange()).with(ACK_KEY);
    }

    // ======================== 演示3: 消息顺序性 ========================

    @Bean
    public DirectExchange orderExchange() {
        return new DirectExchange(ORDER_EXCHANGE);
    }

    @Bean
    public Queue orderQueue() {
        return QueueBuilder.durable(ORDER_QUEUE).build();
    }

    @Bean
    public Binding orderBinding() {
        return BindingBuilder.bind(orderQueue()).to(orderExchange()).with(ORDER_KEY);
    }

    // ======================== 演示4: 死信队列 + 重试 ========================

    @Bean
    public DirectExchange dlxNormalExchange() {
        return new DirectExchange(DLX_NORMAL_EXCHANGE);
    }

    /**
     * 死信演示的正常队列
     *
     * 关键配置参数：
     *   x-dead-letter-exchange:   指定死信交换机，当消息成为"死信"时转发到这个交换机
     *   x-dead-letter-routing-key: 死信转发时使用的路由键
     *
     * 消息成为死信的三种情况：
     *   1. 消费者 basicReject/basicNack 且 requeue=false
     *   2. 消息 TTL 过期
     *   3. 队列达到最大长度（x-max-length）
     */
    @Bean
    public Queue dlxNormalQueue() {
        return QueueBuilder.durable(DLX_NORMAL_QUEUE)
                .withArgument("x-dead-letter-exchange", DLX_DEAD_EXCHANGE)
                .withArgument("x-dead-letter-routing-key", DLX_DEAD_KEY)
                .build();
    }

    @Bean
    public Binding dlxNormalBinding() {
        return BindingBuilder.bind(dlxNormalQueue()).to(dlxNormalExchange()).with(DLX_NORMAL_KEY);
    }

    /** 死信交换机 —— 专门接收被拒绝/过期的消息 */
    @Bean
    public DirectExchange dlxDeadExchange() {
        return new DirectExchange(DLX_DEAD_EXCHANGE);
    }

    /** 死信队列 —— 存放死信消息，由专门的消费者处理 */
    @Bean
    public Queue dlxDeadQueue() {
        return QueueBuilder.durable(DLX_DEAD_QUEUE).build();
    }

    @Bean
    public Binding dlxDeadBinding() {
        return BindingBuilder.bind(dlxDeadQueue()).to(dlxDeadExchange()).with(DLX_DEAD_KEY);
    }

    // ======================== 演示5: 延迟队列（TTL + 死信方式） ========================

    @Bean
    public DirectExchange delayTtlExchange() {
        return new DirectExchange(DELAY_TTL_EXCHANGE);
    }

    /**
     * TTL 延迟队列 —— 消息在这里等待过期
     *
     * 关键配置参数：
     *   x-dead-letter-exchange:   消息过期后转发的交换机（即实际的消费交换机）
     *   x-dead-letter-routing-key: 转发时使用的路由键
     *
     * ⚠️ 不在这里设置 x-message-ttl（队列级TTL），而是通过消息属性设置 per-message TTL
     *     这样每条消息可以有不同的延迟时间
     *
     * 工作原理：
     *   生产者 → delay.ttl.exchange → delay.ttl.queue（没有消费者，消息等待过期）
     *   → 消息过期后成为死信 → delay.consume.exchange → delay.consume.queue → 消费者
     */
    @Bean
    public Queue delayTtlQueue() {
        return QueueBuilder.durable(DELAY_TTL_QUEUE)
                .withArgument("x-dead-letter-exchange", DELAY_CONSUME_EXCHANGE)
                .withArgument("x-dead-letter-routing-key", DELAY_CONSUME_KEY)
                .build();
    }

    @Bean
    public Binding delayTtlBinding() {
        return BindingBuilder.bind(delayTtlQueue()).to(delayTtlExchange()).with(DELAY_TTL_KEY);
    }

    /** 延迟消息的实际消费交换机 */
    @Bean
    public DirectExchange delayConsumeExchange() {
        return new DirectExchange(DELAY_CONSUME_EXCHANGE);
    }

    /** 延迟消息的实际消费队列 */
    @Bean
    public Queue delayConsumeQueue() {
        return QueueBuilder.durable(DELAY_CONSUME_QUEUE).build();
    }

    @Bean
    public Binding delayConsumeBinding() {
        return BindingBuilder.bind(delayConsumeQueue()).to(delayConsumeExchange()).with(DELAY_CONSUME_KEY);
    }

    // ======================== 演示5: 延迟队列（插件方式） ========================

    /**
     * 延迟消息交换机 —— 基于 rabbitmq_delayed_message_exchange 插件
     *
     * 相比 TTL + 死信方式的优势：
     *   1. 不需要额外的"等待队列"，直接在交换机层面延迟
     *   2. 每条消息可以设置不同的延迟时间（通过 x-delay 消息头）
     *   3. 消息不会真正进入队列直到延迟结束，避免了 TTL 方式的"后进先出"问题
     *
     * 参数说明：
     *   x-delayed-type: 底层交换机类型（direct/topic/fanout），决定路由规则
     */
    @Bean
    public CustomExchange delayPluginExchange() {
        Map<String, Object> args = new HashMap<>();
        args.put("x-delayed-type", "direct");
        return new CustomExchange(DELAY_PLUGIN_EXCHANGE, "x-delayed-message", true, false, args);
    }

    @Bean
    public Queue delayPluginQueue() {
        return QueueBuilder.durable(DELAY_PLUGIN_QUEUE).build();
    }

    @Bean
    public Binding delayPluginBinding() {
        return BindingBuilder.bind(delayPluginQueue()).to(delayPluginExchange()).with(DELAY_PLUGIN_KEY).noargs();
    }
}
