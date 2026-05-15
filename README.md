<div align="center">

# 2026 RabbitMQ 教程: 基于 Spring Boot 的 RabbitMQ 入门与核心特性实战

<p>
  <img src="https://img.shields.io/badge/Open%20Source-Learning%20Project-2ea44f?style=for-the-badge" alt="Open Source Learning Project" />
  <img src="https://img.shields.io/badge/Java-17-ED8B00?style=for-the-badge&logo=openjdk&logoColor=white" alt="Java 17" />
  <img src="https://img.shields.io/badge/Spring%20Boot-3.2.5-6DB33F?style=for-the-badge&logo=springboot&logoColor=white" alt="Spring Boot 3.2.5" />
  <img src="https://img.shields.io/badge/RabbitMQ-3.12-FF6600?style=for-the-badge&logo=rabbitmq&logoColor=white" alt="RabbitMQ 3.12" />
  <img src="https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white" alt="Docker Compose" />
</p>

<p>
  <img src="https://skillicons.dev/icons?i=java,spring,docker" alt="Java Spring Docker" />
</p>

<p>
  一个面向 Java / Spring Boot 开发者的 <b>RabbitMQ 教程项目</b>。<br />
  目标不是只讲概念，而是让你把 RabbitMQ <b>在本地跑起来、调起来、看明白</b>。
</p>

</div>

## 项目定位

如果你在 GitHub 搜这些内容，这个项目就是为这些场景准备的：

- RabbitMQ 教程
- RabbitMQ 入门项目
- Spring Boot RabbitMQ 示例
- RabbitMQ 死信队列 demo
- RabbitMQ 延迟队列实战
- RabbitMQ 手动 ACK / 消息重试 / 消息可靠性

这个项目适合：

- 想在 2026 年快速上手 RabbitMQ 的初学者
- 想系统理解 RabbitMQ 核心机制的 Java 开发者
- 想找一个可以直接运行、直接调接口、直接观察日志的 Spring Boot RabbitMQ 示例项目的人

## 你能学到什么

- 生产者消息可靠性：`ConfirmCallback`、`ReturnsCallback`
- 消费者可靠性：手动 `ACK / NACK / REJECT`
- 消息顺序性与预取控制：`prefetch`
- 死信队列：`Dead Letter Exchange / Dead Letter Queue`
- 消费失败重试：本地重试 + 死信兜底
- 延迟队列：TTL + 死信方案、`x-delayed-message` 插件方案

## 技术栈

- Spring Boot 3.2.5
- JDK 17
- RabbitMQ 3.12
- Docker / Docker Compose

## 快速导航

- [快速开始](#快速开始)
- [演示列表](#演示列表)
- [项目结构](#项目结构)
- [核心配置速查](#核心配置速查)

下面这部分就是使用手册：先启动 RabbitMQ，再启动 Producer / Consumer，然后用 `curl` 一条条验证不同特性。

## 快速开始

### 1. 启动 RabbitMQ

```bash
docker-compose up -d
```

启动后可访问管理界面：http://localhost:15672（账号 `guest` / `guest`）

### 2. 启动服务

在 IDEA 中用 JDK 17 启动两个服务（先启动 Producer，再启动 Consumer）：

| 服务 | 端口 | 模块 |
|------|------|------|
| 生产者 | 8081 | rabbitmq-producer |
| 消费者 | 8082 | rabbitmq-consumer |

### 3. 调接口看效果

每个接口调用后观察**生产者控制台**和**消费者控制台**的日志输出。

---

## 演示列表

### 演示1: 生产者消息可靠性（Confirm + Return）

> 对应配置：`publisher-confirm-type: correlated`、`publisher-returns: true`

```bash
# 正常发送 → 观察 ConfirmCallback(ack=true)
curl -X POST "http://localhost:8081/api/confirm/send?msg=hello"

# 发到不存在的交换机 → 观察 ConfirmCallback(ack=false)
curl -X POST "http://localhost:8081/api/confirm/send-fake-exchange?msg=hello"

# 发到不存在的路由键 → 观察 ReturnCallback（消息被退回）
curl -X POST "http://localhost:8081/api/confirm/send-fake-routing?msg=hello"
```

### 演示2: 消费者手动 ACK

> 对应配置：`acknowledge-mode: manual`

```bash
# 处理成功 → channel.basicAck
curl -X POST "http://localhost:8081/api/ack/success?msg=ok"

# 处理失败，重新入队 → channel.basicNack(requeue=true) （会死循环，CPU 直接爆满：需要在 rabbitMQ 中删除消息或者队列）
curl -X POST "http://localhost:8081/api/ack/fail-requeue?msg=retry-me"

# 处理失败，拒绝消息 → channel.basicReject(requeue=false)
curl -X POST "http://localhost:8081/api/ack/fail-reject?msg=reject-me"
```

### 演示3: 消息顺序性

> 对应配置：`prefetch: 1`、`concurrency: 1`

```bash
# 连续发送 10 条消息，观察消费者日志是否按 1,2,3... 顺序消费
curl -X POST "http://localhost:8081/api/order/send?count=10"
```

### 演示4: 死信队列 + 重试

> 对应配置：自定义 `retryContainerFactory`（maxAttempts=3, 指数退避）
> 队列参数：`x-dead-letter-exchange`、`x-dead-letter-routing-key`

```bash
# 消费者故意抛异常 → 本地重试 3 次 → 全部失败后进入死信队列
curl -X POST "http://localhost:8081/api/dead-letter/retry?msg=will-retry"

# 消费者直接拒绝 → 不重试，直接进入死信队列
curl -X POST "http://localhost:8081/api/dead-letter/reject?msg=will-reject"

# 带 TTL 的消息 → 过期后自动进入死信队列（但是现在不会过期，需要配合延迟队列）
curl -X POST "http://localhost:8081/api/dead-letter/ttl?msg=will-expire&ttlMs=5000"
```

### 演示5: 延迟队列

> 两种实现方式对比：TTL + 死信交换机 vs delayed-message-exchange 插件

```bash
# 方式一：TTL + 死信方式（10秒后观察消费者日志）
curl -X POST "http://localhost:8081/api/delay/ttl?msg=delayed&delayMs=10000"

# 方式二：插件方式（10秒后观察消费者日志）
curl -X POST "http://localhost:8081/api/delay/plugin?msg=delayed&delayMs=10000"
```

---

## 项目结构

```
rabbit-mq-learn/
├── docker-compose.yml              # RabbitMQ 容器（带 management + delayed 插件）
├── Dockerfile.rabbitmq             # 自定义镜像
├── pom.xml                         # 父 POM (Spring Boot 3.2.5 + JDK 17)
│
├── rabbitmq-producer/              # 生产者服务 (端口 8081)
│   └── src/main/java/.../producer/
│       ├── config/
│       │   └── RabbitProducerConfig.java    # 交换机/队列声明 + RabbitTemplate 回调注册
│       ├── callback/
│       │   └── ProducerConfirmCallback.java # ConfirmCallback + ReturnsCallback 实现
│       └── controller/
│           ├── ConfirmController.java       # 演示1: Confirm + Return
│           ├── AckController.java           # 演示2: 手动 ACK
│           ├── OrderController.java         # 演示3: 消息顺序性
│           ├── DeadLetterController.java    # 演示4: 死信 + 重试
│           └── DelayController.java         # 演示5: 延迟队列
│
└── rabbitmq-consumer/              # 消费者服务 (端口 8082)
    └── src/main/java/.../consumer/
        ├── config/
        │   └── RabbitConsumerConfig.java    # 队列声明 + 自定义重试容器工厂
        └── listener/
            ├── ConfirmListener.java         # 演示1: 接收消息
            ├── ManualAckListener.java       # 演示2: basicAck/Nack/Reject
            ├── OrderListener.java           # 演示3: 顺序消费
            ├── DeadLetterListener.java      # 演示4: 重试/拒绝 → 进死信
            ├── DlqListener.java             # 演示4: 死信消费者
            └── DelayListener.java           # 演示5: TTL延迟 + 插件延迟
```

## 核心配置速查

### 生产者端（rabbitmq-producer/src/main/resources/application.yml）

| 配置项 | 值 | 说明 |
|--------|-----|------|
| `publisher-confirm-type` | `correlated` | 异步确认消息是否到达交换机 |
| `publisher-returns` | `true` | 消息无法路由到队列时退回给生产者 |
| `template.mandatory` | `true` | 配合 publisher-returns 使用 |

### 消费者端（rabbitmq-consumer/src/main/resources/application.yml）

| 配置项 | 值 | 说明 |
|--------|-----|------|
| `acknowledge-mode` | `manual` | 手动确认，生产环境必用 |
| `prefetch` | `1` | 每次只预取1条，实现公平分发 |
| `concurrency` | `1` | 初始消费者线程数 |
| `max-concurrency` | `5` | 最大消费者线程数（动态扩容） |
| `retry.enabled` | 自定义工厂 | 本地重试（代码配置，非 yml 全局） |
| `retry.max-attempts` | `3` | 最大尝试次数（1次正常 + 2次重试） |
| `retry.initial-interval` | `1000` | 首次重试间隔 1s |
| `retry.multiplier` | `2.0` | 指数退避倍数 |
| `retry.max-interval` | `10000` | 最大重试间隔 10s |
