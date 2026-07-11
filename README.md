# 高并发秒杀系统 (Go)

基于 Go 语言实现的高并发秒杀系统，展示中级后端开发的核心能力：并发控制、缓存策略、分布式锁、消息队列、限流算法。

## 架构设计

```
用户请求
   │
   ▼
┌─────────────┐
│ 令牌桶限流    │  ← 第一层：全局限流，保护系统
└─────────────┘
   │
   ▼
┌─────────────┐
│ Redis 预减库存│  ← 第二层：原子 DECR，毫秒级响应
└─────────────┘
   │
   ▼
┌─────────────┐
│ 防重复下单    │  ← 第三层：Redis SET 标记已购买
└─────────────┘
   │
   ▼
┌─────────────┐
│ 分布式锁      │  ← 第四层：Redis SETNX 防并发冲突
└─────────────┘
   │
   ▼
┌─────────────┐
│ MySQL 乐观锁  │  ← 第五层：WHERE stock > 0 最终兜底
└─────────────┘
   │
   ▼
┌─────────────┐
│ Channel 消息队列│ ← 异步下单，削峰填谷
└─────────────┘
```

## 核心技术点

| 技术 | 实现 | 作用 |
|------|------|------|
| 令牌桶限流 | `limiter/limiter.go` | 控制 QPS，保护下游 |
| Redis 原子库存 | `DECR` 命令 | 高性能预减库存，无需加锁 |
| 分布式锁 | `SETNX + Lua 脚本` | 防止同一用户重复下单 |
| MySQL 乐观锁 | `WHERE stock > 0` | 防止超卖的最后一道防线 |
| Channel 消息队列 | 有缓冲 channel + 多 worker | 异步下单，削峰填谷 |
| 缓存预热 | 秒杀前库存加载到 Redis | 秒杀时不查数据库 |
| 优雅退出 | `signal + context` | 安全关闭，不丢消息 |

## 项目结构

```
seckill/
├── cmd/
│   └── main.go              # 入口，服务启动和优雅退出
├── internal/
│   ├── handler/
│   │   └── handler.go       # HTTP 接口层（Gin）
│   ├── service/
│   │   └── service.go       # 秒杀核心业务逻辑
│   ├── limiter/
│   │   └── limiter.go       # 令牌桶 + 漏桶限流器
│   ├── lock/
│   │   └── lock.go          # Redis 分布式锁
│   ├── mq/
│   │   └── mq.go            # Channel 消息队列
│   └── model/
│       └── model.go         # 数据模型
├── benchmark/
│   └── benchmark.go         # 压测脚本
├── config/
│   └── seckill.sql          # 建表 SQL
└── README.md
```

## 快速开始

### 前置条件

- Go 1.21+
- MySQL 8.0+
- Redis 6.0+

### 1. 初始化数据库

```bash
mysql -u root -p < config/seckill.sql
```

### 2. 修改配置

编辑 `cmd/main.go` 中的数据库连接信息：

```go
dsn := "root:你的密码@tcp(127.0.0.1:3306)/seckill?charset=utf8mb4&parseTime=True&loc=Local"
```

### 3. 启动服务

```bash
go run cmd/main.go
```

### 4. 测试接口

```bash
# 健康检查
curl http://localhost:8080/health

# 查询库存
curl "http://localhost:8080/api/stock?product_id=1"

# 秒杀
curl -X POST http://localhost:8080/api/seckill \
  -H "Content-Type: application/json" \
  -d '{"user_id":1001,"product_id":1}'
```

### 5. 压测

```bash
# 先启动服务，再运行压测
go run benchmark/benchmark.go
```

## 秒杀流程详解

秒杀接口 `POST /api/seckill` 经过 **7 层防护**：

1. **令牌桶限流**：全局限流，超过 QPS 的直接返回 429
2. **时间校验**：检查秒杀是否在有效时间内
3. **Redis 预减库存**：用 `DECR` 原子操作扣库存，库存 < 0 直接拒绝
4. **防重复下单**：检查 Redis 中该用户是否已购买
5. **分布式锁**：`SETNX` 防止并发写入导致超卖
6. **MySQL 乐观锁**：`WHERE stock > 0` 作为最终兜底
7. **异步下单**：抢到资格后，通过 channel 消息队列异步写订单

## 面试亮点

- **GMP 调度实践**：多 worker goroutine 消费 channel，展示对 GMP 模型的理解
- **Channel 底层**：用有缓冲 channel 做消息队列，展示对环形队列的理解
- **内存逃逸**：消息通过值传递而非指针，减少堆分配
- **缓存策略**：Redis 预热 + 原子操作，解决缓存穿透/击穿/雪崩
- **分布式锁**：SETNX + Lua 脚本原子释放，防止死锁
- **优雅退出**：signal 监听 + context 取消 + WaitGroup 等待

## License

MIT
