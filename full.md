目标：

一个高性能、可扩展、支持 TTL 结果缓存 + 去重窗口 + Context 取消的幂等执行 SDK。

⸻

一、项目目标

1.1 背景

在高并发场景下，同一个 key 的请求可能同时触发：
•	缓存击穿
•	重复下单
•	重复调用第三方接口
•	重复任务执行

我们希望实现：
•	同 key 同时只执行一次
•	其他请求等待结果
•	可选 TTL 结果缓存
•	支持 Context 取消
•	可选自动过期清理
•	可观测性（命中率/执行次数）

⸻

二、整体架构

User Code
↓
Idempotent.Do(key, fn)
↓
Call Manager
↓
Active Call Map (in-flight)
↓
Optional Result Cache (TTL)

核心模块：
•	call 管理
•	key -> call 映射
•	TTL 结果缓存
•	清理协程
•	指标统计

⸻

三、核心数据结构设计

3.1 Call 结构

type call struct {
done    chan struct{}
result  any
err     error
start   time.Time
}

说明：
•	done：关闭即广播
•	result/err：执行结果
•	start：可用于统计执行时间

⸻

3.2 Result Cache Entry

type cacheEntry struct {
result    any
err       error
expireAt  int64
}

说明：
•	expireAt：UnixNano，减少 time.Time 分配

⸻

3.3 Manager 结构

type Manager struct {
mu        sync.Mutex
calls     map[string]*call
cache     map[string]*cacheEntry
ttl       time.Duration
cleaner   *time.Ticker
metrics   Metrics
}


⸻

四、对外 SDK 设计

4.1 构造函数

func New(opts ...Option) *Manager

支持选项：
•	WithTTL(duration)
•	WithCleanerInterval(duration)
•	WithMetrics(enabled bool)

⸻

4.2 核心 API

func (m *Manager) Do(
ctx context.Context,
key string,
fn func(context.Context) (any, error),
) (any, error)

语义：
•	同 key 并发只执行一次
•	其他等待结果
•	若 TTL > 0 且命中缓存，直接返回

⸻

4.3 可选 API

func (m *Manager) Forget(key string)
func (m *Manager) Stats() Stats


⸻

五、执行流程详解

5.1 调用流程（带 TTL）
1.	进入 Do
2.	若 TTL 启用：
•	检查 cache
•	若未过期 → 直接返回
3.	加锁
4.	检查 calls 中是否存在 key
•	存在 → 获取 call，解锁，等待 done
•	不存在 → 创建 call，写入 map，解锁，执行 fn

⸻

5.2 执行 fn

执行 fn 后：
1.	设置 call.result / call.err
2.	若 TTL > 0：
•	写入 cache
3.	关闭 call.done
4.	加锁删除 calls[key]
5.	返回结果

⸻

5.3 等待方逻辑

等待：

select {
case <-call.done:
return call.result, call.err
case <-ctx.Done():
return nil, ctx.Err()
}

注意：
•	ctx 取消只影响等待方
•	不影响真正执行方

⸻

六、清理策略

6.1 TTL 清理协程

若启用 TTL：
•	每 N 秒扫描 cache
•	删除 expireAt < now 的条目

优化：
•	分段清理
•	每次最多删除 X 个

⸻

七、并发安全策略
•	calls 和 cache 共享一个 mutex
•	读 cache 也需加锁（避免 map 并发写）
•	可升级为 RWMutex
•	或分片（sharding）减少锁竞争

⸻

八、性能优化策略

8.1 分片优化（进阶）

将 calls 和 cache 按 hash(key)%N 分为多个 shard：

type shard struct {
mu    sync.Mutex
calls map[string]*call
cache map[string]*cacheEntry
}

优势：
•	降低锁竞争
•	适合高 QPS

⸻

8.2 减少分配
•	使用 UnixNano 存过期时间
•	call.done 使用 chan struct{}
•	避免 time.After（会创建 timer）

⸻

九、错误处理策略
•	fn panic → recover 并返回 error
•	TTL 是否缓存 error 可配置
•	支持 OnlyCacheSuccess 选项

⸻

十、指标设计

Stats：

type Stats struct {
TotalCalls      uint64
SharedHits      uint64
CacheHits       uint64
Executions      uint64
}

可用于：
•	命中率
•	减压比例

⸻

十一、完整使用示例

mgr := idempotent.New(
idempotent.WithTTL(2*time.Second),
)

result, err := mgr.Do(ctx, "user:123", func(ctx context.Context) (any, error) {
return queryUserFromDB(123)
})

效果：
•	同时 100 个请求 → 只执行一次 DB 查询
•	2 秒内再次请求 → 直接走缓存

⸻

十二、测试策略

12.1 并发测试
•	1000 goroutine 同时 Do 同 key
•	确保 fn 只执行 1 次

12.2 TTL 测试
•	设置 TTL 1s
•	1s 内命中
•	1s 后重新执行

12.3 Context 取消
•	等待方取消
•	执行方仍完成

⸻

十三、Benchmark 设计

对比：
•	无 singleflight
•	官方 singleflight
•	本库（含 TTL）

测试：
•	QPS
•	平均延迟
•	锁竞争比例

⸻

十四、边界情况
•	fn 执行时间过长
•	ctx 超时
•	TTL 设置为 0
•	key 为空
•	高并发 map 扩容

⸻

十五、未来扩展
•	分布式版本（Redis 锁）
•	支持 Key 级限流
•	支持结果大小限制
•	支持异步模式（Fire-and-forget）

⸻

十六、目录结构建议

idempotent/
├── manager.go
├── call.go
├── cache.go
├── options.go
├── stats.go
├── shard.go (可选)
├── manager_test.go
└── benchmark_test.go


⸻

十七、总结

这是一个：
•	体量小
•	实现清晰
•	可扩展
•	工程价值高
•	1 天内可完成 MVP
•	可写高质量 benchmark 和 README 的组件