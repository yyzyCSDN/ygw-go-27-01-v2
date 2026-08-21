# PipelineFlow

PipelineFlow 是一个租户感知的事件管道 broker 控制面：主题与分区注册、追加式 journal、
消费组 offset 与 lag、保留策略扫描、副本 generation/gap 门禁、分区租约、延迟重试调度、
可观测聚合，以及一个嵌入式 Web 控制台（主题/消费者/节点页面）。

运行 `go run ./cmd/pipelineflow` 后打开 `http://127.0.0.1:8080/console/`。

clean tree 在题目设计前冻结；所有题目只注入 Go 生产代码缺陷，前端页面仅作真实运行入口。
