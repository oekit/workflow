# API 兼容口径

> **口径单源**：三档分级、breaking 定义、`since`（承诺起点）复算公式、嵌套模块边界与 `symbols` `remove` 纪律统一见 [`oekit/matrix-tools/docs/api-lifecycle-guide.md`](https://github.com/oekit/matrix-tools/blob/main/docs/api-lifecycle-guide.md)。

本仓按 oekit 的 api-lifecycle 治理清单管理导出面稳定性：根模块的
`api-lifecycle.yaml` 是声明面，根包 package doc（`doc.go`）的
`// 生命周期: <级别>` 标记是可执行面，`matrix-tools/scripts/api_lifecycle_gate.py`
在 CI 双向核对「清单 ↔ 包注释标记 ↔ 生产包集合」三处一致（新增包未登记 /
level 与标记不一致 / 标记缺失或重复 ⇒ 红），并开启 `--check-compat-doc`
核对本文承诺表与清单的 level / since 逐条一致。

## 三档定义

- **Experimental**：可随时改、删、拆，不承诺任何兼容；升级风险自负。适用于
  消费方为零、接口仍在演进，或测试辅助类的包。
- **Stable**：同一 minor 线内只允许 additive（新增导出符号、新增方法且给零值
  默认实现、新增错误值）；跨 minor 需要破坏性变更时，先走降级流程（降为
  Experimental + 公告）再改——降级是承诺的兑现方式，不是违约。
- **Deprecated**：本身仍按 Stable 兼容，但必须给替代符号与迁移路径；删除只
  发生在 minor 版本边界，且 CHANGELOG 必须带 BREAKING 段。

`breaking = 改已有导出符号的签名 / 改可观测语义 / 改默认值 / 删导出符号`。
修 bug（行为向文档已声明的语义收敛）不算 breaking。

## 本仓承诺

本仓是**单模块单包仓**：全部生产代码住模块根包 `.`（`doc.go` 承载包文档）。

| 包 | 级别 | since | 说明 |
|---|---|---|---|
| `.`（根包） | Experimental | v0.14.0 | 组合式流程编排框架（Pipe/Parallel/Async/Switch + Hook AOP + Future；消费方 0 仓；v0.13.0 起 UnboundedConcurrency 改非零哨兵 -1、NewAsync/NewParallel 对 0/非法负值构造期 panic、SwitchFlow.Run 启动快照分支表、Add 拒 nil Runnable；v0.14.0 起 Hook.After/HookManager.After 返回 error，After 失败与 panic 聚合上报） |

`since`（承诺起点）的口径 = **当前级别承诺的起点**：最后一次已公告 breaking
的**下一发布版**；从未 breaking 的包取首次落地的已发布版本。根包自 v0.1.0
首发落地，历史已公告 breaking 包括 v0.4.0（#84 After 改逆注册序、#82
取消豁免判据改测调用方 ctx）、v0.13.0（UnboundedConcurrency 改 -1 非零哨兵、
`NewAsync`/`NewParallel` 对 0/非法负值构造期 panic、`SwitchFlow.Run` 启动
瞬间快照分支表、各 Flow `Add` 拒 nil Runnable 构造期 panic）与 v0.14.0
（`Hook.After` 签名增加 error 返回值、`HookManager.After` 返回聚合 error，
After 失败/panic 不再静默丢弃，`Flow.Run` 按 #62 口径 join）。`since` 记
本波目标发布版本 v0.14.0。复算方法：

```sh
sha=$(git log --diff-filter=A --format=%H -- . | tail -1)
git tag --contains "$sha" --sort=v:refname | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' | head -1
```

## 分级依据（可复算）

消费方口径：oekit 工作区内除 workflow 自身外的全部 git 仓（含
matrix-tools/scripts/cross_org_consumers.json 登记的跨 org 候选），逐仓扫
HEAD 源码里 `github.com/oekit/workflow` 及其子包的 import（生产 import 与
`_test.go` 分列；`oekit/matrix.go` 的元数据字符串不算 import）；计数单位 =
消费方仓数 + import 文件数。

- **根包 `.`**：实测生产/测试消费方均为 **0 仓**。历史 breaking 密集
  （v0.3.7 `RunAsync` 取消兜底上抛 context 错误、v0.4.0 After 逆注册序 +
  #82 豁免判据收紧，均 CHANGELOG 公告；v0.13.0 起 `UnboundedConcurrency`
  改非零哨兵 -1、`NewAsync`/`NewParallel` 对 0/非法负值构造期 panic、
  `SwitchFlow.Run` 启动快照分支表、`Add` 拒 nil Runnable；v0.14.0 起
  `Hook.After`/`HookManager.After` 返回 error，After 失败与 panic 聚合上报），
  判据面尚在收敛；按口径书「生产消费方为零的包默认标 Experimental」定级，
  承诺起点记本波目标发布版本 v0.14.0。有生产下游接手时再按「消费方计数
  + 判据成熟度」两把尺评估晋升（级别变更 ⇒ since 更新为新级别生效的发布版本）。

Stable 承诺（本仓暂无）将覆盖：导出符号的存在性、签名、文档化的可观测
语义。不覆盖：未导出符号、内部实现、日志/错误文案的逐字措辞（除非 godoc
明确将其声明为契约）。

本波无 Deprecated 包，也无已标 `// Deprecated:` 的导出符号；清单的
`symbols` 段为空。

## 维护纪律

- 新增生产包 ⇒ 同步登记 `api-lifecycle.yaml` + 在 package doc 加标记，否则
  CI 的 API Lifecycle job 判红；
- 包定级变更（升/降级）⇒ 同步改清单、包注释标记与本文档（同一 PR）；
- 退役导出符号 ⇒ 源码标 `// Deprecated:` 并在清单 `symbols:` 段登记
  since/remove/reason/replacement，到期未删即门禁红；
- **台账与本文档同 PR 改**：任一包的 `since` / `level` 变更时，本文的承诺表
  必须同 PR 更新（registry#354 的教训）。
