# 评测门禁失败

- **告警**：`owner=data-ops`（与平台/模型开发协同），`EvalGateFailed`
- **先看**：`ops.eval_report` 最近报告与 metrics、`make gate` 输出、`make badcases`
- **判据**：先确认是检索退化、索引批次变化、embedding/judge 模型变化，还是语料/金标问题；
  不要把阈值临时调低当作修复。
- **处置**：
  1. 查 trace/replay 定位坏例；
  2. 评估是否回滚索引/模型/调整参数；
  3. 需要改门槛或金标语料时走业务评审，不单方面改 `gate.yaml`。
