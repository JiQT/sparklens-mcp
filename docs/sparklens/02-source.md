# 02 · 源码走读与设计取舍

## 1　从一次点击走到 Spark 事件日志

~~~text
React 选应用、参数、阶段或调查重点
  → POST /api/investigate
  → FastAPI 校验请求，创建进程内 MCP Client
  → LangGraph 管理候选队列、证据、终止条件
  → MCP list_applications / analyze_performance_regression / list_stages
  → MCP analyze_data_skew / list_stage_tasks / get_job_bottlenecks
  → Spark REST Client → Spark History Server → HDFS 事件日志
  ← 返回结构化证据、规则结论、可选模型解释与调查记录
~~~

上游 Kubeflow 提供 MCP 生命周期、工具装饰器、Spark REST 客户端、生成的 API 模型和 19 个原始工具。项目新增 2 个只读工具、调查图、前后端和评测入口。总数 21。直接调用历史工具无需启动 Web，网页使用进程内 MCP 传输，便于在同一调试进程里查看参数。

## 2　断点路线

下表相对仓库目录，Python 源码统一位于 `src/spark_history_mcp/`。行号对应此次交付版本，后续修改请用方法名搜索。

| 顺序 | 文件和入口 | F9 暂停后查看 |
| --- | --- | --- |
| 1 | `studio/web.py:72 run` | 参数、provider、是否指定阶段 |
| 2 | `studio/agent.py:148 investigate` | 应用、调查重点和预算 |
| 3 | `studio/agent.py:153 history` | scope 如何分离预热与测量 |
| 4 | `tools/tools.py:951 analyze_performance_regression` | 同一个 History Server 的客户端选择 |
| 5 | `diagnostics/history.py:107 analyze_history` | 候选应用、排除原因和有效样本 |
| 6 | `diagnostics/history.py:12 measure` | Job 时间戳、Stage 去重与指标汇总 |
| 7 | `diagnostics/history.py:64 compare` | times、center、mad、cutoff |
| 8 | `studio/agent.py:181 profile` | 候选阶段的体量和任务数量 |
| 9 | `studio/agent.py:227 choose` | 规则或模型选择及合法性检查 |
| 10 | `studio/agent.py:254 inspect_stage` | 选定 ID、尝试编号、报告及分区明细 |
| 11 | `tools/tools.py:978 analyze_data_skew` | 成功 Task 的分页及预期数量 |
| 12 | `diagnostics/data_skew.py` 和 `interpret.py` | ratios、hot、slow、优先级和建议 |
| 13 | `studio/agent.py:311 stop_reason` | 是否循环、是否命中预算 |
| 14 | `studio/agent.py:327 finish` | 全应用 GC、证据摘要和模型失败回退 |
| 15 | `studio/models.py:18 ask` | 只看脱敏后的 evidence，避免展开 API 密钥 |

演示时在 `inspect_stage` 计算出 stage 后设置条件 `stage == 4`，再进入 `data_skew.py` 的分区循环设置 `task.partition_id == 13`。手动指定阶段将跳过模型选阶段，便于固定路径。网页只打开一次也会自动调查默认样本。

## 3　P4 历史退化检测

### 3.1 样本选择和时间口径

`analyze_performance_regression` 接收 app_id，支持 window、threshold_pct、baseline_name、job_group、baseline_group、server。默认窗口 7，允许 3 到 30。自定义基准名字只用于明确可比的实验组，不能随意混合不同业务。

候选限定在同一服务，匹配名称和 Spark 版本字段，只考虑目标开始前已结束的运行，每个应用取接口返回的首个尝试。按结束时间倒序最多检查两倍窗口数，收足窗口后停止。无成功组、包含失败 Job、时间解析失败或时间倒置时排除，并记录原因。未自动校准输入规模、集群规格和代码版本。普通同名运行仍需确认业务语义。

- 普通应用使用 Application attempt 的 duration。会包含初始化。先验证 Job 的合法性。
- P1-10 显式将 skew、serial、baseline 对应到 baseline 应用族，分别选取实际测量组，排除 warmup。组耗时为最晚结束减最早提交。并行 Job 的重叠区间仅计一次。
- 指标以对应 Job 引用的 Stage ID 为集合，取各 Stage 最新成功尝试，统计输入记录、Shuffle 字节、累计 Executor 时间、GC、磁盘溢写、Task 数。累计 Executor 时间包括并发执行，不等于墙钟时长。基准指标为零时百分比返回 null。

### 3.2 为什么这次是 watch

~~~text
历史毫秒数（按时间）  706  536  664  667  688  619  625
中位数                664
绝对偏差中位数 MAD     39
P95 最近秩             706
相对阈值线             664 × 1.20 = 796.8 ms
波动保护线             664 + 3 × 1.4826 × 39 = 837.4642 ms
最终告警线             max(796.8, 837.4642) = 837.4642 ms
当前                  806 ms，变化 +21.39%
~~~

`regressed` 表示达到两条线中较高的一条。`watch` 表示达到相对阈值但还未越过波动线。`within_threshold` 表示未触发。样本不足 3 个返回 `insufficient_history`，目标本身无效返回 `invalid_target`。P95 采用最近秩，仅作展示。七个样本时它恰好为最大值。MAD 保护线是实验启发式规则，不能解释成已校准的置信概率。

原 P1-10 的 814 ms 与 991 ms 计量的是 Python 侧 collect 操作，增幅 21.74%。P4 的 664 ms 与 806 ms 计量 Spark Job 组，增幅 21.39%。分别在自身口径内比较。

### 3.3 如何验证确实能触发退化

保持上述七个历史样本，在单元测试中将当前耗时换为 838 ms。结果为 regressed。真实倾斜作业只有 watch，838 ms 是人工边界用例。直接在 PyCharm 运行 `tests/unit/test_sparklens.py` 的 `test_mad`，观察三组输入的判定。

## 4　P5 自主调查图

状态流为 `history → profile → choose → inspect → (choose 或 finish)`。图由 LangGraph StateGraph 构建。模型仅参与候选阶段选择和解释。限制模型可决定的动作范围，可以减少无关查询和不受控访问。

- history 确认应用并构建历史比较。profile 读取完成的 Stage，按最新成功尝试去重。正常情况下只调查目标组对应的阶段。
- 自动排序优先考虑至少五个 Task、存在 Shuffle、Shuffle 行数较高、累计执行时间较长的阶段。显式指定 Stage 时直接限制候选为该阶段。
- 本地模式取队首。云模型看到前八个候选的数值摘要和上一轮证据，返回 JSON 整数 stage。校验真实整数和白名单，拒绝布尔值、未授权阶段、错误结构。已检查阶段移出队列。
- inspect 调用 P3。成功分区最多 500 且证据充足时再读取明细用于绘图。此限制仅针对页面明细，底层诊断仍按每页 500 条读取并在内存汇总。
- 自动模式定位到需调查的热点即可停止。历史模式继续查其他候选。指定 Stage 只查一次。队列耗尽或达到预算即停。默认最多 3 个阶段，上限 6 个。单次工具调用和整轮调查分别设置 75 秒与 150 秒异步时限；底层同步请求可能延迟取消。
- finish 按调查重点调用 get_job_bottlenecks，返回全应用 GC 和溢写阶段，含预热。规则结论与模型建议分栏。模型不可直接发 SQL 或接受任意工具名。工具只读属性还需要实际实现和访问控制配合。
- 调查路径保存已成功执行的工具与理由，warnings 包含降级说明。当前请求内保留状态，刷新后没有服务端持久会话。报告需要用户导出。

**真实样本路径**　先确认应用，随后计算历史统计，列出 6 个完成阶段，筛选正式组的 3 个候选，选择 Stage 4。读取 16 个 Task，定位分区 13，复核全应用资源后停止。该路径的 6 次 MCP 调用与模型 HTTP 调用分开计数。

## 5　P6 页面与模型适配

`studio-ui/app.jsx` 是 React 源码，`ui.css` 为样式。Trend 展示历史和阈值，Distribution 切换记录数、字节数和执行时间，Report 对应调查结果。静态构建文件由 FastAPI 在本机提供，无需从 CDN 加载代码。不要手改压缩后的 ui.js。

`GET /api/apps` 最多列出 500 个已完成应用、MCP 工具数量和模型是否可用。`POST /api/investigate` 接受结构化参数，拒绝未知字段。页面只允许回环主机并对 POST 校验同源和自定义请求头。没有用户认证、租户隔离、并发配额或审计留存，不宜开放公网。

`studio/models.py` 只连接两个固定服务，使用 Chat Completions 消息结构，不接受前端传入的凭据或地址。模型返回文本仅作为文字显示。默认离线，禁用工作台进程的常规 LangSmith 跟踪。模型密钥、余额和实际端点需自行具备。本次只验证请求构造、模拟响应、超时和非法规划回退。

## 6　P7 验收和限制

`local_debug/evaluate_studio.py` 通过只读 MCP 重新读取数据。P1-10 的 9 个样本用于检查分区类型；自动模式不得依靠预先提供的热点 ID；P3-7 的 30 个正式 Shuffle 阶段与本地独立采集记录比对分区数、记录数峰值及中位数；ODS 验证负耗时剔除。

本次实测通过 339 个 pytest 测试，另有 45 个子测试和一条上游 EMR 弃用警告。独立启动测试语料的 History Server，两个诊断工具各用两种 HTTP 协议模式验证，4 项通过。浏览器复核 Stage 13、Stage 20、错误阶段、导出和窄屏布局。全量上游 E2E、完整 pre-commit、云模型真实请求和多用户压力测试不在本次通过范围内。

样本复用导致验证并非独立盲测。下一步可在新的业务日期上采集多规模作业，按作业版本、输入量和资源分层，标记已知根因后计算精确率、召回率及误告警率。
