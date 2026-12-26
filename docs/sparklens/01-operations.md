# 01 · SparkLens AI 操作手册

**适用环境**　Windows、PyCharm、PowerShell、WSL2、Spark 3.5.10、Python 3.12。所有案例使用银行信贷模拟数据。代码当前保存在本机工作区。以下操作不需要 Git 提交。

## 1　第一次启动

在 PyCharm 打开已有项目，按 **Alt + F12** 进入 Terminal。看到 `PS` 就可以执行下面的 PowerShell 命令。如果提示符为 `>>>`，请切换到 Terminal。

~~~powershell
Set-Location H:\SparkLens-AI\upstream\mcp-apache-spark-history-server
$env:Path = "H:\SparkLens-AI\runtime\uv;$env:Path"
uv --version
uv sync --locked --inexact
curl.exe -fsS -o NUL -w "%{http_code}" http://localhost:18080/api/v1/applications
~~~

返回 200 时直接启动页面。若无法连接，先在单独终端进入 WSL。

~~~powershell
wsl -d SparkLens-Ubuntu
~~~

在 Ubuntu 里运行以下命令。

~~~bash
bash /mnt/h/SparkLens-AI/infrastructure/resume.sh
~~~

出现 `SPARKLENS_READY` 后保留该窗口，在 PowerShell 中执行以下命令。

~~~powershell
uv run --locked sparklens-studio
~~~

打开 [本地调查台](http://127.0.0.1:18765)。保持该终端运行，按 Ctrl + C 停止。浏览器页面默认使用本地规则。MCP Server 与 FastAPI 在同一进程内通信，无需另开 18888 端口。React 页面已构建，日常使用无需安装 Node。

## 2　五分钟演示路线

1. 选择 `P1-10 installment skew`。本轮验收 ID 为 `app-20261226035135-0007`。选择“自动调查”和“本地规则”，在“调查参数”保留历史窗口 7、相对阈值 20、Stage 留空。
2. 点击“开始调查”。查看七次基线、告警线、分区柱状图与调查路径。当前样本中位数 664 ms，本次 806 ms，变化 +21.39%，状态为“需观察”。Stage 4 的分区 13 读取了 615,240 条，热点占比 51.27%。
3. 把分区指标切换为“执行时间”。分区 13 执行 207 ms，超过中位数 160 ms。向下查看任务证据和全应用 GC。点击“导出 JSON”保留原始结果。
4. 切换到 `P3-7 bank installment skew comparison`，本轮 ID 为 `app-20261226045401-0009`。展开“调查参数”，先指定 Stage 13，再指定 Stage 20，各点一次“开始调查”。两次均为 16 个分区，最大读取量从 600,960 条降至 40 条。历史不足只影响应用级对比。
5. 手动查看 Stage 17 和 18，分别对应加盐后的第一次交换和最终合并。Stage 18 全部只读 116 条，仍可触发比例规则。读数结合绝对耗时解释。
6. 选择 `P1-8 bank ODS day` 的 `app-20261224104341-0000`，留空 Stage。历史运行有 1 次时间倒置，导出的 `history.excluded.negative_job_time` 应为 1。新跑同名作业会改变样本数量。

Stage 编号只对应本次事件日志。重新运行实验后请查看 `reports\p3-7\时间戳\summary.json` 的 `runs[].shuffle_stages`。P3-7 的自动模式可以选到预热阶段，方案复核请指定正式测量的 Stage。

## 3　切换 DeepSeek 和 OpenAI

**方式一，用户级配置文件（推荐）**　运行 `notepad "$HOME\.config\sparklens\config.toml"`，在英文双引号内填写需要启用的密钥。文件使用 UTF-8，明文保存在当前用户目录，禁止上传或共享。第一次更新代码后重启调查台，后续修改文件只需保存并点击页面“刷新”，再选择对应模型。环境变量逐项优先；配置无效时查看服务终端提示。

~~~toml
[openai]
api_key = ""
model = "gpt-4.1-mini"

[deepseek]
api_key = ""
model = "deepseek-flash"
~~~

**方式二，临时环境变量**　先停止服务，在同一 PowerShell 会话中按需配置。命令使用隐藏输入，避免把明文写入命令历史。只配置一个也能使用。密钥会进入当前进程环境，勿截图或写进源码、Git、调试日志。

~~~powershell
$env:DEEPSEEK_API_KEY = [System.Net.NetworkCredential]::new('', (Read-Host 'DeepSeek key' -AsSecureString)).Password
$env:DEEPSEEK_MODEL = 'deepseek-flash'
$env:OPENAI_API_KEY = [System.Net.NetworkCredential]::new('', (Read-Host 'OpenAI key' -AsSecureString)).Password
$env:OPENAI_MODEL = 'gpt-4.1-mini'
uv run --locked sparklens-studio
~~~

刷新浏览器后选模型并手动开始调查。首次建议选一个明确的 Stage，验证总结请求。再留空 Stage 验证模型选阶段。查看 JSON 的 `request.provider`、`trace`、`model_text` 和 `warnings`。无密钥时选项禁用。模型规划返回越界 ID、无效 JSON 或请求失败，自动切换到本地规则并给出提示。若只有总结失败，保留规则结论。

每次云调查最多请求模型“检查阶段上限 + 1”次，可能计费。外发内容包含阶段编号、分区编号、耗时、体量、变化比例和信号等摘要，不主动发送数据库记录、完整事件日志、应用名或 SQL。即使如此，指标也可能敏感，使用真实银行数据时先落实授权。本版本只在本机回环地址运行，不提供多用户鉴权。

结束后 Ctrl + C，在当前 PowerShell 执行以下命令清除密钥。

~~~powershell
Remove-Item Env:DEEPSEEK_API_KEY, Env:OPENAI_API_KEY -ErrorAction SilentlyContinue
~~~

本次验收没有可用云密钥，两个提供商均完成模拟接口测试。实际账户的模型访问权限、余额和网络连通性需在配置后确认。接口参考 [DeepSeek 文档](https://api-docs.deepseek.com/) 和 [OpenAI Chat Completions](https://platform.openai.com/docs/api-reference/chat/create)。

## 4　调试、接口与回放

在 PyCharm 建立 Python 运行配置，选择“模块名称” `spark_history_mcp.studio.web`，解释器选择项目 `.venv\Scripts\python.exe`，工作目录为仓库根目录。先关闭已占用 18765 的服务，按 Shift + F9 启动，在浏览器提交调查。断点暂停过久可能超过调查时限。

下面的 API 示例可在另一个 PowerShell 窗口执行。

~~~powershell
$root = 'http://127.0.0.1:18765'
$headers = @{Origin=$root; 'X-SparkLens'='1'}
$body = @{app_id='app-20261226035135-0007';provider='offline';focus='auto';window=7;threshold=20;max_stages=3} | ConvertTo-Json
$r = Invoke-RestMethod -Method Post -Uri "$root/api/investigate" -Headers $headers -ContentType 'application/json' -Body $body
$r.summary
$r.trace
$r.history
~~~

`focus` 支持 auto、history 和 skew。history 会继续检查其他候选阶段，skew 在没有显著异常时省略资源复核。可指定 `stage_id`。操作台采用默认三阶段上限，接口支持 1 至 6 个阶段。

~~~powershell
uv run --locked python local_debug/evaluate_studio.py
uv run --locked pytest tests/unit/test_sparklens.py tests/unit/test_data_skew.py tests/unit/test_skew_tool.py -q
uv run --locked ruff check .
uv run --locked ruff format --check .
~~~

验收脚本使用现有 P1-10、P3-7 目录中最新的完整 summary.json 和历史服务，不重新提交作业。默认报告位于 `H:\SparkLens-AI\reports\p7\evaluation.json`，重复执行覆盖该验收文件。脚本固定使用本机早期 ODS 对照 ID 和 P1-10 的 Stage 4，换环境需要调整。成功标志为 `P4_P7_OK`。

## 5　常见问题

| 现象 | 处理 |
| --- | --- |
| uv 找不到 | 使用第一节的 Path 设置，或直接运行 `.\.venv\Scripts\python.exe -m spark_history_mcp.studio.web` |
| 页面无法连接 | 检查服务终端是否仍在运行，确认端口为 18765 |
| 服务报 503 | 先打开 [History Server](http://localhost:18080)，检查 WSL 与容器 |
| 接口报 403 | 从同源页面操作或使用示例中的两个请求头，不要混用 localhost 和 127.0.0.1 |
| 报 502 或找不到 Stage | 确认应用已完成、日志存在、Stage 属于该应用。清空手工指定的 Stage 后重试 |
| 历史不足 | 找到的合格样本少于 3 次。检查是否同名、同版本、早于目标且作业成功 |
| 页面没有分区图 | 证据不足、任务明细缺失或分区超过 500 时仅提供汇总 |
| 性能数据与旧报告不同 | 旧报告记录客户端 collect，历史工具采用 Spark 事件时间。详见源码文档 |

修改前端时，在装有 Node 和 pnpm 的开发环境进入 `studio-ui`，执行 `pnpm install --frozen-lockfile` 和 `pnpm run build`。JS、CSS 和许可证文件会更新到 `src/spark_history_mcp/studio/static`。
