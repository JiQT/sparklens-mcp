import React, { useState, useEffect } from "react";
import { createRoot } from "react-dom/client";
import "./ui.css";

const n = (x) =>
  x == null ? "—" : x.toLocaleString("zh-CN", { maximumFractionDigits: 2 });
const pct = (x) => (x == null ? "—" : (x > 0 ? "+" : "") + n(x) + "%");
const labels = {
  regressed: "性能退化",
  watch: "需观察",
  within_threshold: "阈值内",
  insufficient_history: "历史不足",
  invalid_target: "时间异常",
  skew_detected: "存在倾斜",
  no_skew_detected: "未见倾斜",
  single_partition: "单分区",
  insufficient_data: "证据不足",
};
const colors = {
  watch: "amber",
  regressed: "red",
  skew_detected: "amber",
  within_threshold: "green",
  no_skew_detected: "green",
};
const metricNames = {
  input_records: "输入记录",
  shuffle_read_bytes: "Shuffle 读取字节",
  executor_run_time: "累计执行时间 / ms",
  jvm_gc_time: "累计 GC / ms",
  disk_bytes_spilled: "磁盘溢写 / B",
  num_tasks: "任务数",
};
async function api(path, data) {
  const res = await fetch(
    "/api/" + path,
    data
      ? {
          method: "POST",
          headers: { "Content-Type": "application/json", "X-SparkLens": "1" },
          body: JSON.stringify(data),
        }
      : {},
  );
  const obj = await res.json();
  if (!res.ok)
    throw Error(
      typeof obj.detail === "string" ? obj.detail : "请检查输入范围。",
    );
  return obj;
}
function Badge({ value }) {
  return (
    <span className={"badge " + (colors[value] || "")}>
      {labels[value] || value}
    </span>
  );
}
function Metric({ label, value, unit, hint }) {
  return (
    <div className="metric">
      <small>{label}</small>
      <strong>
        {value} <em>{unit}</em>
      </strong>
      <small>{hint}</small>
    </div>
  );
}
function Trend({ h }) {
  const series = [...h.history, ...(h.current ? [h.current] : [])];
  if (series.length < 2)
    return (
      <p className="empty">
        暂无可比较的历史运行
        <br />
        至少需要 3 次有效历史样本
      </p>
    );
  const max = Math.max(...series.map((x) => x.ms), h.cutoff_ms || 0) * 1.18;
  const X = (i) => 45 + (420 * i) / (series.length - 1),
    Y = (v) => 166 - (v * 137) / max;
  const pts = series.map((r, i) => X(i) + "," + Y(r.ms)).join(" ");
  return (
    <svg
      className="trend"
      viewBox="0 0 510 201"
      role="img"
      aria-label="运行耗时趋势"
    >
      <defs>
        <linearGradient id="fill" x1="0" y1="0" x2="0" y2="1">
          <stop stopColor="#126ee6" stopOpacity=".18" />
          <stop offset="1" stopColor="#126ee6" stopOpacity=".01" />
        </linearGradient>
      </defs>
      {[0, 0.25, 0.5, 0.75, 1].map((v) => (
        <g key={v}>
          <path d={"M45 " + Y(v * max) + "H482"} stroke="#e4eaf2" />
          <text x="39" y={Y(v * max) + 4} textAnchor="end">
            {Math.round(v * max)}
          </text>
        </g>
      ))}
      <polygon points={"45,166 " + pts + " 465,166"} fill="url(#fill)" />
      {h.baseline_ms && (
        <path
          d={"M45 " + Y(h.baseline_ms) + "H482"}
          stroke="#0b998a"
          strokeDasharray="5 4"
        />
      )}
      {h.cutoff_ms && (
        <path
          d={"M45 " + Y(h.cutoff_ms) + "H482"}
          stroke="#cd731e"
          strokeDasharray="3 4"
        />
      )}
      <polyline points={pts} stroke="#216dde" strokeWidth="2.4" fill="none" />
      {series.map((v, i) => (
        <g key={i}>
          <circle
            cx={X(i)}
            cy={Y(v.ms)}
            r="4"
            fill="#fff"
            stroke="#216dde"
            strokeWidth="2"
          >
            <title>{v.app_id + " · " + v.ms + " ms"}</title>
          </circle>
          {(i % Math.ceil(series.length / 9) === 0 ||
            i === series.length - 1) && (
            <text x={X(i)} y="187" textAnchor="middle">
              {i === series.length - 1 && h.current ? "本次" : "#" + (i + 1)}
            </text>
          )}
          {(i === series.length - 1 || series.length <= 9) && (
            <text x={X(i)} y={Y(v.ms) - 10} textAnchor="middle" className="val">
              {n(v.ms)}
            </text>
          )}
        </g>
      ))}
    </svg>
  );
}
function Distribution({ r }) {
  const tasks = r.tasks || [],
    [choice, set] = useState("auto");
  const field =
    choice !== "auto"
      ? choice
      : tasks.some((t) => t.shuffleReadRecords)
        ? "shuffleReadRecords"
        : tasks.some((t) => t.inputRecords)
          ? "inputRecords"
          : "executorRunTime";
  const peak = Math.max(0, ...tasks.map((t) => t[field] || 0));
  const ids = new Set(
    r.evidence.filter((e) => e.hot_metrics.length).map((e) => e.partition_id),
  );
  return (
    <>
      <div className="head">
        <h3>
          分区负载 <Badge value={r.status} />
        </h3>
        <select
          aria-label="分区指标"
          value={field}
          onChange={(e) => set(e.target.value)}
        >
          <option value="shuffleReadRecords">Shuffle 记录数</option>
          <option value="inputRecords">输入记录数</option>
          <option value="executorRunTime">执行时间 (ms)</option>
          <option value="shuffleReadBytes">Shuffle 字节数</option>
        </select>
      </div>
      {tasks.length ? (
        <>
          <div className="bars">
            {[...tasks]
              .sort((a, b) => a.partitionId - b.partitionId)
              .map((t) => (
                <div
                  key={t.partitionId}
                  className="col"
                  title={
                    "分区 " +
                    t.partitionId +
                    " · " +
                    n(t[field]) +
                    " · Executor " +
                    t.executorId
                  }
                >
                  <div
                    className={ids.has(t.partitionId) ? "bar hot" : "bar"}
                    style={{
                      height:
                        (peak ? Math.max(1, (100 * t[field]) / peak) : 0) + "%",
                    }}
                  >
                    {peak > 0 &&
                      t[field] === peak &&
                      tasks.filter((x) => x[field] === peak).length === 1 && (
                        <b>{n(peak)}</b>
                      )}
                  </div>
                  <small>{tasks.length < 25 ? t.partitionId : ""}</small>
                </div>
              ))}
          </div>
          <small>按分区编号排列 · 橙色表示数据热点 · 悬停查看读数</small>
        </>
      ) : (
        <p className="empty">
          当前阶段仅提供汇总数据
          <br />
          {r.partitions > 500 ? "分区数超过 500" : "样本不足或明细不可用"}
        </p>
      )}
    </>
  );
}
function Report({ data, download }) {
  const [idx, setIdx] = useState(0);
  const h = data.history,
    r = data.reports[idx],
    peak = r?.distributions.shuffle_read_records;
  const metrics = Object.entries(h.metric_changes || {});
  return (
    <>
      <div className="summary">
        <div className="head">
          <h2>
            调查结论 <Badge value={h.status} />
          </h2>
          <button className="text" onClick={download}>
            ↓ 导出 JSON
          </button>
        </div>
        {data.summary.map((t) => (
          <p key={t}>{t}</p>
        ))}
        {data.warnings.map((t) => (
          <p key={t} className="warning">
            {t}
          </p>
        ))}
        {data.model_text && (
          <div className="model">
            <b>模型建议 · 请结合执行计划核实</b>
            <p>{data.model_text}</p>
          </div>
        )}
      </div>
      <section className="metrics">
        <Metric
          label={h.scope === "job_group" ? "正式 Job 耗时" : "应用耗时"}
          value={n(h.current?.ms)}
          unit="ms"
          hint={
            h.scope === "job_group"
              ? "不含预热 · Spark 事件时间"
              : "包含应用初始化"
          }
        />
        <Metric
          label="历史中位数"
          value={n(h.baseline_ms)}
          unit="ms"
          hint={h.history.length + " 次有效运行 · P95 " + n(h.p95_ms) + " ms"}
        />
        <Metric
          label="相对基线变化"
          value={pct(h.change_pct)}
          hint={"告警线 " + n(h.cutoff_ms) + " ms"}
        />
        <Metric
          label={"Shuffle 最大分区占比" + (r ? " · S" + r.stage_id : "")}
          value={
            peak?.peak_share != null ? n(peak.peak_share * 100) + "%" : "—"
          }
          hint={"峰值 " + n(peak?.maximum) + " 条"}
        />
      </section>
      {data.reports.length > 1 && (
        <div className="tabs">
          {data.reports.map((t, i) => (
            <button
              key={i}
              className={i === idx ? "active" : ""}
              onClick={() => setIdx(i)}
            >
              Stage {t.stage_id}
            </button>
          ))}
        </div>
      )}
      <section className="grid">
        <article>
          <div className="head">
            <h3>
              历史耗时 <small>ms</small>
            </h3>
            <small>蓝 · 实测　绿 · 中位数　橙 · 告警线</small>
          </div>
          <Trend h={h} />
          <small>
            由早到晚 · 排除{" "}
            {Object.values(h.excluded || {}).reduce((a, b) => a + b, 0)}{" "}
            次异常或不同版本运行
          </small>
        </article>
        <article>
          {r ? <Distribution key={idx} r={r} /> : <p>未找到已完成阶段</p>}
        </article>
      </section>
      <section className="grid">
        <article>
          <h3>
            调查路径 <small>{data.trace.length} 次工具调用</small>
          </h3>
          <ol>
            {data.trace.map((s, i) => (
              <li key={i}>
                <code>{s.tool}</code>
                <small>{s.detail}</small>
              </li>
            ))}
          </ol>
          <small>{data.stop}</small>
        </article>
        <article>
          <h3>诊断证据 {r && " · Stage " + r.stage_id}</h3>
          {r && (
            <>
              <p>
                完成分区 {r.partitions}　热点{" "}
                {r.evidence.filter((x) => x.hot_metrics.length).length}
                　建议优先级{" "}
                {
                  {
                    none: "无",
                    observe: "观察",
                    investigate: "调查",
                    high: "高",
                  }[r.priority]
                }
              </p>
              {r.evidence.length > 0 && (
                <div className="scroll">
                  <table>
                    <thead>
                      <tr>
                        {["分区", "执行器", "执行 ms", "额外 ms", "信号"].map(
                          (v) => (
                            <th key={v}>{v}</th>
                          ),
                        )}
                      </tr>
                    </thead>
                    <tbody>
                      {r.evidence.map((e) => (
                        <tr key={e.partition_id}>
                          <td>{e.partition_id}</td>
                          <td>{e.executor_id}</td>
                          <td>{n(e.runtime_ms)}</td>
                          <td>{n(e.excess_ms)}</td>
                          <td>{e.signals.join(", ")}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
              {r.reasons.length > 0 && <p>{r.reasons.join(" · ")}</p>}
            </>
          )}
          {data.resources.gc != null && (
            <p>
              全应用 GC 占比 {n(data.resources.gc * 100)}%　高溢写阶段{" "}
              {data.resources.spill_stages.join(", ") || "未发现"}
            </p>
          )}
          {metrics.length > 0 && (
            <table>
              <thead>
                <tr>
                  <th>指标</th>
                  <th>历史中位数</th>
                  <th>本次</th>
                  <th>变化</th>
                </tr>
              </thead>
              <tbody>
                {metrics.map(([k, v]) => (
                  <tr key={k}>
                    <td>{metricNames[k]}</td>
                    <td>{n(v.baseline)}</td>
                    <td>{n(v.current)}</td>
                    <td>{pct(v.delta_pct)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </article>
      </section>
    </>
  );
}
function App() {
  const [catalog, setCat] = useState({ apps: [], providers: {} }),
    [id, select] = useState(""),
    [data, set] = useState(null),
    [busy, wait] = useState(true),
    [err, error] = useState(""),
    [provider, model] = useState("offline"),
    [stage, pin] = useState(""),
    [focus, mode] = useState("auto"),
    [windowSize, size] = useState(7),
    [threshold, thresholdSet] = useState(20);
  async function run(app = id, engine = provider, fixed = stage) {
    wait(true);
    error("");
    set(null);
    try {
      const q = {
        app_id: app,
        stage_id: fixed === "" ? null : Number(fixed),
        window: Number(windowSize),
        threshold: Number(threshold),
        provider: engine,
        focus,
      };
      set({ ...(await api("investigate", q)), request: q });
    } catch (e) {
      error(e.message);
    } finally {
      wait(false);
    }
  }
  async function refresh() {
    wait(true);
    set(null);
    pin("");
    model("offline");
    try {
      const c = await api("apps");
      setCat(c);
      const first =
        c.apps.find((a) => a.name === "P1-10 installment skew") || c.apps[0];
      if (!first) throw Error("暂无已完成应用");
      select(first.id);
      await run(first.id, "offline", "");
    } catch (e) {
      wait(false);
      error(e.message);
    }
  }
  useEffect(() => {
    refresh();
  }, []);
  function download() {
    const a = document.createElement("a");
    a.href = URL.createObjectURL(
      new Blob([JSON.stringify(data, null, 2)], { type: "application/json" }),
    );
    a.download = "SparkLens-" + id + ".json";
    a.click();
    setTimeout(() => URL.revokeObjectURL(a.href), 800);
  }
  const edit = (fn) => (e) => {
    fn(e.target.value);
    set(null);
  };
  return (
    <>
      <header>
        <div>
          <b>
            <i>◈</i> SparkLens <span>AI</span>
          </b>
          <strong>作业调查台</strong>
          <small>
            {catalog.tools
              ? catalog.tools +
                " 个 MCP 工具　·　" +
                catalog.apps.length +
                " 个已完成应用"
              : "历史服务"}
            　
          </small>
          <button onClick={refresh} disabled={busy}>
            刷新
          </button>
        </div>
      </header>
      <main>
        <div className="head">
          <h1>性能调查</h1>
          <a href="http://localhost:18080" target="_blank" rel="noreferrer">
            Spark History Server ↗
          </a>
        </div>
        <form
          onSubmit={(e) => {
            e.preventDefault();
            run();
          }}
        >
          <fieldset disabled={busy}>
            <label>
              选择应用
              <select
                value={id}
                onChange={(e) => {
                  select(e.target.value);
                  pin("");
                  set(null);
                }}
              >
                {catalog.apps.map((a) => (
                  <option key={a.id} value={a.id}>
                    {a.name} · {a.id}
                  </option>
                ))}
              </select>
            </label>
            <label>
              调查重点
              <select value={focus} onChange={edit(mode)}>
                <option value="auto">自动调查</option>
                <option value="history">历史退化</option>
                <option value="skew">分区倾斜</option>
              </select>
            </label>
            <label>
              分析方式
              <select value={provider} onChange={edit(model)}>
                <option value="offline">本地规则</option>
                {["deepseek", "openai"].map((p) => (
                  <option key={p} value={p} disabled={!catalog.providers[p]}>
                    {p === "deepseek" ? "DeepSeek" : "OpenAI"}
                    {catalog.providers[p] ? "" : " · 未配置"}
                  </option>
                ))}
              </select>
            </label>
            <button disabled={!id} type="submit">
              {busy ? "调查中…" : "开始调查 →"}
            </button>
          </fieldset>
          <details>
            <summary>
              调查参数 · {windowSize} 次基线 / {threshold}% 相对阈值 /{" "}
              {stage === "" ? "自动选阶段" : "Stage " + stage}
            </summary>
            <fieldset disabled={busy}>
              <label>
                历史窗口（3–30）
                <input
                  type="number"
                  min="3"
                  max="30"
                  required
                  value={windowSize}
                  onChange={edit(size)}
                />
              </label>
              <label>
                相对阈值 %
                <input
                  type="number"
                  min="1"
                  max="1000"
                  required
                  value={threshold}
                  onChange={edit(thresholdSet)}
                />
              </label>
              <label>
                Stage ID
                <input
                  type="number"
                  min="0"
                  placeholder="留空自动选择"
                  value={stage}
                  onChange={edit(pin)}
                />
              </label>
            </fieldset>
          </details>
          {provider !== "offline" && (
            <p className="warning">
              点击开始后会将阶段编号、运行指标和诊断摘要发送至所选模型，可能产生费用。
            </p>
          )}
        </form>
        {err && (
          <p role="alert" className="warning">
            {err}
          </p>
        )}
        {busy && <div className="empty">正在读取历史记录并核对阶段指标…</div>}
        {data && <Report data={data} download={download} />}
        <footer>SparkLens AI　·　只读调查　·　输出用于辅助排查</footer>
      </main>
    </>
  );
}
createRoot(document.getElementById("root")).render(<App />);
