# SparkLens 实验记录：还款明细聚合中的 Shuffle 倾斜

## 结论

对这组低基数、可局部聚合的模拟数据，移除 groupBy 前的显式 repartition 最有效。五轮耗时均低于对照组，中位数从 385.86 ms 降至 271.60 ms，下降 29.61%。这次测量只覆盖 collect 动作，无法据此估算整个日批的收益。

## 复现实验口径

Spark 3.5.10 Standalone，两个 Worker，共四核，每个 Executor 两核、1 GiB。读取 Hive 表 dwd.installment 的 2026-12-01 分区。以下示例依赖本地模拟数仓和已初始化的 SparkSession，不能仅凭 MCP 仓库生成源数据。

~~~python
from pyspark.sql import functions as F

source = spark.table("dwd.installment").where("dt='2026-12-01'")
cid = F.col("contract_id").cast("long")
key = F.when(cid % 10 < 5, F.lit(0)).otherwise(
    F.expr("(cast(contract_id as bigint) div 10) % 100 + 1")
)
frame = source.select(key.alias("k"), "plan_id", "paid", "overdue")
spark.conf.set("spark.sql.shuffle.partitions", 16)


def query(case):
    spark.conf.set("spark.sql.adaptive.enabled", str(case == "aqe").lower())
    df = frame
    if case == "salt":
        salt = F.when(F.col("k") == 0, F.pmod(F.xxhash64("plan_id"), 64)).otherwise(0)
        df = df.repartition(16, "k", salt)
    elif case != "partial":
        df = df.repartition(64 if case == "more_partitions" else 16, "k")
    return df.groupBy("k").agg(
        F.count("*").alias("n"), F.sum("paid").alias("paid"), F.sum("overdue").alias("late")
    )
~~~

同一应用内每组预热一次，随后轮换顺序测量五次。每次独立计时 query(case) 返回的 DataFrame 的 collect()，完成后按键排序，逐键核对 101 组计数和两项金额。总数为 1,200,000 条，已还本金 10,057,870,600 元，逾期本金 463,875,400 元。模拟键 0 占 576,000 条，分区中还会混入其他键。

## 测量结果

除范围和变化率外，各列均为五轮中位数。每轮累加全部 Shuffle 读取阶段的记录数和字节数，再分别统计单个 Task 读取记录数峰值和执行时间峰值。

| 方案 | 耗时 ms | 范围 ms | 变化率 | 读取记录 | 读取字节 | Task 峰值记录 | Task 峰值 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| skew | 385.86 | 374.78–534.76 | 基准 | 1,200,000 | 6,130,262 | 600,960 | 153 |
| more_partitions | 474.04 | 401.77–573.26 | +22.85% | 1,200,000 | 4,917,485 | 594,720 | 206 |
| salt | 417.27 | 344.03–462.72 | +8.14% | 1,200,116 | 13,830,641 | 109,368 | 46 |
| partial | 271.60 | 236.48–309.13 | −29.61% | 404 | 16,094 | 40 | 7 |
| aqe | 437.86 | 428.93–469.21 | +13.48% | 1,200,000 | 6,130,262 | 600,960 | 168 |

## 执行计划和诊断证据

Spark 物理计划从下往上读。基准方案先发生 Exchange，再执行 partial_sum。移除显式重分区后，局部 HashAggregate 位于 Exchange 下方，先合并输入，再传输中间结果。增加分区数仍会将同一个键路由到同一分区。AQE 的最终计划保留了指定的 16 分区交换，本实验未涉及 Join。

用 analyze_data_skew 复核了 30 个正式测量的 Shuffle 读取 Stage，分区数、最大记录数和中位数与独立采集结果一致。

- 对照、64 分区和 AQE 每组均有 5 次 investigate。
- 加盐先分散明细，再按原键聚合。第一阶段 5 次均未触发倾斜，第二阶段每次只读取 116 条，5 次均为 observe。额外交换和盐值计算需要计入成本。
- 局部聚合 5 次均未触发数据倾斜。2 次出现低优先级慢任务提示，另 3 次无提示。

这批样本来自单机模拟集群。增大数据规模、改变分组基数或切换到 Join 时，应重新测量。不能将 Task 峰值下降直接换算为作业耗时收益。
