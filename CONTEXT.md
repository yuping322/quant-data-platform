# 领域术语

> 本文件只定义领域语言，不记录实现、进度或技术选型。

## 数据平台

### Dataset

具有统一字段、主键、时间语义、质量规则和版本的最小数据治理单元。

### Dataset Contract

Dataset 对外承诺的字段、类型、单位、主键、时间语义、不变量和兼容性规则。

### Snapshot

一组不可变 Dataset 分区版本的原子集合。Snapshot 决定“读取哪一版数据”，不表示数据在业务上何时可知。

### Business Time

一条记录描述的业务时点或业务期间，例如交易日、报告期末或事件发生时间。

### Available Time

一条信息最早可被研究者合法使用的时间。披露日期、发布时间和供应商可见时间都属于 Available Time 的候选来源。

### Knowledge Time

一次查询允许使用信息的最晚时间上限。Knowledge Time 约束可知性，不能替代 Snapshot。

### Point-in-Time（PIT）

在每个评价时点，只使用 Available Time 不晚于该时点且不晚于 Knowledge Time 的数据选择规则。

## 因子数据

### Data Reference

因子声明所需输入的稳定逻辑名称，例如 `daily.close`。Data Reference 表达需求，不暴露物理 Dataset 或供应商。

### Input Contract

一个 Data Reference 的完整语义，包括值定义、单位、频率、复权、PIT、对齐、缺失、陈旧和版本规则。

### Input Binding

Input Contract 到一个或多个 Dataset 字段及确定性变换的版本化映射。

### Panel

以评价日期为行、规范化证券代码为列、单一数值语义为值的二维矩阵。

### Historical PIT Panel

对每个评价日期分别执行 PIT 选择后得到的 Panel。它不是在回测结束日查询一次后向历史回填的结果。

### Derived Input

由 Dataset 字段通过版本化、确定性公式产生的因子输入，例如收益率、TTM、同比和每股指标。

### Materialized Factor

由外部或专用计算管道预先生成并带有生产者版本、Available Time 和数据血缘的因子值。它不是原始 Dataset 字段。

### Run Data Context

一次因子运行固定的数据环境，包括 Snapshot、证券范围、日期范围、交易日历、时区、Knowledge Time 上限和严格级别。
