---
title: DAG Workflow
category: Workflow
tags:
  - DAG
  - Workflow
  - Apache Airflow
  - Task Scheduling
  - Agent Orchestration
  - Topological Sort
  - Pipeline
level: intermediate
status: learning
created: 2026-07-19
updated: 2026-07-19
related:
  - Workflow Engine
  - Apache Airflow
  - LangGraph
  - Multi-Agent System
  - Kubernetes Workflow
---

# DAG Workflow

## 1. Definition

DAG（Directed Acyclic Graph，有向无环图）是一种使用图结构描述任务执行流程的方法。

DAG 用：

- Node（节点）表示 Task（任务）
- Edge（边）表示 Dependency（任务依赖关系）

来描述一个 workflow。

例如：

```text
A → B → C
```

表示：

```text
A 完成后，B 才能执行
B 完成后，C 才能执行
```

---

# 2. Core Characteristics

## 2.1 Directed（有向）

任务之间具有明确方向。

例如：

```text
Extract Data → Clean Data → Train Model
```

表示：

```text
Extract Data
        |
        v
Clean Data
        |
        v
Train Model
```

执行必须遵循依赖方向。

---

## 2.2 Acyclic（无环）

DAG 不允许出现循环依赖。

合法：

```text
A → B → C
```

非法：

```text
A → B → C → A
```

原因：

如果存在循环：

```text
A 等待 B

B 等待 C

C 等待 A
```

没有任何任务可以开始执行。

因此：

> DAG 的无环特性保证 workflow 存在可执行顺序。

---

# 3. Why Use DAG Workflow?

## 3.1 显式表达任务依赖

传统脚本：

```python
download()

train()

clean()
```

执行顺序隐藏在代码中。

但是实际依赖可能是：

```text
Download
    |
    v
Clean
    |
    v
Train
```

DAG 将依赖关系显式表示。

---

## 3.2 支持任务并行

线性流程：

```text
A
|
B
|
C
```

只能顺序执行。


DAG：

```text
        A
       / \
      B   C
       \ /
        D
```

执行：

```text
A

B 和 C 并行

D
```

可以提高效率。

---

## 3.3 支持失败恢复

传统脚本：

```text
Download ✓

Clean ✓

Train ✗

Report ?
```

重新运行可能导致：

```text
Download

Clean

Train

Report
```

重复执行成功任务。


DAG Workflow：

```text
Download ✓

Clean ✓

Train retry
```

只重新执行失败节点。

---

# 4. Topological Sort（拓扑排序）

## Definition

拓扑排序是在 DAG 中寻找满足所有依赖关系的执行顺序。

例如：

```text
A → B → C
```

拓扑排序：

```text
A, B, C
```

---

复杂 DAG：

```text
        A
       / \
      B   C
       \ /
        D
```

合法执行：

```text
A

B 和 C

D
```

也可以：

```text
A

C

B

D
```

只要满足：

```text
D 必须等待 B 和 C 完成
```

即可。

---

## Why DAG Can Be Topologically Sorted?

因为 DAG 没有循环。

拓扑排序过程：

1. 找到没有前置依赖的任务
2. 执行该任务
3. 删除该任务
4. 产生新的可执行任务
5. 重复直到所有任务完成

---

## Cycle Detection

如果：

```text
A → B

B → C

C → A
```

形成循环。

Workflow Engine 会检测：

```text
Cycle detected
```

因为不存在合法执行顺序。

---

# 5. Fan-out Pattern

## Definition

Fan-out 表示：

一个任务产生多个下游任务。

Example:

```text
              Extract Data
                    |
        +-----------+-----------+
        |           |           |
        v           v           v

     Train A     Train B     Train C
```

特点：

- 一个输入任务
- 多个并行任务


常见用途：

- 多模型训练
- 数据分区处理
- 多环境部署

---

## Important

Fan-out 本身不会创建任务。

它只是描述：

```text
一个 Task 连接多个 downstream Tasks
```

例如：

已经存在：

```text
Extract

Train A

Train B
```

Fan-out 只是表示：

```text
Extract
   |
 +---+
 |   |
 A   B
```

---

## Dynamic Task Mapping

如果任务数量运行时决定：

例如：

输入：

```text
Process Files
```

运行后发现：

```text
1000 个文件
```

动态生成：

```text
Process file1

Process file2

...

Process file1000
```

这属于：

Dynamic Task Mapping。

区别：

|Concept|是否创建任务|
|-|-|
|Fan-out|否|
|Dynamic Mapping|是|

---

# 6. Fan-in Pattern

## Definition

Fan-in 表示：

多个任务汇聚到一个任务。

Example:

```text
Train Model A
        \
         \
          v
        Evaluate
          ^
         /
        /
Train Model B
```

Evaluate 依赖：

```text
Model A 完成

+

Model B 完成
```

---

常见用途：

- 汇总结果
- 模型评估
- 数据合并
- 发布前检查

---

# 7. DAG in Apache Airflow

Apache Airflow 是最经典的 DAG Workflow 系统之一。

核心思想：

使用 Python 定义：

- Task
- Dependency
- Schedule

然后由 Airflow 自动调度执行。

---

# 8. Airflow Architecture

```text
          DAG Definition

                 |
                 v

             Scheduler

                 |
                 v

              Executor

                 |
                 v

              Worker
```

---

# 9. Airflow Core Components

## DAG

定义整个 workflow。

包含：

- Tasks
- Dependencies
- Schedule


例如：

```text
daily_sales_pipeline
```

---

## Task

执行单元。

例如：

```text
extract_data

clean_data

generate_report
```

---

## Scheduler

负责：

- 检查任务状态
- 判断依赖是否满足
- 调度可运行任务

例如：

```text
extract ✓

clean 可以执行
```

---

## Executor

负责真正运行任务。

常见类型：

- LocalExecutor
- CeleryExecutor
- KubernetesExecutor

---

# 10. Airflow Example

销售数据 Pipeline：

```text
              Extract

                 |

              Transform

          /              \

 Warehouse          Train Model

          \              /

             Dashboard
```

执行流程：

1. Extract 首先执行
2. Transform 完成后触发多个任务
3. 下游任务可以并行
4. Dashboard 等待所有依赖完成

---

# 11. DAG vs Data Flow

容易混淆：

错误理解：

```text
DAG = 数据流
```

正确：

```text
DAG = 任务依赖流
```

DAG 描述：

- 哪个任务先执行
- 哪些任务可以并行
- 哪些任务需要等待

数据只是任务处理的对象。

---

# 12. DAG and AI Agent Workflow

现代 AI Agent 系统也大量使用 DAG 思想。

例如：

```text
              User Request

                    |

              Planner Agent

            /              \

   Research Agent       Coding Agent

            \              /

              Review Agent

                    |

              Final Answer
```

优势：

- 多 Agent 并行
- 明确执行依赖
- 支持失败重试
- 提高可观察性

相关方向：

- LangGraph
- Agent Orchestration
- Workflow Engine

---

# 13. Key Takeaways

## DAG 本质

> DAG 是一种描述任务依赖关系的执行图。


核心元素：

| Element | Meaning |
|---|---|
| Node | Task |
| Edge | Dependency |
| No Cycle | 保证可执行 |


---

## DAG Workflow 的价值

DAG 可以：

- 自动安排执行顺序
- 自动发现并行机会
- 支持失败恢复
- 提供 workflow 可视化


---

# 14. Open Questions

后续学习方向：

- DAG 和 LangGraph State Graph 的区别？
- Agent Memory 是否可以表示成 DAG？
- DAG 和 Event-driven Architecture 的关系？
- 如何设计动态 DAG？
- DAG 与 Kubernetes Workflow（Argo）的区别？
- DAG 如何应用于 Multi-Agent 系统？
- Workflow Engine 如何做任务状态管理？

---

# Related Notes

- [[Airflow]]
- [[LangGraph]]
- [[Workflow Engine]]
- [[Agent Orchestration]]
- [[RAG Pipeline]]