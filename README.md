# PersonalMemBench · PersonaMem-v1 32K 代码审阅

这个仓库供合作者检查实验实现。研究问题是，在相同历史截止点和可比的读取预算下，长期记忆方法能否比直接检索带来更好的个性化回答。研究计划覆盖 17 种方法和 DeepSeek、Kimi、GPT 三个模型。这里没有附上成绩，也不代表这 51 个组合都已完成。

## 推荐阅读顺序

| 想检查的问题 | 文件与函数 |
| --- | --- |
| Reader 可以看到哪些字段 | [reader.py](pmbench/reader.py) 的 `payload` 只接收问题与选项作为公开题目输入 |
| 读取预算怎样计数 | [section.py](pmbench/section.py) 的 `serialize` 与 `validate` 核对包装后的记忆区段和最终消息。Full History 是单独的对照条件 |
| 怎样处理空答卷、多选和重复结果 | [scoring.py](pmbench/scoring.py) 的 `official_score` 和 `aggregate`。覆盖不全时单列已知答对数占计划题数的比例 |
| 基线如何读取历史 | [memory.py](pmbench/memory.py) 包含基线、稠密检索和滚动摘要。FixtureMemory 用于测试 |
| 检索结果如何合并 | [retrieve.py](reference/v15_20261216/retrieve.py) 的 `retrieval` 和 `fuse`，后者按稀疏与稠密排名融合 |
| 共享历史如何分支 | [prefix32.py](reference/three_model_linux_20261213/prefix32.py) 和 [prefix32_flow.py](reference/three_model_linux_20261213/prefix32_flow.py) 中的路径、操作身份与快照逻辑 |
| 原生记忆方法怎样接入 | [Mem0](reference/three_model_linux_20261213/wave2_native.py)、[SimpleMem 与 A-MEM](reference/v29_work_20261222/actor_sm29.py)、[PGMem](reference/v314_v28_32k_20261222/pg_worker66.py)、[TransMem](reference/v314_v28_32k_20261222/tm47.py)、[Graphiti 与 Hindsight](reference/v314_v28_32k_20261222/actor47.py) |

## 离线检查

在本目录用 Python 3.12 执行下列命令。只需标准库，无需 API Key。

```sh
python -B -m unittest -v test_review
```

六个测试使用虚构输入，覆盖 Reader 字段隔离、记忆边界、答案提取、未完成统计及去重。测试使用字符计数器检查边界逻辑，实际实验使用冻结分词器。测试不调用模型，也不验证完整生产链路。

## 这份副本的范围

- `pmbench/` 收录评测组件。部分早期组件按单题组织，不能单独据此判断后续生产的历史共享方式。
- `reference/` 收录不同阶段的实现节选，按来源目录保留版本线索。共享前缀的目标是在同模型、同方法内沿合法历史增量构建，并在题目截止点读取对应状态。审查时应同时核对命名空间、前驱状态和时间边界。
- 原项目的生产入口、账户设置、实际部署路径、运行标识、部分全局常量及外部依赖已省略或替换。部分引用依赖服务器专用环境，不能直接导入或运行这些节选。请从上面的测试命令开始。
- 不含原始数据、金标、正式答卷、模型权重、密钥、账本、数据库、运行日志或检查点。不提供生产接入或一键复现实验功能。
