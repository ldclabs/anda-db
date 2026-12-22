# anda_db_hnsw —— HNSW 向量索引

[English](anda_db_hnsw.md)

`anda_db_hnsw` 是 AndaDB 使用的可嵌入向量索引。它以 bf16 存储向量：数据量小时精确扫描，
数据量大时通过 HNSW 图检索；持久化由调用方提供的回调完成。

## 用法

```rust
use anda_db_hnsw::{HnswConfig, HnswIndex, SearchOptions};

let index = HnswIndex::try_new(
    "memory".into(),
    Some(HnswConfig { dimension: 384, ..Default::default() }),
)?;
index.insert_f32(1, vec![0.1; 384], 0)?;
index.insert_f32(2, vec![0.2; 384], 0)?;

let hits = index.search_f32_with_options(
    &[0.15; 384],
    10,
    SearchOptions { ef_search: Some(100) },
)?;
# Ok::<(), anda_db_hnsw::HnswError>(())
```

`try_new_seeded(name, config, seed)` 使分层可复现，用于插入顺序和依赖版本相同的测试与基准。
种子不会持久化。

## 配置与查询

| 参数 | 默认值 | 允许范围 / 含义 |
| --- | --- | --- |
| dimension | 512 | 1–16,384 |
| distance_metric | Euclidean | Euclidean、Cosine、InnerProduct、Manhattan |
| graph_threshold | 10,000 | 向量数不超过该值时，所有查询都是精确扫描；0 表示始终用图 |
| max_connections | 32 | 2–128，每个节点每层的连边数（M）；第 0 层为 2×M |
| ef_construction | 200 | 1–4,096 |
| ef_search | 50 | 1–4,096；实际搜索宽度为 max(ef, top_k) |
| max_layers | 16 | 1–64 |
| scale_factor | None / 1.0 | 有限正数 |
| select_neighbors_strategy | Heuristic | Simple 或 Heuristic |

非法取值会报错。节点的连边数可以超出上限五分之一，这样不必每加一条边就重新筛选一次。

`search_f32` 不量化查询向量；`search` 接收 bf16 查询。结果按距离排序，距离相同按文档 ID 排序。
`top_k == 0` 返回空结果；`top_k` 超过 4,096、维度不符或向量超出数值范围都会报错。
走图的查询是近似的，可能漏掉个别近邻。

`search_f32_in_ids` 只对调用方给出的一组 ID 计分，例如元数据过滤的结果。它是精确的，
会跳过不存在的 ID，也不计入查询次数。

## 距离

| 度量 | 距离 |
| --- | --- |
| Euclidean | sqrt(sum((a − b)²)) |
| Cosine | 1 − 余弦相似度，截断到 [0, 2] |
| InnerProduct | −dot(a, b) |
| Manhattan | sum(abs(a − b)) |

所有度量都是越小越近。任一向量的范数小于 `f32::EPSILON` 时，Cosine 距离为 1。

向量和查询的各分量必须是有限值，L2 范数不超过约 9.2e18。向量入库或查询到达时只检查这一次，
就能保证任意两者之间的距离都是有限值，计算过程中不再检查。正常的 embedding 离这个上限很远。
`DistanceMetric::compute`、`compute_f32` 和 `compute_mixed` 使用同样的检查。

所有度量共用一个计算函数，按元素类型和向量寄存器泛化：AArch64 用 NEON；x86-64 在 CPU 支持时用
AVX2 和 FMA；其他平台用 `[f32; 4]`。

## 精确扫描与图

一个向量要么已连入图，要么在“未连边”列表里等待。查询会扫描未连边的向量并遍历图，
因此总能看到全部向量。

- 向量数不超过 `graph_threshold` 时没有图。插入耗时不到 1 微秒；在 Apple M1 Pro 上扫描
  10,000 条 384 维向量约 0.3 毫秒，结果精确。
- 超过阈值后，每次插入为两条等待中的向量连边。图会逐步接管，不会为了建图而停顿；赶上之后就不再有向量等待。
- 剩余向量数降到阈值的一半或更少时，丢弃整张图。

删除已连边的向量时只做标记：查询仍会经过它，但不会把它放进结果。被标记的节点超过已连边节点的
十六分之一时，统一清理一次：切断所有指向它们的连边；剩余连边不足一半的节点，从已删除邻居的邻居中
补上新连边。长时间反复更新和删除后召回率仍能保持，具体下限见 `tests/recall.rs`。

启发式选边会把完全相同的向量排在最后，因此同一向量的大量副本不会把另一条不同的向量挤出图。

## 内存

向量按段存放：每段是容纳 2 的幂条向量的数组，最大 256 KiB、最多 1,024 条。第 0 层连边是同一段内的
`u32` 位置数组，用到图时才分配。每条向量占每维 2 字节，外加约 60 字节；在默认 M 下，
进入图后再占约 320 字节。

## 并发

写操作依次执行。写者在计算新向量的连边时不影响查询，只在写入结果时短暂独占。查询可以并行。

刷盘不能与写入或另一次刷盘同时进行，否则 `flush_with` 报错且不提交，改动仍待刷盘。
AndaDB 的 `Collection` 已保证这一点。

## 持久化

```rust
use anda_db_hnsw::{BoxError, HnswIndex, HnswObject};

# async fn example(index: &HnswIndex) -> Result<(), BoxError> {
let outcome = index.flush_with(
    1234, // 当前时间，毫秒
    HnswIndex::DEFAULT_CONCURRENCY,
    async |metadata| {
        // 原子替换元数据，本次刷盘由此提交。
        # let _ = metadata;
        Ok(())
    },
    async |object, data| {
        // 保存一个对象，名称须包含 `object` 的所有字段。
        # let _ = (object, data);
        Ok(())
    },
).await?;
for object in outcome.obsolete {
    // 已没有任何内容引用该对象，可以删除。
    # let _: HnswObject = object;
}
# Ok(()) }
```

元数据列出组成索引的所有对象。对象以位置和写入它的代次命名，提交后不再修改：

| 对象 | 内容 |
| --- | --- |
| `Vectors { segment, generation }` | 一个段的 ID 和向量 |
| `Links { part, generation }` | 最多 16,384 个位置的连边 |
| `LegacyIds`、`LegacyNode { id }` | 0.15 之前版本的对象，只读取 |

刷盘先写有变化的段，再写元数据。新增的向量集中在同一段；而修改或删除旧向量时，每条都可能让它所在的段
重写一次，每段最大 256 KiB，外加 ID。刷盘中断时，上一次提交的内容不受影响，最多留下一些无人引用的对象。
刷盘失败后，同一个索引可以直接重试。`outcome.saved` 表示这次是否有内容要写。

连边可以由向量重新算出，所以不必每次都写：自上次保存后发生变化的节点超过已连边节点的十六分之一，
且超过 256 个时，才整体重写一次。加载后，比已存连边更新的向量按“未连边”处理：
先靠扫描查到，再由后续插入逐步连入。查询结果不会因此变差，加载时也从不建图。

`HnswIndex::load_all(metadata, concurrency, f)` 通过 `f` 读取对象。向量对象缺失或损坏会报错；
连边对象缺失或损坏只告警，之后逐步重算。

调用方必须是唯一的写者。像 AndaDB 那样有条件地替换元数据，可以让第二个写者报错。
[示例程序](../rs/anda_db_hnsw/examples/hnsw_demo.rs)用 `object_store` 演示了这种做法。

### 旧版本的索引

0.15 之前的版本每条向量存一个对象，另有一个 ID 集合。这类索引在加载时转换：读取向量，忽略旧连边。
向量数超过 `graph_threshold` 时，查询先扫描全部向量，再由后续插入逐步建图。第一次刷盘会替换全部旧对象，并在 `obsolete` 中返回它们。
转换后旧版本无法读取。

超出上述数值范围的向量会被跳过并告警；有 ID 却没有对象的情况，旧版本本来就容忍，同样跳过。

## 测试与基准

```sh
cargo test -p anda_db_hnsw
cargo run -p anda_db_hnsw --example hnsw_demo
```

单元测试把随机的写入、刷盘、故障和重启序列与普通 map 对照，并在过程中检查图的结构。
`tests/recall.rs` 对所有度量断言召回率下限。

参数和测量结果见[基准说明](../rs/anda_db_hnsw/benches/README.md)。
