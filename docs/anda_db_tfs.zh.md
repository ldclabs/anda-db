# anda_db_tfs - AndaDB 全文检索引擎

[English](anda_db_tfs.md)

`anda_db_tfs` 是 [AndaDB](../README.md) 的嵌入式全文检索组件。它实现了经典的 **Okapi BM25** 排序算法，专为 AI 智能体的长期文本记忆场景设计。使用 Rust 编写，线程安全，依赖很少。它既可独立使用，也可由上层数据库直接作为 `anda_db::BM25` 索引复用。

---

## 1. 设计目标

| 目标 | 实现机制 |
| --- | --- |
| 嵌入式、零外部服务 | 一个库，无需部署搜索服务 |
| 中英文混合友好 | 英文词干提取、Jieba 分词，也可接入任意 `Tokenizer` |
| 增量写入量小 | 文档按**分桶 (buckets)** 划分，每个桶大小有上限；flush 只写有变化的桶 |
| 可并发使用 | 搜索共享索引；写操作先分词，再独占索引几微秒 |
| 内存占用小 | 每条倒排记录 8 字节，落盘使用变长整数 |
| 布尔查询 | 支持带括号的 `AND / OR / NOT` 语法，满足智能体检索需求 |

---

## 2. 算法原理：Okapi BM25 概览

对于包含多个词项的查询 $q$，文档 $d$ 的 BM25 得分为：

$$
\text{score}(d, q) \;=\; \sum_{t \in q} \text{idf}(t) \cdot \frac{tf_{t,d}\,(k_1 + 1)}{tf_{t,d} + k_1\!\left(1 - b + b \cdot \dfrac{|d|}{\text{avgdl}}\right)}
$$

- $tf_{t,d}$：词项 $t$ 在文档 $d$ 中的出现频次 (term frequency)。
- $|d|$：文档 $d$ 的分词总数；$\text{avgdl}$ 为整个语料库的平均文档长度。
- $\text{idf}(t) = \ln\!\left(1 + \dfrac{N - df_t + 0.5}{df_t + 0.5}\right)$：经典 Okapi IDF 平滑公式。
- 超参数 $k_1$ 与 $b$ 通过 `BM25Params` 配置，默认值分别为 `k1=1.2` 与 `b=0.75`。

在评分前，库会对用户传入的参数进行防御性区间限制：$k_1$ 截断至 $[0, 1000]$，$b$ 截断至 $[0, 1]$；非有限浮点数自动回退至默认值，避免产生 `NaN` 或 `inf`。

---

## 3. 内存核心数据结构

```text
BM25Index
├── name, tokenizer, config
└── RwLock<State>
    ├── docs       doc_id -> (bucket_id, slot)
    ├── buckets    BTreeMap<bucket_id, Bucket>
    │     ├── ids      slot -> doc_id
    │     ├── lengths  slot -> 词数，文档移除后为 0
    │     └── terms    token -> [(slot, 词频)]，按 slot 升序
    ├── total_tokens, stats
    └── manifest, saved_version      // 上一次 flush 提交的内容
```

一个**分桶**就是一部分文档的完整倒排索引。桶内的文档按插入顺序用 *slot* 编号，因此无论文档 ID 多大，一条倒排记录都只占 8 字节。

- 倒排列表中，每个包含该词的文档恰好一条记录。词的文档频率是它在所有桶中列表长度之和。
- 移除文档会立即删除它的倒排记录，slot 则暂时空着，等该桶下次写出或压缩时回收。
- `docs` 记录文档所在的桶和 slot，因此移除只涉及一个桶。

---

## 4. 分桶

`BM25Config.bucket_overload_size`（默认 `512 KiB`，最小 64 字节）是桶停止接收新文档时的编码大小。`insert` 把文档加入最新的桶，满了就开一个新桶，因此一个桶最多超出上限一篇文档。flush 的写入量由此有了上限：

| 变更 | 需要重写的桶 |
| --- | --- |
| 新增文档 | 最新的桶，以及期间写满的桶 |
| 移除文档 | 文档所在的桶 |
| 更新文档 | 文档原来所在的桶和最新的桶 |

写入量与索引大小、词的常见程度都无关。（0.14 及更早版本按*词*分桶：一篇新文档会改动它所有词的倒排列表，而这些列表分散在大半个索引里，常见词所在的桶还会无限增长。）

两次 flush 之间，桶的大小是估算值；flush 时会精确计算。

### 4.1 合并分桶

移除文档会让桶变稀疏。flush 会为要写出的桶回收空 slot，并把合起来不超过上限的桶合并，因此反复更新不会留下一串小对象。没有变化的桶绝不会被重写。

`compact_buckets()` 对所有桶做同样的事，只在大量移除文档或调高上限之后才值得调用。它返回 `(old_count, new_count)`；重复调用不会再有变化，结果随下一次 flush 持久化。

---

## 5. 并发模型

- 任何方法都可以在任何线程调用。搜索共享一把 `RwLock`，整个查询期间看到的索引是一致的。`insert`、`remove`、`purge_ids` 与 `compact_buckets` 独占这把锁；分词占写操作的大部分时间，在加锁之前完成。
- 调用方必须保证 flush 在整个异步过程中不与写操作、压缩或其他 flush 重叠，`anda_db` 的 `Collection` 用独占操作租约保证了这一点。执行回调时不持有任何锁。
- 每个持久化索引只能有一个写入者，这是部署契约。
- 搜索逐桶复用计分数组，保留得分最高的 `top_k` 个结果。每个查询词还会为每个桶保存一个倒排列表引用。
- `search_scoped` 在同一次读锁内读取范围内的文档、词数和倒排记录。`PreparedScope` 为涉及的每个桶缓存一张位图，压缩或重开索引后会按文档 ID 重新定位。范围内的文档有变化时，调用方需要重新创建 `PreparedScope`。

---

## 6. 持久化存储布局

一个索引由**一个元数据 blob** 与**多个分桶 blob** 组成，由调用方存入文件、对象存储或其他后端。

```text
<root>/
  metadata                # CBOR 编码的 BM25Metadata（携带分桶清单 manifest）
  buckets/
    b_0_7                 # 编码后的分桶，按 (bucket_id, generation) 寻址
    b_1_9
    b_2                   # generation 0：清单出现之前写入的对象，只读
    ...
```

分桶对象**一旦被引用即不可变**：每次 flush 把有变化的桶写入新的 `(bucket_id, generation)` 对象，元数据中的清单是加载器唯一的依据。

### 6.1 `BM25Metadata`

```rust
pub struct BM25Metadata {
    pub name: String,
    pub config: BM25Config,
    pub stats: BM25Stats,          // 版本号 / 计数 / 时间戳 / 水位
    /// 分桶清单：bucket_id -> 当前持久化对象的 generation
    pub buckets: BTreeMap<u32, u64>,
}
```

### 6.2 分桶编码

分桶以字节 `1` 开头，之后是 LEB128 整数与词的字节：

```text
文档数，然后每篇文档：zigzag(id - 前一个 id)、词数
词数，  然后每个词：  字节长度、字节内容、倒排记录数，
                      每条记录：(与上一条之间跳过的 slot 数) * 2 + more，
                                more 为 1 时再写 词频 - 2，否则词频为 1
```

大多数倒排记录只占一个字节。加载器检查计数、slot 和字符串，若文档的词频之和与记录的词数不符，就拒绝加载该桶。转换旧桶时，加载器根据保留下来的倒排记录重新计算词数。

0.15 之前的版本写出的分桶是 CBOR map，不会以该字节开头。它们按词划分，因此加载器会读完全部旧桶，重建为按文档划分的桶，首次 flush 会替换所有旧对象。**旧版本无法读取新的分桶**，打开索引时会报错。

### 6.3 增量 flush

```rust
let outcome = index.flush_with(
    now_ms,
    8,                       // 同时写出的分桶数
    |metadata| commit(metadata),
    |object, bytes| write(object.bucket_id, object.generation, bytes),
).await?;
for object in &outcome.obsolete {
    // 尽力而为：删除新清单不再引用的对象
}
```

- 每个脏桶在写出前才编码，因此内存中最多有 `concurrency` 个编码后的桶。
- generation 是本次 flush 的元数据版本，已提交的对象绝不会就地修改。
- 元数据在**最后**写入，这一次写入就是原子提交点：在此之前崩溃或出错，上一个快照完好无损，重试可以复用该 generation；在此之后，被替换的对象成为垃圾，通过 `FlushOutcome::obsolete` 返回。
- 没有变化时 flush 不调用任何回调，返回 `saved == false`。`has_pending_flush()` 可以提前判断。
- `flush(writer, now_ms, f)` 功能相同，元数据写入 `Write`，每次写一个桶。

### 6.4 加载

```rust
let index = BM25Index::load_all(tokenizer, metadata_reader, 8, |object| async move {
    read_bucket(object).await   // 对象不存在时返回 Ok(None)
}).await?;
```

`load_all` 读取清单中的对象，最多同时读取 `concurrency` 个，缺少任何一个都会失败。最早版本的元数据没有清单，加载器会在 generation `0` 上逐个尝试 `0..=max_bucket_id`，并容忍空洞。

---

## 7. 查询语法与高级检索

`search_advanced(query, top_k, params)` 支持布尔表达式，`QueryType::parse` 将输入字符串转换为语法树 AST：

```text
or    := and ( "OR" and )*
and   := not ( "AND" not )*
not   := "NOT" not | terms
terms := ( word | "(" or ")" )+
```

优先级顺序为：`OR < AND < NOT`。操作符是区分大小写的完整单词：`a and b` 是三个普通搜索词，`NOT NOT a` 等于 `a`。操作符与括号之间不需要空格：`a AND NOT(b)` 就是 `a AND NOT b`。核心特性：

- **多词项查询默认为 OR**：在 `search` 与 `search_advanced` 中，`"quick fox"` 与 `"quick OR fox"` 返回完全相同的结果。括号组与普通词并列时同样是 OR 的一个操作数：`rust (async AND tokio)` 即 `rust OR (async AND tokio)`。
- **得分合并**：`AND` 与 `OR` 累加文档命中的各操作数的 BM25 分数。`NOT` 只用于过滤；仅靠 `NOT` 命中的文档得分为 `0`。
- **语法宽松**：可以直接传入用户输入。没有操作数的操作符按普通词处理，多余的 `)` 被忽略，缺少的 `)` 自动补上。空的括号组不匹配任何文档，因此 `a AND ()` 返回空结果。
- **上限**：查询最长 8 KiB，括号与 `NOT` 最多嵌套 64 层，操作数最多 512 个。`try_search_advanced` 与 `QueryType::try_parse` 会对超限的查询报错；`search_advanced` 则返回空结果。
- **分词归分词器管**：解析器保留大小写，每个操作数独立分词。词的 OR 合并的是分词后的 token，而不是原始文本。
- **执行方式**：AND 逐桶先计算最稀有的操作数，其他操作数只看剩下的文档。在 `try_search_in_ids` 下，文档频率仍取整个索引的。IDF 每次查询只计算一次，使用 `ln_1p` 保证数值稳定。
- **`NOT` 适用于任意大小的索引**：补集是每个桶的一张位图，因此 `NOT a` 与 `a OR NOT b` 没有文档数上限。

示例：

```rust
let hits = index.search_advanced(
    "(brown AND fox) AND NOT (rare OR sleeps)",
    10,
    None,
);
```

OR 归一化会展平嵌套的 OR，即使混有 AND/NOT 分支，也统一合并直接的词项操作数。
同一个 OR 内重复的归一化 token 仅计分一次，冗余的 OR 括号不会改变评分；复杂分支仍贡献各自的分数。

---

## 8. 分词器体系

所有分词器均实现 `tantivy_tokenizer_api::Tokenizer`：

| 函数 | 作用 |
| --- | --- |
| `default_tokenizer()` | 在所有非字母数字处切分，再转小写、提取英文词干 |
| `jieba_tokenizer()` | 另外对含中日韩文字的词做分词（需开启 `jieba` 特性） |
| `TokenizerChain::builder(base).filter(f1).filter(f2).build()` | 包装任意其他分词器与过滤器，例如 `tantivy` crate 提供的 |
| `collect_tokens(tok, text, only)` | 统计文本的 token；传入 `only` 时只统计其中列出的 |

`jieba_tokenizer()` 先用同样的方式切分文本。不含中日韩文字的词，处理步骤与 `default_tokenizer()` 相同；含有的则替换为 Jieba 搜索模式的切分结果：`"北京市东城区长安街"` 得到 `北京`、`北京市`、`京市`、`东城`、`东城区`、`城区`、`长安`、`长安街`。切分结果保留各自在文本中的偏移，position 与原词相同。

不小于 32 **字节**（不是字符）的词会被丢弃，按转小写之前的长度计算。`collect_tokens` 还会丢弃单字节 token，从而去掉孤立的英文字母与数字；汉字至少占 3 字节，不受影响。

> **token 是索引格式的一部分。** 只有文本切出的 token 仍与建索引时一致，文档才能被查到并高效移除。两个内置分词器的输出与早期版本的 `tantivy` 流水线一致。token 由 `frostem`（词干）和 `jieba-rs`（分词）决定，因此只有 `src/tokenizer.rs` 中的 token 测试仍然通过时才能升级它们。`frostem` 任何一种语言有改动都会发布新的 minor 版本，所以在 workspace 清单中锁定到某一个。

---

## 9. 错误处理

```rust
pub enum BM25Error {
    Generic       { name: String, source: BoxError },
    Serialization { name: String, source: BoxError },
    AlreadyExists { name: String, id: u64 },
    TokenizeFailed{ name: String, id: u64, text: String },
}
```

`Generic` 包含 I/O 闭包返回的错误、缺失的分桶对象，以及超出 `try_search_advanced` 上限的查询；`Serialization` 表示元数据或分桶无法读取；`AlreadyExists` 与 `TokenizeFailed` 发生在 `insert` 期间（`TokenizeFailed` 最多截取文档前 256 字节文本）。

---

## 10. 配置与性能调优

```rust
let cfg = BM25Config {
    bm25: BM25Params { k1: 1.5, b: 0.6 },
    bucket_overload_size: 1024 * 1024,     // 1 MiB
};
let index = BM25Index::new("mem".into(), jieba_tokenizer(), Some(cfg));
```

调优建议：

- **$k_1 \in [1.2, 2.0]$**：文档较短且关键词密度高时，略微调大可放大高频词的影响。
- **$b \in [0.5, 0.9]$**：文档长度差异显著时选择 `0.75` 到 `0.9`；文档长度较为均等时建议下调至 `0.5` 附近。
- **`bucket_overload_size`**：小改动之后的 flush 会写出一到两个这么大的桶。较小的值（如 `64 KiB`）让频繁的 checkpoint 更便宜；较大的值（如 `2 MiB`）使加载时读取的对象更少，索引略小，稀有词的搜索也更快。

---

## 11. 测试与性能基准

测试覆盖范围：

- `cargo test -p anda_db_tfs --all-features`
- `cargo test -p anda_db_tfs`
- `cargo test -p anda_db_tfs --features full --example tfs_demo`
- 覆盖 insert / remove / search 正确性、损坏的分桶、旧分桶的转换、flush 的写入范围、压缩、查询解析、分词器的精确输出，以及包含更新与重启的模型属性测试。

基准命令：`cargo bench -p anda_db_tfs --features full --bench tfs_tokenizer` 与 `cargo bench -p anda_db_tfs --features full --bench tfs_index`。后者涵盖评分、数据变更、load/flush、压缩及中英文混合文本。早期的测量数据见[审查记录](anda_db_tfs_review.zh.md)。

---

## 12. 快速上手

```rust
use anda_db_tfs::{BM25Index, default_tokenizer};

let idx = BM25Index::new("notes".into(), default_tokenizer(), None);
idx.insert(1, "The quick brown fox jumps over the lazy dog", 0).unwrap();
idx.insert(2, "A fast brown fox runs past the lazy dog",     0).unwrap();
idx.insert(3, "The lazy dog sleeps all day",                 0).unwrap();

for (id, score) in idx.search("fox", 10, None) {
    println!("doc {id}: {score:.3}");
}

for (id, score) in idx.search_advanced("(brown AND fox) AND NOT sleeps", 10, None) {
    println!("doc {id}: {score:.3}");
}
```

持久化到本地文件系统可直接复用经过完整测试的 [`write_atomic` 辅助函数](../rs/anda_db_tfs/examples/support/atomic_file.rs)。它在目标文件旁创建临时文件，写入并落盘同步，随后执行原子重命名，在 Unix 平台上还会对目录执行 fsync。若崩溃进程残留了第一个临时文件名，该辅助函数会自动递增序号直至创建全新文件；绝不会误删可能属于其他写进程的现有临时文件。完整的可运行适配器参见 [`tfs_demo`](../rs/anda_db_tfs/examples/tfs_demo.rs)。

```rust
use std::{fs, path::{Path, PathBuf}};
use anda_db_tfs::{BoxError, BucketObject};
// 在应用中引入上述链接中的 write_atomic 函数

fn bucket_path(object: BucketObject) -> PathBuf {
    format!("./idx/b_{}_{}.bin", object.bucket_id, object.generation).into()
}

fs::create_dir_all("./idx")?;
let outcome = idx.flush_with(
    now_ms,
    4,
    |bytes| std::future::ready(
        write_atomic(Path::new("./idx/metadata.cbor"), &bytes)
            .map_err(BoxError::from)
    ),
    |object, bytes| std::future::ready(
        write_atomic(&bucket_path(object), &bytes).map_err(BoxError::from)
    ),
).await?;
for object in outcome.obsolete {
    let _ = fs::remove_file(bucket_path(object));
}

let idx = BM25Index::load_all(
    default_tokenizer(), fs::File::open("./idx/metadata.cbor")?, 4,
    |object| std::future::ready(match fs::read(bucket_path(object)) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err.into()),
    }),
).await?;
```

切勿在 flush 之前直接通过 `File::create` 打开已提交的元数据文件：无脏数据的 clean flush 不会触发回调，这会导致原文件被错误截断为空。`flush<W: Write>` 负责写入并刷新其 writer，但自身无法提供原子替换或文件系统物理落盘。若元数据回调返回了不确定结果，必须从持久化状态中重新打开。

---

## 13. 使用注意事项

1. **移除操作应传入原始文本**：`remove(id, text, now_ms)` 对文本分词以定位该文档的倒排记录。若词频之和与文档的词数不符（文本不对，或换过分词器），它会读取文档所在的整个桶：结果仍然正确，但更慢。文本已丢失时应使用 `purge_ids(&BTreeSet<u64>, now_ms)`，并一次传入所有 ID：每个受影响的桶只读一遍。
2. **`top_k = 0`** 返回空结果。
3. **Flush 协调**：本 crate 不负责 flush 的串行化，参见 [§5](#5-并发模型)。
4. **纯嵌入式架构**：本库专为在 AndaDB 进程内直接嵌入而设计，不提供 HTTP 或 gRPC 服务。如需远程访问，请使用 `anda_db_server` 或 `anda_db_shard_proxy`。

---

## 14. 参考资料

- Robertson & Zaragoza. *The Probabilistic Relevance Framework: BM25 and Beyond*, 2009.
- [`tantivy_tokenizer_api`](https://docs.rs/tantivy-tokenizer-api) - 分词器 trait 定义。
- 更多回归测试与设计讨论，请参阅 `rs/anda_db_tfs/src/bm25/tests.rs` 与 `tests/regressions.rs`。
