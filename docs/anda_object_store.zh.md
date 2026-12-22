# anda_object_store

[English](anda_object_store.md)

`MetaStore` 为 `ObjectStore` 增加了逻辑元数据与条件更新能力。
`EncryptedStore` 增加了分块 AES-256-GCM 加密能力，并采用相同的提交协议。二选其一即可；嵌套使用通常只会增加冗余的元数据 I/O。

## 存储布局与提交协议

```text
meta/<key>       CBOR 元数据：逻辑对象的提交点 (commit point)。
                 不超过 16 KiB 的对象，payload 直接存放在其中
gen/<key>.<id>   较大对象的有效载荷 (payload)，一旦发布即不可变
gen/<key>/<id>   同上，0.15 之前写入的形式
data/<key>       旧版无 generation 标记元数据所对应的遗留 payload
```

小对象的 put 只有一次后端写入：元数据文档自带 payload，没有第二个对象需要写入、读取或清理。较大对象的 put 先写入新的 generation payload，发布对应的元数据，随后以尽力而为的方式移除被替换的旧 payload。两个 builder 都可以用 `with_inline_limit(bytes)` 调整 16 KiB 的上限；设为 `0` 时每个对象都有独立 payload，与 0.15 之前相同。无论如何设置，读取都兼容两种形式。分块上传以及带有 attributes 或 tags 的 put 始终使用独立 payload。该上限还会被限制在 `max_metadata_bytes` 的一半以内。

如果内联后文档超过元数据字节预算，写入会改用独立 payload。复制或重命名内联对象时也会遵守当前的内联上限。

每个 generation 路径都是全新的，因此 payload 的 put、复制与分块上传都以覆盖模式单次写入：不做存在性探测、不用条件创建、也不做碰撞重试。下文的 128 位随机盐加进程级序号使碰撞概率可以忽略，单写入进程契约则排除了同一 key 上的外部写入者。

分块上传 (Multipart) 会先分配并注册全新 ID，随后直接启动后端的上传流程。它不会在磁盘持久化零字节的占位对象，因此中止操作 (abort) 或初始化失败绝不会泄露占位文件或产生多余的对象版本。在所有情况下，元数据始终是逻辑层面的唯一提交点。

新的 generation ID 包含 16 位十六进制的毫秒时间戳、32 位十六进制的随机盐 (128 位)，以及 16 位的进程级单调自增序号。即使发生系统时钟回拨或随机源重复，单调序号也能杜绝进程内部的 ID 复用；随机性则用于隔离不同的独立进程。读取器与 GC 同样兼容旧版的 `<16 hex>-<8 hex>` 格式。两种格式均严格要求全十六进制字符。

当 payload 与其他 key 的 payload 同级存放（`gen/<key>.<id>`）时，存储的 generation 以点号开头。0.15 之前每个 key 都有自己的目录，而文件系统后端不会删除目录，因此每删除一个 key 就留下一个空目录；AndaDB 每次更新都会创建并删除一个变更意图，相当于每次更新泄漏一个目录。不带点号的 generation 仍可读取、替换和回收；由于文件系统把文件名限制在 255 字节，最后一段路径超过 180 字节的 key 在新写入时也仍使用该形式。旧版本留下的空目录不会自动清理，可在关闭存储后执行 `find <root>/gen -type d -empty -delete`。

在元数据发布前发生的失败，会保留之前已提交的对象处于可读状态。在发布后发生的失败，可能意味着即使调用方收到了错误，新写入实际上已在后端生效。当元数据 put 或 delete 已到达后端却返回错误时，该 key 会从共享元数据缓存中驱逐，下一次查找将从存储后端重新加载已提交的权威状态。若 future 被取消，同步的 `Drop` 保护守卫无法执行异步的单 key 驱逐，只能使整个缓存失效。常规成功操作仅更新其自身的 key。

读取器先解析提交点，然后读取对应的不可变 payload。若该 payload 已被替换并回收，`get`、范围读取与复制操作在遇到 `NotFound` 时会重新解析该 key 并重试。缓存中已有更新的提交时直接使用，无需等待该 key 的写入者，否则读取后端。只有当该 key 的提交仍在变化时才会继续重试，因此与多次覆盖写竞争的读取不会把存在的对象误报为缺失。期间已被删除的 key 会被驱逐并报告 `NotFound`，其他刷新失败不改动缓存。这并非通用网络重试策略。由于历史 payload 会被回收，系统不支持历史版本寻址。

HEAD 请求（带 `head` 的 `get_opts`，忽略 range）在逻辑时间戳已知时仅由提交点应答，不再请求 payload。因此它不能证明 payload 仍然存在，也不返回后端 attributes；与列举一致，它报告的是逻辑对象，而逻辑对象存在当且仅当其提交点存在。0.10 之前的旧文档仍会访问旧版 payload，并报告其后端时间戳。

## 并发控制与条件操作

同一 wrapper 包装器的克隆实例共享其元数据缓存、按 key 的计算锁以及在途的 generation 注册表。后端自身无需实现 `Clone`。单独构建的不同包装器实例即使位于同一进程内，也不会自动共享该协调机制。

每个逻辑存储空间应保证单一协调写进程。在共享的包装器实例内部，针对同一 key 的数据变更被串行化，且该 key 的每次提交、重新加载与驱逐都发生在其按 key 的临界区内。因此缓存中的提交点就是该实例已提交的权威状态：put、复制与删除在缓存持有该 key 时直接从缓存解析当前文档，仅在未命中时才读取后端。在跨独立实例的场景下，针对不存在提交点的 `PutMode::Create` 由后端的元数据条件写入负责仲裁。跨实例的 `Overwrite`、`Update` 与 GC 必须依赖外部的单写入者协调机制。

包装器不会在软件层面模拟后端的条件写入。因此，若存储后端自身不支持条件元数据 put，则无法提供跨实例的逻辑 `Create`；在此类后端上必须依赖外部协调机制。

- `Create` 绝不替换已有提交点，即使元数据无法解码或校验失败。错误的加密密钥或调整后的资源限制不能让已有对象被视为不存在。显式 `Overwrite` 可以重建异常元数据；清理时绝不会跟随不可信指针。
- `Update` 要求提供当前逻辑 ETag，并在按 key 锁定的临界区内与已提交文档比对。元数据无效或不存在均无法满足该条件。不支持 `UpdateVersion::version` 并会返回错误。
- `if_match`、`if_none_match` 及时间条件均针对逻辑对象进行求值。ETag 条件优先于对应的时间条件（遵循 `GetOptions::check_preconditions` 规范）。
- `GetOptions::version` 返回 `NotSupported`；操作结果暴露 `version: None`。
- 重命名 (Rename) 采用“先复制后删除”策略，并非跨 key 的多对象原子事务。针对自身的重命名操作会验证其存在性与模式，而不会删除对象。

条件 copy/rename 在确认源元数据后、复制 payload 前检查目标提交点。目标已存在时直接失败，不会产生多余的 generation。小对象没有需要复制的 payload，会跳过该检查。最终的元数据条件写入仍会仲裁检查之后才创建的目标。

### 逻辑 ETag

ETag 是一个不透明的**提交身份标识 (commit identity)**，而非内容哈希校验和。新写入、复制与重命名操作生成填充的 URL-safe Base64 字符串，计算公式为：
`SHA3-256("anda_object_store.commit.v2:" || generation)`。
生成该 token 无需对全部 payload 进行哈希计算。连续提交中即便利载内容完全相同，也会产生不同的 ETag，防止陈旧 token 在 A → B → A 覆写后依然有效。条件操作继续将旧元数据中基于 payload 内容生成的旧版 ETag 作为不透明字符串接收与比对。不要试图从内容重新计算 ETag。

`MetaStore` 不负责校验 payload 字节的真伪。`EncryptedStore` 则通过 AES-GCM 块认证标签验证密文，并对其 sidecar 元数据单独执行认证。

## 元数据格式与向后兼容性

元数据采用紧凑的 CBOR 与 `cbor2` 进行序列化。通用字段包括：

| 字段 | 含义 |
| --- | --- |
| `s` | 逻辑字节大小 |
| `e` | 可选的不透明逻辑 ETag |
| `g` | 可选 generation：提交的身份标识，也是 payload 的指针；缺失表示旧版 `data/<key>` 布局 |
| `p` | 可选，小对象的 payload（`EncryptedStore` 存放密文）；此时没有 `gen/` 对象 |
| `m` | 可选的提交时间戳（Unix 毫秒） |
| `o`, `v` | 旧版后端 ETag/版本字段 |

`MetaStore` 在新写入中不再输出缺失的 `o`/`v`。加密元数据在序列化时保留它们，因为旧版认证 AAD 将其纳入了签名范围。加密元数据增加以下字段：

| 字段 | 含义 |
| --- | --- |
| `n` | 12 字节基础 Nonce |
| `t` | 按顺序排列的 16 字节分块 Tag 数组 |
| `c` | 用于加密该对象的块大小 (chunk size) |
| `av` | 块 AAD 版本：0 为旧版空 AAD，1 为绑定上下文的 AAD |
| `an`, `at` | Sidecar 认证 Nonce 与 Tag |

Sidecar 的认证字段涵盖逻辑路径、大小、ETag、Nonce、Tags、分块配置、generation 与提交时间。新引入的可选字段仅在存在时才追加至 AAD 中，从而保证对旧版封印文档的验证兼容性。`p` 不计入 AAD：`t` 中的分块 Tag 已经认证了它的每个字节，且其长度必须等于已认证的大小。

缺少 `g` 的 0.10 之前旧文档保持完全可读。覆盖写入操作会将其迁移至新的 generation，并尽力清理旧版 payload。复制与重命名操作保留源对象的 chunk-AAD 模式，显式记录其实际使用的 chunk size（即使旧元数据缺少 `c` 字段），并针对目标路径重新封印。因此，重新配置存储空间的默认 chunk size 不会影响已迁移对象的正常读取。格式只能向前演进：0.10 之前的程序无法读取 generation 布局；0.10 至 0.14 的程序会以 “invalid generation identifier” 拒绝 0.15 及以后写入的文档。

`m` 为 get/head/list 提供统一步调的逻辑时间戳。缺少 `m` 的早期代际元数据回退至 generation 自身的时间戳；两者皆缺失的更老元数据则回退至底层后端对象的物理时间戳（旧版 listing 与 payload 时间戳可能存在微小差异）。

## 加密机制与范围读取

加密算法采用 AES-256-GCM。密文长度与明文完全一致，因为认证 Tag 统一集中存放在 sidecar 元数据中。默认加密块大小为 256 KiB；若配置为 0 则自动规范化为 1 字节。应根据预期的范围读取模式选择合适的 chunk size；若使用极小的分块，需同步调大元数据大小限制。

吞吐取决于构建配置，因为加密算法是随调用方一起编译的泛型代码。在 Apple M1 Pro 上，AES-GCM 在 `opt-level = 3` 时约为 3,400 MB/s，在 `opt-level = 'z'` 时只有 86 MB/s。使用 `EncryptedStore` 的体积优化构建应单独提高相关 crate 的级别，实测约为 1,300 MB/s：

```toml
[profile.release.package]
anda_object_store.opt-level = 3
aes.opt-level = 3
aes-gcm.opt-level = 3
cipher.opt-level = 3
ctr.opt-level = 3
ghash.opt-level = 3
polyval.opt-level = 3
```

每个对象分配一个随机的 96 位基础 Nonce。单个块的 Nonce 保留前 4 字节，并将块序号累加至末尾 64 位的计数器中。块序号在单个对象内部严格唯一；跨对象的随机唯一性属于概率保证。单独 32 位盐在 65,536 个样本下的生日碰撞概率约为 39.3%；盐匹配**并不**代表完整的 96 位 Nonce 或计数器范围发生碰撞。密钥轮转规划必须基于块范围与 sidecar GMAC 调用的总上限进行评估，而非假设盐绝不重复。

新的分块 AAD 通过域隔离机制绑定了 chunk size 与块序号。固定的 52 字节 AAD 直接在栈上构建。只有在对应的分块 Tag 校验通过后，才会向外吐出明文。损坏或截断的分块将导致读取直接失败。

`get_opts(range)` 会将请求范围对齐扩展至完整的加密块边界，并在校验通过后对明文进行裁剪。对齐后不超过 1 MiB 的范围以一次 body 读取取回并原地解密（后端交出独占缓冲区时无需拷贝，本地文件即是如此）；否则文件后端会按 8 KiB 分块流式读取，且每块都要在阻塞线程池上读一次。更大的范围走解密流，从上游缓冲区中按有界批次（最多 64 KiB 或单个加密块，取较大者）复制到预分配的批次缓冲区。裁剪后的结果小于其明文缓冲区一半时，会复制到独立的小缓冲区，因此持有一字节范围不会保留整个加密块；完整流式批次仍直接移交缓冲区。上游存储后端可能仍保留其自身的缓冲区。HEAD 请求与空对象读取不会触发解密。`get_ranges` 同样会在响应缓冲区独占时原地解密。

`get_ranges` 会统一规划所有请求范围，对重叠分块去重，并在不填补空洞的前提下合并相邻范围。单个子请求上限为 8 MiB，或在配置分块更大时限制为单个加密块。最多支持 8 路并发请求。返回的片段严格按照初始输入顺序重组，小片段数据会被复制出来以防长期占用大缓冲区。超大范围请求占用的内存必然与返回的字节数成正比。

## 分块上传 (Multipart) 生命周期

加密上传将底层的加密分块与传输网络分段 (transport parts) 相互解耦。默认物理分段大小为 8 MiB，可通过 `with_multipart_part_size` 自定义；低于 5 MiB 的值会自动向上规范化。所有非末尾的物理分段必须具备相同的大小，即便调用方提供了不同大小或未对齐的输入。这严格匹配了 [Cloudflare R2 Multipart 上传](https://developers.cloudflare.com/r2/objects/upload-objects/#part-size-limits) 所要求的等长分段规范。在发出完整的物理分段后，不足一段的残余尾部会被复制到独立的缓冲区中，避免继续持有庞大的密文内存块。底层后端的对象/分段最大限制依然生效。

Wrapper 会同步锁定分段序号；调用方可以并发 await 返回的 part future。所有返回的 part future 必须全部成功后方可执行 complete 提交。任何分段的失败、丢弃，或 payload 物化阶段的取消/失败，都会使该上传进入终态：必须执行 abort 并重新发起上传。被取消的尾段绝不会在后续成功的 complete 中被隐式漏掉。

一旦 payload 物化成功，元数据发布即使失败也可以重试，而无需重复调用后端的 complete。首次尝试会记录先前的提交标识。重试仅在提交点未发生变化或已指向当前上传时才会成功，同时还会核对已完成的 payload 是否依然存在且大小匹配。这防止了陈旧的重试覆盖已确认的新提交（即便清理逻辑将旧 payload 遗留在存储中）。在报告成功后重复调用 complete 将直接返回原始结果。

提交时间戳在按 key 互斥锁内、通过重试检查后、真正发布新元数据之前生成，加密元数据也在此时签封。发布失败后的重试使用新时间戳；如果 generation 已提交但响应丢失，重试保留已提交的时间戳和 ETag。

Abort 操作在底层后端清理完成后才将句柄标记为 aborted，因此明确的 abort 或 delete 失败支持安全重试。若 payload 物化已完成，abort 会在按 key 的写锁保护下重新读取元数据，仅当该 generation 尚未提交时才执行物理删除。因此，不确定的元数据响应绝不会导致 abort 误删已提交的对象。成功完成、成功中止及物化失败均会释放 GC 注册；完成后的句柄无需被显式 drop 即可被 GC 正确感知。对于存在失败分段的上传应执行 abort 以释放后端资源；直接 drop 仅能释放本地 GC 注册，云厂商内部未完成的分块会话仍依赖云服务商自身的生命周期规则清理，GC 不会主动枚举或终止此类云端会话。

## 元数据缓存与资源配额

两个 Builder 均保留了旧有的条目数量参数，并默认配置 64 MiB 的**预估键/值字节预算**。小对象的 payload 与元数据一起缓存，并计入该预算。加权准入机制可限制大尺寸 Tag 表的内存占用。Moka 的缓存驱逐是异步执行的，且存在额外的记账与分配器开销；这并不是进程 RSS 的绝对硬上限。

- 元数据 TTL 默认为 1 小时。
- 加密元数据额外增加 20 分钟空闲超时 (idle timeout)。
- `with_meta_cache_bytes(bytes)` 设置字节预算。
- `with_meta_cache_ttl(ttl)` 设置 TTL。

缓存只属于一个 store 及其克隆。文档只有在通过认证、编码大小与结构校验后，或由本实例自己提交时才会进入缓存，因此命中缓存时不再重复校验。

冷读取和 listing 都在与提交操作相同的按 key 互斥锁内加载、校验并填充缓存。重复 listing 及随后的读取可以复用这些条目，避免重新获取 sidecar；listing 不会在新提交之后插入旧快照。已删除条目和兼容模式下无法解码的 CBOR 会被跳过且不缓存，语义或认证失败仍会返回错误。

`with_metadata_limits(MetadataLimits { ... })` 可配置以下默认限制：

| 配额项 | 默认值 |
| --- | --- |
| 编码后元数据字节数 | 64 MiB |
| 逻辑对象大小 | 1 TiB |
| 单对象最大加密分块数 | 4,194,304 |

配额组合生效。编码后元数据的大小可能先于分块数达到上限。系统会在流式传输过程中持续检查实际载荷大小，包括在声明长度不准确的情况下。认证的大小、分块大小与 Tag 数量之间的数学关系必须自洽。对于超大合法对象应显式放宽配额限制；过小的分块可能导致元数据体积超过 payload 本身。超出配额将直接返回错误，而非发布不可读取的损坏对象。

## 垃圾回收与元数据损坏处理

`collect_garbage()` 使用 `GarbageCollectionOptions::default()`；可配置版本支持指定逻辑前缀和并发请求数（默认 8）。

GC 列举 `gen/` 与 `data/` 下的 payload 对象，并在按 key 变更锁保护下重新读取、认证该 key 的元数据，逐个核对。未被文档引用的 payload 在同一临界区内删除。内存占用恒定；小对象没有 payload 对象，因此没有任何开销。每个 payload 读取一次元数据。出错时立即停止，此前删除的都是已核实的垃圾。

同进程内的读写可以与 GC 并发。两个服务均在启动后于后台执行 GC，只回收已成功打开的数据库前缀下的文件。未指定前缀时，GC 会将整个存储空间视为自己管理的范围，包括 `data/` 下的所有文件。

无法识别的 generation ID、在 GC 开始时或之后生成的 generation，以及已注册的在途 payload 均会被安全跳过。对于可解码但未通过认证、或结构非法的异常文档，系统采取保守策略（与完全无法解码的元数据相同）：保留其所有的 payload。拉取失败将直接中止 GC。

覆盖写入或删除后的旧 payload 清理遵循完全相同的校验策略。显式修复操作可以替换或删除损坏的提交点，同时绝不盲目跟随不可信的 payload 引用。包含路径分隔符的伪造 generation 无法将清理操作重定向至其他 key。

严格模式下的加密 listing 会直接拒绝遗留或无法解码的元数据。兼容模式下的 listing 会跳过无法解码的文档并输出警告，但依然会坚决拒绝元数据认证失败的对象。兼容读取允许访问合法的未认证旧版对象；在系统完成迁移后应开启严格模式以关闭该回退路径。

## 请求上下文与错误处理

调用方的 Extensions 会透传至元数据 get/put 子请求，以及支持 Extensions 的 payload API（包括 copy 与 multipart 发布）。Get 结果保留 payload 响应的 Extensions。内联对象读取保留本次元数据 GET 响应的 Extensions，直接命中缓存时则返回空 Extensions。Put/complete 结果暴露元数据提交响应的 Extensions。带分隔符的 listing 保留后端 listing 响应的 Extensions。

ObjectStore 的 delete/list/get_ranges 接口不携带请求 Extensions；不要依赖它们实现每次命中元数据缓存时都必须执行的鉴权。鉴权应配置在调用方与 store 的边界处。

错误类型采用 `object_store::Error`：在被 wrapper 重映射的地方返回逻辑 NotFound、AlreadyExists、Precondition；底层后端错误与校验错误保留其详细诊断信息。后端失败并不证明未发生物理变更。非法的版本寻址在 get 时返回 `NotSupported`，在 update 时返回 `Precondition`。

## 本地文件系统组合与耐久性

```rust,no_run
use anda_object_store::{EncryptedStoreBuilder, MetaStoreBuilder};
use object_store::local::LocalFileSystem;

# fn configure() -> object_store::Result<()> {
let plain = MetaStoreBuilder::new(
    LocalFileSystem::new_with_prefix("./db")?.with_fsync(true),
    10_000,
).build();
let encrypted = EncryptedStoreBuilder::with_secret(
    LocalFileSystem::new_with_prefix("./encrypted-db")?.with_fsync(true),
    10_000,
    [7; 32], // 生产应用中请传入受管理的密钥
).with_meta_cache_bytes(64 * 1024 * 1024).build();
# let _ = (plain, encrypted);
# Ok(())
# }
```

服务入口与存储示例在本地写入时均开启了 fsync。在 `object_store 0.14.1` 中，这会在受支持的平台上对 put/copy/rename/multipart 完成操作同步写入文件及受影响的目录。这是以写延迟换取耐久性的取舍。**注意：它不会对独立的 delete 操作执行 fsync**，且目录 fsync 取决于操作系统平台。不要开启 `with_automatic_cleanup(true)`：删除操作清空某个目录时，可能在另一个 key 正于其中创建文件的瞬间把目录删掉，导致后者以 “Unable to create dir” 或 “Unable to open file” 失败。因此，无论是该选项还是 `FaultStore`，都不能证明所有操作均具备端到端的整机断电耐久性。需要独立删除耐久性的部署必须选择能提供该保证的存储后端。真实的设备/控制器断电测试与进程/future 级别的故障注入测试属于不同维度的验证。

## 故障注入与测试验证

`FaultStore` 是用于混沌测试的包装器，具备共享的 `FaultHandle` 控制器。故障预算统计所尝试的变更阶段，包括 `MultipartStart`、`MultipartPart`、`MultipartComplete` 与 `MultipartAbort`。为保证兼容性，Put 规则同时匹配 `MultipartStart`。定向规则可匹配 copy/rename 的源路径或目标路径。

故障类型包括：操作前 Error/Crash、仅针对普通 Put 的 TornWrite、ErrorAfter（后端成功但响应丢失），以及一次性门控 PauseBefore/PauseAfter。针对 multipart part 的 PauseBefore 发生在后端分配分段编号之后；激进的后端此时可能已缓冲了该分段。Complete 依然是独立的拦截发布事件。在某一请求触发模拟崩溃后，之前已准入的其他在途请求可能仍会执行完毕。

`mutation_log()` 记录所有已准入的请求（包含后端失败）。使用 `event_log()` 可细分区分 Attempted、BackendSucceeded、BackendFailed、ResponseFailed 与 Cancelled。BackendSucceeded 仅代表后端接口返回了 Ok，并不代表底层硬件已完成物理落盘。仅在请求静止空闲时才可重置控制器。

```bash
cargo test -p anda_db_utils -p anda_object_store --all-features --locked
cargo clippy -p anda_db_utils -p anda_object_store --all-targets --all-features --locked -- -D warnings
CARGO_PROFILE_BENCH_LTO=false CARGO_PROFILE_BENCH_OPT_LEVEL=3 cargo bench -p anda_object_store --bench storage
```

测试套件涵盖 InMemory/LocalFileSystem trait 一致性、旧版格式兼容、CAS/ABA 与并发检查、认证清理、未知结果与取消处理、分块上传重试、缓存信任边界、大小配额、范围查询 oracle 及请求/响应 Extensions。基准测试套件记录延迟、分配次数、累计分配字节数与最大单次分配。微小范围测试另行记录持有结果期间的存活堆分配，条件复制测试记录后端复制次数和剩余目标 generation 数量。真实的云端集成与物理断电测试需结合具体生产部署环境单独验证。

### 本轮修复的性能对照（2026-09-23）

使用相同的扩展 benchmark 和解析后的依赖，对比 `308c5cd` 的实现与本轮修改。环境为 macOS arm64、Rust 1.98.1，两侧均设置 `CARGO_PROFILE_BENCH_LTO=false CARGO_PROFILE_BENCH_OPT_LEVEL=3`。交替运行修改前后版本各三次，每个场景预热两次、采样 15 次；下表耗时为三次运行中位数的中位数。这是带分配计数器的本机微基准，不代表云端吞吐。

| 场景 | 修改前 | 修改后 |
| --- | ---: | ---: |
| 默认 256 KiB 块、偏移 100 的一字节范围：持有堆字节数 | 262,168 | 1 |
| 同一范围的读取耗时（µs） | 119.38 | 119.04 |
| 目标已存在的条件复制耗时（µs） | 4.46 | 0.96 |
| 条件复制共尝试 17 次的后端复制次数 | 17 | 0 |
| 100 个加密对象，冷列举后的重复列举（µs） | 180.42 | 61.29 |
| 100 个加密对象，冷缓存列举（µs） | 179.38 | 297.42 |
| 100 个已缓存普通对象的列举（µs） | 52.92 | 58.04 |
| 加密对象全量读取 4 MiB（µs） | 2,341.92 | 2,371.33 |

小范围读取减少了结果长期持有的内存，仍需解密完整块。列举填充缓存增加了首次扫描成本，后续扫描可节省 sidecar 读取及认证。请求计数回归测试确认：三个对象的两次列举加一次 head，在缓存启用时仅获取三次元数据，禁用缓存时则为七次。条件复制被拒绝后只保留原目标 generation；成功的条件复制会多一次元数据 HEAD，以避免目标已存在时的无效 payload 复制。

### 本轮修复的性能对照（2026-09-24）

对比 `46e3798` 与本轮修改。环境为 macOS arm64、Rust 1.98.1，两侧均设置 `CARGO_PROFILE_BENCH_LTO=false CARGO_PROFILE_BENCH_OPT_LEVEL=3`，使用相同的扩展 benchmark（本地盘加密用例为本轮新增）。修改前后交替运行各两次，下表耗时为两次运行中位数的中位数。微秒级的 InMemory 用例在两次运行间波动可达 2 倍，未观察到超出噪声的差异。

| 场景 | 修改前 | 修改后 |
| --- | ---: | ---: |
| 本地盘加密读取 64 KiB（µs） | 263.17 | 126.50 |
| 本地盘加密读取 1 MiB（µs） | 1,865.71 | 718.48 |
| 同一 1 MiB 读取：累计分配字节数 | 4,200,891 | 1,055,158 |
| 本地盘加密 `get_ranges`，64 KiB 对象（µs） | 152.23 | 106.71 |
| 本地盘加密 HEAD，已缓存（µs） | 56.23 | 0.88 |
| 本地盘加密覆盖写已缓存 key（µs） | 828.29 | 483.54 |
| MetaStore 本地写入，关闭 fsync（µs） | 763.17 | 397.98 |
| MetaStore 本地写入，开启 fsync（µs） | 33,091.96 | 19,441.31 |

不超过 1 MiB 的范围以一次 body 读取代替 8 KiB 分块，并直接在文件后端返回的缓冲区中解密。已缓存 key 的提交省去元数据 GET，payload 写入不再使用条件创建，HEAD 不再请求 payload。

### 小对象内联的性能对照（2026-12-22）

对比 `30888d6` 与本轮修改。环境为 Apple M1 Pro、macOS 27.3、Rust 1.99.1，`opt-level = 3`，本地文件系统。新旧版本交替运行各两次，取两次中位数的平均值。测量时机器上还有其他构建任务，约 20% 以内的差异属于噪声。

| 场景 | 修改前 | 修改后 |
| --- | ---: | ---: |
| MetaStore 新建 1 KiB，开启 fsync（ms） | 28.8 | 13.1 |
| MetaStore 覆盖 1 KiB，开启 fsync（ms） | 25.1 | 12.2 |
| MetaStore 新建 1 KiB，关闭 fsync（µs） | 504 | 229 |
| MetaStore 冷读 1 KiB（µs） | 88 | 47 |
| MetaStore 缓存命中读 1 KiB（µs） | 40 | 0.7 |
| EncryptedStore 新建 1 KiB，开启 fsync（ms） | 32.1 | 11.1 |
| EncryptedStore 缓存命中读 1 KiB（µs） | 41 | 1.1 |
| AndaDB 插入，开启 fsync，每文档（ms） | 30.3 | 11.6 |
| AndaDB 刷盘 30 个文档，开启 fsync（ms） | 779 | 306 |
| 同一文档更新 500 次后的目录数 | 533 | 7 |

不经包装器直接新建文件，开启 fsync 时约需 10.5 ms，因此小对象写入的成本已接近它所写的那一个文件。64 KiB 的对象仍需两次写入，差异未超出噪声。
