# onyx-chunklet

独立的用户态 RAID / 块编排引擎（crate），借鉴 HPE 3PAR / Primera 的 chunklet 抽象，
为 onyx-storage 提供"灵活的混合 RAID 后端"。自己一个 git 仓库，独立构建、独立测试。

**当前定位**：与 metadb 同期，**完全独立于 onyx 主线**。Phase 8 之前不接 onyx 的写
路径，所有验收都靠自己的 `chunkletctl` / soak harness 在 sparse file + nvme-box
上完成。

## 构建与测试

```bash
cargo build
cargo test                    # unit + integration
cargo build --release
cargo test --release          # 推荐：rebuild 测试在 debug 下要 3 分钟，release 18s
cargo test -- --ignored       # fault injection / 长跑，发布前必跑
```

测试覆盖率目标 90%+。`--ignored` 用例不是可选，是 phase gate。

**Rebuild 测试在 sparse file 上慢的原因**：每次 rebuild 整个 chunklet（1 GiB）需要
~1024 次 1 MiB pwrite/pread 系统调用，加上 tmpfs/overlayfs 的稀疏文件页分配开销，
debug build 单个 rebuild 测试要 ~40s。release build 快得多。真盘 NVMe 上不存在这
个问题（fsync + DMA 比 tmpfs 快得多）。

## 架构脉络

抄 HPE 三层抽象，砍掉对 onyx 无用的部分（fast/slow chunklet、双控 owner/backup
owner、cage/magazine 物理拓扑）：

```
PhysicalDisk (PD)
  ↓ admit + 切片
Chunklet (固定 1 GiB, 落在某 PD 的某偏移)
  ↓ Allocator: 按 HA 域选 PD, 选 chunklet
LogicalDisk (LD): RAID 0/1/10/5/6 over chunklet set
  ↓ CPG: 声明式池, lazy 增长 LD
Volume / 上层 client (Phase 8: onyx BlockBackend)
```

LD 暴露给上层的形状 = **线性虚拟设备**（`read_at` / `write_at` / `block_size` /
`strip_size` / `capacity`）。RAID 编码、stripe 切分、degraded 处理全部在 LD 内部
完成，对调用者透明。

## 模块地图

| 模块 | 路径 | 职责 |
|------|------|------|
| types | `src/types.rs` | `PoolId` / `PdId` / `ChunkletId` / `LdId` / `CpgId` / `Lba` 等 typed newtype |
| error | `src/error.rs` | `ChunkletError` 统一错误 + `Result` 别名 |
| io | `src/io/` | `AlignedBuf`（sector-aligned）+ `RawDevice`（O_DIRECT 完整传输循环）|
| pd | `src/pd.rs` | `PhysicalDisk`：打开 raw block dev、属性探测、IO 分发 |
| superblock | `src/superblock.rs` | 每盘 superblock COW pair + crc + manifest 编解码 |
| bitmap | `src/bitmap.rs` | per-PD chunklet 状态表（free / used / spare / bad / migrating）|
| pool | `src/pool.rs` | `Pool`：注册 PD、init/scan/admit、跨盘 superblock 多数派裁决 |
| allocator | `src/allocator.rs` | 跨 PD 选 chunklet（HA 域约束 + balance + spare 预留）|
| ld/ | `src/ld/` | `LogicalDisk` trait + raid0/raid1/raid5/raid6 实现 + stripe 计算 |
| cpg | `src/cpg.rs` | `Cpg`：声明式池策略 + 按需扩 LD（Phase 7） |
| spare | `src/spare.rs` | spare 池 + rebuild 调度 + 多对多 worker |
| scrub | `src/pool/scrub.rs` | 整条读出来比较；读不出来的补写，对不上的只报告，交给有校验值的上层 |
| 带校验的读 | `src/pool/checked.rs` + `src/ld/solve.rs` | 上层说"读到的不对"时，逐个试别的盘能推出的答案 |
| 清零 | `src/pool/zero.rs` | 新 LD 用到的 chunklet 先变成全零 |
| metrics | `src/metrics.rs` | 运行时计数器/延迟累计，供 soak 和诊断脚本读取 |
| testing | `src/testing/` | 故障注入点（IO error / partial write）+ sparse-file harness |
| bin | `src/bin/` | `chunkletctl`（CLI）+ `chunklet-soak`（standalone soak） |

## 关键不变式（动之前先读）

### 锁定的设计决策（不要回头讨论）

- **Chunklet size = 1 GiB 固定**。落在 superblock 的 `chunklet_size_log2 = 30`。改这个 = 数据迁移。
- **HA 域**：枚举有 `Pd / Numa / PcieSwitch`，**目前只实现 `Pd`**。其它返回 `Unsupported`，留着以后填。
- **Manifest 完全 on-disk**：每块 PD 头/尾各一份 superblock + bitmap，COW pair（`gen_a` / `gen_b` 双槽轮换）。**不依赖 metadb / 不依赖任何外部 KV**。这是 chunklet 站得住的根本——onyx 集成后 metadb 才能放心住在某个 chunklet LD 上而不形成循环依赖。
- **dm-style stack-on-top 不做**：chunklet 不暴露 ublk / 不做 device mapper。上层（Phase 8 的 onyx）通过 `BlockBackend` trait 直接调 LD。

### 锁序

- **PD IO 锁**：`PhysicalDisk` 内部不持锁，O_DIRECT pread/pwrite 由 OS 内核同步。多线程并发安全。
- **Pool manifest 锁**：`Pool::manifest_lock: Mutex<()>`。修改任意 PD superblock / 跨 PD allocator state 必须持有。
  顺序是 `manifest_lock` → LD 的 `io_lock`；写路径登记漏写前必须先放掉 `io_lock`。读路径（`pool.find_chunklet(...)`）走 `RwLock<PoolState>::read()`，不需要 manifest lock。
- **LD lifecycle 锁**：每个 LD 一个 `RwLock<LdState>`。**写出 stripe 时只持 `read()`**（多 stripe 可并发），**rebuild / drain / 删除 LD 持 `write()`**。
- **Allocator 锁**：`Allocator::inner: Mutex<AllocatorInner>`。粒度全局——分配是低频路径，加锁可接受。绝不在持 allocator lock 时做 IO。
- **跨 PD 取锁**：必须按 `PdId` 升序，避免和 rebuild worker 死锁。

### Superblock COW pair（crash safety 的核心）

每块 PD 头部布局：

```
offset 0           : superblock slot A (4 KiB, header + manifest body + CRC32C)
offset 4 KiB       : superblock slot B (4 KiB, 同上)
offset 8 KiB       : chunklet bitmap + state table (变长, 按 chunklet 数对齐到 4 KiB)
offset 1 MiB       : 第一个 chunklet 起始
...
末尾 1 MiB         : tail mirror (slot A + slot B + bitmap 的镜像副本)
```

写顺序铁律：

1. 算新 manifest body → 写到当前 inactive slot（gen 较小那个）→ fsync
2. 读回校 CRC（trust-but-verify）
3. 同样写 tail mirror 的 inactive slot → fsync
4. 内存里 bump active slot
5. 下次写从新的 inactive 开始，确保任何时刻**至少一个完整副本**可读

恢复时四份 superblock（head A/B + tail A/B）各自校 CRC，挑出最高 gen 的有效 body
作为这块 PD 的内容。跨 PD 用哪一份见下一节。

### 池级列表与漏写登记（盘离开又回来时靠它不丢数据）

每块 PD 都存一份池级列表（pd_list / ld_list / cpg_list）。规则全在 `src/pool/view.rs`：

- **改列表只能走 `Pool::commit_view`**：整份写到所有在册 PD，至少 `n - n/2` 块落盘才算数，
  不够就在所有 PD 上重写旧列表（gen 更高，压过那块写失败、但可能已落盘的 PD）。
  `PhysicalDisk::commit_manifest` 只准改这块 PD 自己的 bitmap / spare_pct。
- **新盘先拿到新列表，再告诉其他 PD**（`Pool::commit_new_pd`），gen 与这次变更相同，并计入法定数。
  擦盘后、通知其他 PD 前崩溃，打开时会接着做完（`is_before_replacement`）。
- **打开时选哪份**：先看有没有一份被读多数（`n/2 + 1`）持有，没有才取 gen 最高的。
  单盘 gen 不能直接比：旧池的 gen 是各盘自己数的，离开过的盘可能更高。
- **有 PD 缺席时**，下一次改列表的 gen 直接跳过 2^32，保证压过缺席盘上的任何 gen。
- 提交失败只有真正的 IO 错误（`ChunkletError::is_device_fault`）才算到盘头上。

漏写（一次写跳过了某块 PD：缺席、已判坏、或当场写失败，靠冗余完成）：

- **立刻作废**：在放掉这次写的 stripe lock 之前置 `PhysicalDisk::set_out_of_date`。之后读它等同读坏盘
  （走重建），写它不算有效副本（`FaultReporter::absorb`），也不再往上面分配。盘重新响应也一样。
- **作废前先看全池**：作废整块盘只在每个 set（不只是正在写的这个）没有它也凑得齐数据时才做
  （`Pool::can_lose`）。否则盘继续用，只作废漏写的那个 chunklet（`set_chunklet_out_of_date`），
  别的数据可能只剩它这一份。**不能**改成"报错但不作废"：条带已经写了一半，下一次增量写会把错的校验
  算成对的。锁序是 stripe lock → `faults.unrecorded` → `PoolState`，持有 `PoolState` 时不准拿
  `unrecorded`。自动隔离走 `Pool::isolate_pd`，规则相同；`mark_pd_failed` 不检查，留给不再响应的盘
  和人工操作。
- **先登记再确认**：整盘作废的，在其他 PD 上记 `FAILED | MISSED_WRITES`
  （`Pool::record_missed_writes`）；单个 chunklet 作废的，在它自己的盘上标 `Bad`
  （`Pool::record_missed_members`），之后由 rebuild 换掉。登记成功才能向上层返回成功；盘头也写不进去时
  这个 LD 的写全部报错，直到它写得进去、这个 chunklet 被重建换掉、或整盘可以作废。只读的降级打开不登记，
  盘回来照常可用。
- **"没有好数据"只有一个判据**：`PhysicalDisk::has_good_data`（没漏写且没标 `Bad`），成员级是
  `Pool::is_lost`。rebuild 换掉谁、rebalance 能搬谁、watchdog 要不要起重建都用它，不要另写。
- **chunklet 不准和列表在同一次提交里释放**（`commit_view` 已经分成两次：先列表 + 占用，落盘后才释放）。
  中途崩溃、或变更失败后收回时又坏一块盘，旧列表都会继续有效，它指着的成员却已经是 Free：会被重复分配；
  本来标了 `Bad` 的，打开时会补成 Used，旧数据变成好的。
- **只改一块在用 PD 的 bitmap 走 `Pool::commit_on_pd`**，不要直接调 `commit_manifest`：漏过一次列表变更的
  PD（`is_behind`）不接受自己的提交，要先补写列表。
- **写失败过的 PD**（`is_unreliable`，重开池清零）只在没有别处可放时才当重建目标，否则重建每次都败在它上面。
- 登记要拿 `manifest_lock`，所以**长操作不准整段持有它**（scrub / rebuild / rebalance 都是分批）。
- 带 `MISSED_WRITES` 的 PD 不能 `clear_pd_failed`，只能重建后 `reintegrate_wipe`。
- **写失败超过冗余**（返回错误，成员不作废）的 RAID5/6 条带记入 `FaultReporter::note_parity`：校验不可信，
  整条重算成功之前不准走增量写（PDW/RMW）。盘上的写前记录会一直留着，重启后接着算。
- 重建 / 搬迁每批都要查 `out_of_date_pd`，中途漏写的 PD 不能当数据来源；提交前再查一次目标盘。
- **成员被判"数据是错的"**（scrub、`mark_chunklet_bad`）时，在 `io_lock.write()` 下调
  `LdRuntime::has_wrong_data`：正在重建的那个 set 已经从它算出来的也是错的，整个 set 重来。
  只是漏写的成员不用：漏写之前读到的都是好的，漏掉的那次写已经转发给新成员。
- **已经填好的 set 一定要提交**，后面的 set 出错也一样：数据来源的盘可能刚坏，新成员就是唯一的好副本。
- **坏盘期间写也必须按批**（`raid6/batched.rs`）：缺成员或正在重建的 set 和别的一起批量写，新成员也在同一批里
  转发（`r6_write_forward`，先转发再看写的结果）。曾经整批退回一条一条写：一批 40~200 ms，期间一直持
  着范围锁，要重算坏盘数据的读全在等。
- **drain 直接拷贝成员自己的数据**（`ShadowTarget::copy_source`），读不出来才用校验重算：write hole 之后
  校验可能对不上，重算会毁掉好数据。
- **scrub 标 `Bad` 前先看这个 set 还缺不缺得起**（`commit_bad_marks`，每扫完一个 set 就标，和写路径一样在
  `faults.unrecorded` 下决定）。缺不起就只告警，带错的那份留着用；标记写不进盘头就撤销，不能让 LD 停写。
- **已知限制**：校验不可信的条带（`Pool::unreliable_stripes`）还没修好又坏了盘，或**缺着盘时崩溃**，降级读和
  重建会从不可信的校验算出错数据，不报错（报错会让重建永远做不完）。drain 时一个 set 读失败超过
  `MAX_FAILED_COPIES` 次、其余改为重算，也一样。靠上层 CRC 发现。

### 盘不报错但给错数据（scrub 和带校验的读，2026-12-28 起）

- **scrub 只补写读不出来的块（而且其余的都要对得上）；对不上的一律不改，看起来再明显也不行**，只报告
  （`ScrubMismatch::repaired = false`），由上层用校验值判断。两个反例（`ld::solve` 的 `what_looks_clear_is_not`）：
  往错的条里写过一部分，错就进了 P 和 Q，看起来像那条数据错了，其实它已经对了；旁边有一条悄悄错着的时候换盘重建，新算出来的也错，
  跟用过的 P 对得上，只有 Q 还知道真相，看起来却像 Q 坏了。三副本镜像同理：从错的那份重建出来的，和错的凑成多数。
- 补写后读回来还是不对才标 `Bad`；整块盘读不了不算 scrub 的事。
- **`LogicalDisk::read_checked`**：调用者有校验值。读到的不对时，逐个试"哪几条错了"的答案，调用者说对就用它。
  **写回盘上的只有调用者要的那几块里、校验值管到的那一段**（`mend`：块的头尾能不动就不动），同一条带的别的数据和校验条都不碰：
  条带里有两处错时，算出来的答案在这里对、在别处可能正好是错的。等条带里的数据都确认过，再 `Pool::make_parity_fit` 从数据重算校验
  （返回 `skipped` = 有读不出来的或缺盘的条带，没动）。
  读到的对了、但条带本身不一致时，条带记在 `Pool::take_damaged_stripes` 里（只在内存），onyx 尽快整条核对：剩下的错加上一块坏盘就可能超过两处。
- 盘很慢才报错时不能一块一块等下去（写入在等条带锁）：每块盘累计 1 秒（`PATIENCE`）就不再问它。
- 它们都在 `io_lock.read()` 和条带锁下做，不和写入抢；scrub 按段放锁，前台最多等一段。缺成员的 set 跳过并计数。
- 修复不登记写前记录：它只把条带改得更接近正确，改到一半崩溃，剩下的下次照样能发现、能修。
- **新 LD（和扩容的部分）用到的 chunklet 先清零**（`zero.rs`）：小写入是按"旧校验加变化量"改的，初始校验不对就一直不对，
  坏盘时才发现数据算不出来。能靠 discard 变零的读回确认，不行就写零。清零是一轮一轮做的，每轮都要确认盘还是原来那块（`Arc` 相同、没有
  `Failed`）：盘可能中途坏了又换回来，同一个位置已经有别的数据。盘 discard 之后不保证是零的，discard 过就不能再当它是零。
- 改这些跑 `ld::solve`、`pool::checked` 的单元测试、`tests/scrub.rs`、`tests/fresh_ld_parity.rs`。

### 写前记录（崩溃后只核对写到一半的条带）

RAID5/6 写到一半时崩溃，校验和数据对不上，坏盘时会算出错数据，连这次没写的块也一起错（write hole）。所以每次写之前先
在盘上记下要写哪些条带（`src/ld/intent.rs`），下次打开只核对这些（`src/pool/resync.rs`），不用全盘 scrub。

- **任何会改校验的写都必须夹在 `FaultReporter::begin_write` 和 `note_parity` 之间**，持着这些条带的锁。现在有
  五处：RAID5/6 各自的批量写和 `submit_set_absorb`，加上 `discard_in_ld`。新加写路径漏了它，崩溃测试不一定抓得到。
- 记录在每块 PD 头部保留区的 96~104 MiB：256 个槽，每槽 32 KiB，写在"容错数 + 1"块盘上（RAID6 三份）。写完
  **不清除**，槽直接给后面的用；每条记录带着"当时最老的未完成序号"，最新一条就说明了哪些还算数。没升
  `SUPERBLOCK_VERSION`：老版本不碰这块区域，只是崩溃后不会修。
- 盘有易失缓存时，**任何记录都要等一次 flush 成功才能释放槽**，不管它是写完了还是"不用再看了"（攒够 64 条一起
  flush）。要刷的是崩溃后可能回来当好盘的全部盘（`pds_that_can_be_back`），不只是现在在用的。有盘刷不成就一个也不
  释放，槽用完后写入直接报错；不能在这里等，隔离那块盘要的锁正被写入拿着。盘都是直写的就没有这一步。
- 数据条永远是对的（新的或旧的都行，没人被告知写完了），所以修 = 从数据重算校验。**缺盘时**不一定算得出来：
  RAID6 缺一块数据盘，P 和 Q 算出来一致就是好的（记进 `recheck`，盘回来后再看一次，它带回来的可能是另一个版本）；
  否则留在 `torn`，记录也留着，盘回来就能修好，回不来就由重建定案，之后把校验改成和它一致。
- 修复的时机：打开池、搬迁结束、scrub 开始前、`clear_pd_failed` 之后，以及上层定期调的 `Pool::resync`（没有
  要修的时候几乎不花时间）。正在被重建填充的 set 先不动，否则新校验到不了新成员。
- **有盘漏写时，记录要留到"谁漏写了"落盘之后**：写是靠冗余成功的，但这时崩溃，那块盘重开后会被当成好盘，带着
  旧数据，校验对不上。`note_parity` 看 `unrecorded` / `unrecorded_members` 不空就把条带放进 `recheck`、留下记录；
  登记成功后 `settle_rechecks` 一起放掉（漏写的盘已经回不来了，条带不用再看）。
- 一个 LD 留下的记录超过 32 条、或全池超过 56 条，就把最多的那个 LD 的合并成最少的几条（`merge_records`）：总共只有
  256 个槽，反复写失败不能把别的条带的记录挤掉。其中 16 个槽普通写入不用，专门留给合并，不然缺盘打开时可能一个空槽都
  没有，写入会一直等。打开时先全部留着，合并完才按上限（112 条）丢（`WriteIntents::loaded`）。
- 先加进 `torn`，再保留记录；先从 `torn` 和 `recheck` 都清空，再放掉记录（`forget_records`，锁序
  `faults.unrecorded` → `torn` → `recheck` → `intents.state`）；"都清空了"的检查和放掉要在同一把锁里。
- **刷盘失败只会被内核报一次，但缓存里的东西已经没了**：`PhysicalDisk::lose_cache` 记住它，之后每次 `sync` 都报错，
  直到隔离机制把这块盘换掉（`report_lost_caches` 上报它）；重建也不往它上面放。标坏时直接记 `MISSED_WRITES`，不许
  `clear_pd_failed`。写盘头时的失败也算。
- 测试在 `src/pool/write_crash_tests.rs`：批里每个条随机落盘或不落盘，然后断电重开；一半的轮次在断电前先让几块盘
  写失败，断电也可能正好在写盘头列表时。改这里必跑
  `for i in 1..24: CRASH_SEED=$i CRASH_ROUNDS=40 <lib 测试> parity_fits_after`（并行约 15 秒）。

### Chunklet bitmap 写入

- bitmap 改动**必须先**反映到 superblock 的 manifest body（`bitmap_crc32c` 字段），然后
  在同一个 COW slot 切换里一起 fsync。**不允许** bitmap 单独写。
- `mark_used` / `mark_free` / `mark_spare` 都是 `Pool::commit_alloc(...)` 的内部步
  骤，外部不得直接调。

### 启动顺序（admit / scan）

```
Pool::open(devices) -> {
  1. 对所有 device 加 flock，再读每盘 4 份 superblock，CRC 过滤（降级打开时读不出来的盘按缺席算）
  2. 多数派裁决 pool_id；混入别的池的盘直接报错
  3. view::newest 选出当前列表；不在列表里的盘（已退役）放开不用
  4. 列表落后的 PD：已判坏的原样留着（returned_pds，等 reintegrate_wipe），其余补写当前列表
  5. bitmap 对账，逐盘做，写不进去的分两种：
     - 列表说在用、bitmap 没标的补不上（会被重复分配）：已判坏的跳过；健康的，正常打开报错，降级打开算故障，
       但若有数据只剩它一份好的就拒绝打开
     - 没人用的 chunklet（`Used` 或 `Bad`）释放不掉（只在全员到齐时做）：只告警
  6. 缺席 / 已判坏但没登记漏写的 PD 记入 unrecorded，等第一次写时落盘
  7. 读写前记录，把写到一半的条带的校验改对（Pool::recover_writes）
  8. 返回 Pool 句柄；上层可枚举 LD / 创建新 LD
}
```

`admit` 单独操作：把空盘插进已有 pool，写新 PD 的 superblock，把 PD entry 加进所
有现有 PD 的 superblock manifest（COW pair 切换）。

### LD I/O 路径（必须严格遵守）

```rust
// LD 暴露给上层的接口
trait LogicalDisk {
    fn capacity_bytes(&self) -> u64;
    fn block_size(&self) -> usize;       // 通常 4096
    fn strip_size(&self) -> usize;       // RAID strip, 决定上层 packer 对齐
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<()>;
    fn write_at(&self, offset: u64, buf: &[u8]) -> Result<()>;
    fn write_vectored(&self, ops: &[(u64, &[u8])]) -> Result<()>;
}
```

写路径分两条：

- **full-stripe 写**（offset+len 整 stripe 对齐）：直接算 P / Q，并发下发到所有
  set 成员。零 RMW，零旧数据读取。R5/R6 的目标命中率 ≥ 95%（靠 onyx packer 的
  strip 对齐保证）。
- **partial RMW**：必须读旧 data + 旧 parity → 算 delta → 增量更新 parity → 写回。
  R5 的 P delta = `xor(new_data, old_data, old_p)`；R6 的 Q delta 走 GF(2⁸) `g^i ·
  (new_data ⊕ old_data) ⊕ old_q`。**不允许对 partial 写做 full-stripe 重算**——会
  污染 set 内不相关的 data。

读路径：

- 健康 set：直接从主 chunklet 读（mirror 选 latency 最低的副本）。
- degraded set：从存活 chunklet 重算缺失数据。R5 缺 1 = XOR；R6 缺 1 = XOR；R6 缺 2
  = 求解 P/Q 二元方程（用 `reed-solomon-erasure` 的 reconstruct）。

### Reed-Solomon 选型（最终方案：全 Anvin）

最初计划是 full-stripe 用 `reed-solomon-erasure`、partial RMW 自己写，但实际
落地时发现矛盾：reed-solomon-erasure 用 Cauchy/Vandermonde 编码，与 Anvin
"P=XOR, Q=Σ g^i·D_i" 公式产出的 parity 不兼容。partial RMW 的增量公式只在
Anvin 体系下成立——也就是说必须 encode/decode/RMW 全部用 Anvin。

最终选择：**全部自己写（Anvin 系列）**，不引入 `reed-solomon-erasure`。

- `gf256.rs`：GF(2⁸) 在 primitive poly 0x11d 下的 mul_by_g + g^i LUT
- full-stripe encode：直接走 Anvin 公式 P=⊕D_i, Q=Σ g^i·D_i
- partial RMW：delta_P = ⊕(old⊕new); delta_Q = ⊕ g^i·(old⊕new); new_PQ = old ⊕ delta
- 1 missing reconstruct (data)：从 P 反推 D_x = P ⊕ ⊕_{i≠x} D_i
- 2 missing reconstruct：解 PQ 联立方程，按 Anvin 论文 Section 4 公式
  （需要 GF(2⁸) inverse，用预算 LUT）

约 250-300 行代码 + LUT。优势：零外部依赖、语义可控、和 Linux md raid6 一致。

### Sparing & rebuild

- 每盘按 `spare_pct`（默认 5%）保留 free chunklet 不发出去——这部分不参与 normal
  alloc，只在 rebuild 时用。
- spare 选取优先级（HPE 同款）：同 PD 类型 → 同 HA 域 → 同 NUMA → 全局 free。
- 选位置在 `src/pool/placement.rs`：先挑最空的盘，挑不下去再用最大流（`plan_tight`）。池小而满时前者会
  失败：10 块盘的 6+2，坏一块后每个 set 只剩两块盘可选。LD 是一个接一个重建的，所以规划时要把其他 LD
  还没地方放的成员一起算（`Waiting`），否则前面的 LD 会占掉后面唯一能去的盘。
- 放不下的成员不能拖住别的：能放的照样重建，最后才报 `NoRoom`；丢得太多的 set 也一样。地方不够时，已经丢到
  上限的 set（`urgent`）每个先放一个，再管其余的。还没地方放的坏成员占着它自己的盘：同 set 的其他成员不能
  放到那块盘上。写失败过的盘最后单独搬一次，免得它一失败，别的也跟着停。
- drain 相反：先查全部放得下才开始搬（`Room::homeless`），否则搬几个小时盘还是拔不走。
- `undrain_pd` 把 drain 过的盘放回来用，rebalance 会再填满它。
- 重建、drain、rebalance 是同一套搬成员的流程（`src/pool/migrate.rs` 的 `move_members`），只有"哪些成员搬到
  哪"不同。拷贝在 `src/pool/backfill.rs`：每个线程各填一个 set，每批 256 KiB，批内持
  `io_lock.read()` + stripe lock，批间全放掉。发起的线程每 10 s 把填好的 set 一起提交，**单次提交必须
  原子**。提交时在 LD **当前**的描述符上替换成员（`with_moved_members`），不能用开始时的那份：
  中途扩过容的 LD 会被截回去。
- 每个 LD 同时只有一次搬迁（rebuild cell 就是锁）。重建不等 rebalance：它先让全池的 rebalance 停下
  （`stop_rebalances`），已填好的照样提交。被停的那次返回错误，由上层再起。碰上另一次重建则等它结束，再按
  那时还缺的规划（`wait_for_its_end`）：恢复期间把盘加回来（`reintegrate_wipe`）靠的就是这个。
- **给前台让路只靠线程数**（`src/pool/pace.rs`）：每批之前问一次能有几个线程跑。没有用户 IO 时全速（32 个）；
  有的话按 `RecoveryPriority`：低 1 / 中 8 / 高 32，再坏一块盘就丢数据的 set 一律 32，rebalance 一律 1。
  永远不会是 0。**不看前台延迟**：缓冲写满或盘快坏了也会让延迟变高，跟着它退让就永远追不上。用户 IO 数由
  上层给（`set_user_io_count`），不给就当没有前台。
- 读不出来的成员：RAID6 改用另一份校验并上报 suspect；冗余不够的 set 跳过，其他 set 继续，最后报错。
- **分配保底**（`src/pool/room.rs`）：`create_ld` / `extend_ld` 先规划，再逐块盘假设它坏了、用最大流看它的成员
  （加上已经丢的）放不放得进其余的盘，放不进就 `NoRoom`，并说还能加几行。`spare_pct` 保证不了这件事：它按盘的
  容量算，重建要的是坏盘上的用量。和池一样宽的 set 本来就只能等新盘，不参与判断。
  `set_keep_recovery_room(false)` 关掉。rebalance 也不准把它用掉（`keeps_recovery_room`）。
- **擦盘或标 `DRAINED` 之前，先看有没有搬迁正往这块盘上写**（`Pool::move_onto`，在 `manifest_lock` 下查）：
  没提交的新成员不在列表里，只查列表会漏掉。
- **擦盘前还要在 `manifest_lock` 下确认它仍是原来那块 PD**（`check_is_still`）。盘还挂着时池子自己拿着锁，
  两个同时进来的 `reintegrate_wipe` 谁也挡不住谁：前一个已经擦完并放上新数据，后一个再擦就是丢数据。
- **池满了也要能恢复**：`add_disk` 加一块新盘后重建就有地方了；坏盘自己回来而别处放不下时，
  `reintegrate_wipe` 先把它当新盘加进来，重建过去，再退役旧身份（`replace_first`）。前提是它上面没有最后一份好数据。
- **没有 LD 用的 chunklet 要告诉盘**（`src/pd/discard.rs` + `src/pool/discard.rs`）：闪存盘不知道哪里空闲，就会把
  旧数据一直搬来搬去。2026-12-25 实测：写满过一次的 10 块盘写放大 2.1、单盘速度只剩四分之一；只归还 10% 的空闲
  chunklet，写放大就降到 1.1。上层定期调 `Pool::discard_unused`，它自己控制速度（一次 64 MiB，整块一次会让盘停
  4 ms；没有数据的盘不限速，整盘不到一分钟）。安全靠两点：释放是在新列表落盘之后、LD 的 `io_lock.write()` 之下做的，所以不会再有人读，崩溃也不会
  把它变回成员；丢弃全程持 `manifest_lock`，所以不会有人同时拿走它。**以后任何直接把 bitmap 改成 `Free` 的路径都
  必须守住这个顺序**，否则读到的就是零。丢弃从块尾往前、header 最后，所以重开后 header 是零就等于"已经丢过"。
- **LD 里面的空闲空间由上层报**（`Pool::discard_in_ld`，`src/pool/discard_in_ld.rs`）：池子基本就是一个大 LD，只丢没人用的
  chunklet 不够（满负荷写 30 分钟，写放大从 1.1 回到 1.9）。规则：只收整条带，一组里所有成员一起丢，这样校验正好是全零的校验；
  成员盘必须试过"丢弃后读到零"（`gives_zeros`，每次 open 在没人用的 chunklet 上试一次）；缺成员、在重建或搬移时返回
  `false`，上层以后再来；中途出错的条带记成 torn（`note_parity`），下次写会重算全部校验。命令走 io_uring，一条带 32 段、
  每块盘同时一条（`src/io/discard.rs`），返回时不会还有命令在盘里。**一次别给太多**：引擎中途死掉，下次打开要把这一次
  给的条带全部读一遍、重算校验（也有写前记录）。
- 重建和搬匀时，内容全零、而新位置读出来也已经是零的那一批不写（`backfill.rs`），免得把刚归还的空间又占上。
- crash mid-rebuild：通过 chunklet `generation` 字段判断，rebuild 写入 `gen+1`，旧
  数据 `gen`，启动时 chunklet header gen < superblock 记录的 target gen → 重新
  rebuild 这个 chunklet。

### Chunklet header

每个 chunklet 前 4 KiB 是 chunklet header（不是用户数据）：

```
magic(8) | chunklet_id(8) | owner_ld_uuid(16) | role(1) | generation(4) | reserved | crc32c(4)
```

role: 0=data, 1=parity-p, 2=parity-q, 3=spare, 4=bad
generation: 每次 rebuild / 重新分配 +1

LD 暴露的容量 = `chunklet_size - 4096`（4 KiB header overhead）。

### 不变式：set 内 PD 唯一性

allocator **必须**保证一个 LD 的同一 set 内的 chunklet 落在不同 PD 上。这是
RAID 容错的根。违反 = 一个 PD 失败可能干掉整个 set。每次 allocator commit 之
前 `debug_assert` 校验。

## 测试基础设施

- **sparse file backend**：`PhysicalDisk::open_file_for_test(path, size)`。Phase 0~5
  全程在 10 个 sparse file 上跑（10 × 80 GiB ≈ 800 GiB，单机 ext4 上够用）。
- **fault injection**：
  - `tests/common/fault.rs::FaultInjectingBackend` — wraps an `IoBackend`, fails
    writes targeting a specific PD after N successes. Pre-fault non-target ops
    still go through, so partial-failure shape (K-1 of K copies durable) is
    realistic. Install via `pd.set_backend(Arc::new(FaultInjectingBackend::new(...)))`.
  - `tests/fault_injection.rs` houses the `#[ignore]` cases. Run with
    `cargo test --release -- --ignored`. Currently covers: mirror torn-state
    recovery via scrub, R5 full-stripe parity-write fault detected by scrub.
  - Future fault types to layer on the same backend: torn write (partial bytes
    written then fault), superblock CRC flip (already exercised via direct
    `RawDevice::write_at`), chunklet header gen rollback.
- **真盘验收**：Phase 6+ 上 nvme-box（10 块 NVMe），soak ≥ 7×24h，禁止用 Python
  harness 做性能判断。

## Phase 路线 (gate clear)

| Phase | 关键产出 | 退出门 |
|-------|----------|--------|
| P0 | crate 骨架、PD/Pool、superblock COW pair、CLI scan/init/admit | sparse file 10 盘 round-trip + 模拟断电恢复 |
| P1 | Allocator、LdPlain (RAID-0) | 创建 RAID-0 LD、读写、重启状态一致 |
| P2 | LdMirror (R1/R10) + 副本读策略 | 拔盘读写不停、replace 自愈 |
| P3 | LdRaid5（full-stripe + partial RMW + degraded read） | 单盘 fail rebuild 数据一致，fio 24h CRC 零错 |
| P4 | LdRaid6（RS encode + 增量 P/Q delta + 双盘 degraded） | 双盘 fail 重建一致；scrub 检出注入 bit-rot |
| P5 | spare 池 + 多对多 rebuild | rebuild 时间 ≤ 单盘 1/N + 30% |
| P6 | scrub / parity verify / bad chunklet 隔离 | 周期 scrub 24h 无误报，注入错误必检出 |
| P7 | CPG（声明式策略） + add/drain disk + 跨盘 rebalance | 加盘后 chunklet 分布方差收敛；drain 不停 IO |
| P7.5 | standalone soak（nvme-box 7×24h，故障注入） | 无 silent corruption / 无 panic / 重启状态一致 |
| **P8** | **onyx 集成（HOLD）** | 仅在 P7.5 通过且用户确认后开工 |

## 代码风格

- **单文件不超过 1000 行**。接近上限就拆子模块（例如 `superblock.rs` → `superblock/mod.rs` + `superblock/codec.rs` + `superblock/cow.rs`）。模块边界按职责分，不要按"凑长度"切。
- 私有 helper 不加 doc comment，除非 WHY 不显然（锁序、fault-injection hook、不变式）。
- 模块顶部的 `//!` 说明**责任 + 并发模型**，别写"这个模块做 X"。
- 不要轻易引入新 crate。当前依赖：`parking_lot` / `crc32c` / `crossbeam-channel` /
  `nix` / `libc` / `uuid` / `thiserror` / `tracing` / `rand` /
  `reed-solomon-erasure`（feature `simd-accel`）/ `tempfile`（test）/ `proptest`（test）/
  `clap`（bin）。**不**引入 `bincode` / `serde`：on-disk 格式全部手写编码（superblock
  / bitmap / chunklet header），固定布局、版本字段显式管。
- `unsafe` 需要写原因注释。预计只在 `AlignedBuf` / SIMD intrinsics 几处。
- 禁止为了让测试过去绕过校验（关 assert、放宽 invariant check）。

## 和 onyx-storage 的关系

- onyx-storage 在 `/root/onyx_storage`。**Phase 8 之前 chunklet 与 onyx 零依赖**——
  不在 onyx workspace 里、不被 onyx Cargo.toml 引用、不读 onyx 配置、不写 onyx 的
  metadb 任何 namespace。
- Phase 8 才加 onyx 侧的 `BlockBackend` trait + `ChunkletBackend` adapter，
  把 onyx 的 LV3 退役。**这一步必须先与用户确认再动手**——onyx 主线在
  并发推进 buffer / metadb 集成相关的修改。
- 父项目的 CLAUDE.md 讲 ublk / buffer / packer / GC / dedup pipeline，与 chunklet
  内部约束不重叠。切 `cd /root/onyx_storage` 工作时读那边的 CLAUDE.md。

## 提交规范

- 提交不要带 Claude 署名（参照 onyx 主仓库 feedback memory）。
- **commit message 用英文**，开头标 phase（如 `[P1] add allocator + LdPlain`）。
  正文也英文，描述改了什么 + 为什么 + 验收门。
- 每个 phase 一个独立 PR / 独立 commit。
- on-disk 格式变更必须 bump `SUPERBLOCK_VERSION`，并在 PR 描述里写明迁移策略
  （Phase 0~7 期间：no migration, 重做 pool）。
