# Pthreads 平行 compaction（key-range＋block-level）

本分支（`feat/pthread-compaction`）在 LevelDB `bb74ef7` 上，以 POSIX threads 實作兩種平行化：

1. **Key-range 平行 compaction**：把一次 major compaction 切成數個互不重疊的 user-key 範圍，由多個 worker 執行緒同時處理。
2. **Block-level SSTable pipeline**：在 `TableBuilder` 內，把 data block 的壓縮（Snappy）與 CRC 交給 worker 執行緒，再依原順序寫出。

兩者可以單獨使用，也可以一起使用：每個 range worker 的 `TableBuilder` 各自使用 block pipeline，名目執行緒數為 R × (1 + B)。所有新選項預設關閉，關閉時走的是原版程式路徑。

---

## 1. 選項

| `leveldb::Options` | 預設 | 範圍 | 說明 |
|---|---|---|---|
| `key_range_workers` | 0 | 0–8 | 0 = 原版單執行緒 compaction；R ≥ 1 = 最多切成 R 個範圍 |
| `key_range_pause_on_flush` | false | — | true：coordinator flush memtable 時，range workers 先暫停（與原版一樣不重疊）。見 §2.3 |
| `sstable_pipeline_workers` | 0 | 0–16 | 每個 `TableBuilder` 的壓縮 worker 數 B；0 = 不使用 pipeline |
| `sstable_pipeline_batch_blocks` | 32 | 1–128 | 每個 pipeline 工作包含的 data block 數 |
| `sstable_pipeline_writer` | false | — | 由獨立的 writer 執行緒依序寫出壓縮後的 block |
| `sstable_pipeline_shared` | false | — | 整個 DB 共用一個 worker pool（預設每個 builder 各自建立） |
| `sstable_pipeline_shared_workers` | 0 | 0–64 | 共用 pool 的大小；0 = B × max(1, R) |
| `sstable_pipeline_diagnostics` | false | — | 在 LOG 記錄 pipeline 的事件與 pool 統計（量測用，有額外成本） |

### db_bench 旗標

| 旗標 | 對應選項 |
|---|---|
| `--key_range_workers=N` | `key_range_workers` |
| `--key_range_pause_on_flush=0\|1` | `key_range_pause_on_flush` |
| `--sstable_pipeline_workers=N` | `sstable_pipeline_workers` |
| `--sstable_pipeline_batch_blocks=N` | `sstable_pipeline_batch_blocks` |
| `--sstable_pipeline_writer=0\|1` | `sstable_pipeline_writer` |
| `--sstable_pipeline_shared=0\|1` | `sstable_pipeline_shared` |

### YCSB properties（套用 `ycsb_leveldb_binding.patch` 後）

| Property | 預設 | 對應選項 |
|---|---|---|
| `leveldb.range_workers` | 0 | `key_range_workers` |
| `leveldb.range_pause_on_flush` | false | `key_range_pause_on_flush` |
| `leveldb.block_workers` | 0 | `sstable_pipeline_workers` |
| `leveldb.batch_blocks` | 32 | `sstable_pipeline_batch_blocks` |
| `leveldb.pipeline_writer` | false | `sstable_pipeline_writer` |
| `leveldb.pool_scope` | builder | `db` = `sstable_pipeline_shared` |

沒有定義 `YCSB_LEVELDB_PTHREAD_COMPACTION` 的 YCSB binary（例如連結原版 LevelDB）遇到非預設值會直接報錯，不會默默忽略。

---

## 2. 設計

程式位置：`db/key_range_compaction.inc`（由 `db/db_impl.cc` include）、`table/sstable_pipeline.h`、`table/table_builder.cc`。

### 2.1 Key-range compaction

- **切分**：讀取每個輸入 SSTable 的 index block（`Table::CollectRangeAnchors`，不解壓 data block），依壓縮後的資料量把 key 空間切成最多 R 個半開的 user-key 範圍。每個範圍至少要有一個輸出檔（`max_file_size`）的資料量，所以輸入小的 compaction 會用不到 R 個 worker。
- **邊界是 user key**：同一個 user key 的所有版本一定在同一個範圍內，snapshot 與 tombstone 的保留規則和原版相同。
- **Worker**：每個範圍有自己的 `Compaction` 副本（`Compaction::CloneForRange`，因為 Version 的參考計數不是 atomic，必須在 DB mutex 下建立與刪除）、merging iterator、輸出檔與保留狀態，以 `pthread_create`／`pthread_join` 執行。
- **安裝**：coordinator（原本的背景執行緒）join 所有 worker 後，排序並檢查輸出檔互不重疊，再以**單一 VersionEdit** 經 `LogAndApply` 一次安裝。任何一個 worker 失敗，這次 compaction 的輸出全部捨棄，輸入維持有效。
- **Flush**：workers 執行期間只有 coordinator 會 flush `imm_`（`CompactMemTable` 不可重入）。
- **量測紀錄**：每次 compaction 在 LOG 寫一行 `KEY_RANGE {...}` JSON，包含要求與實際的範圍數、各 worker 的輸入 bytes、時間與 CPU 時間，可用來分析負載平衡。

### 2.2 Block-level pipeline

- `TableBuilder` 把 data block 打包成批次送進有界佇列；worker（`pthread_mutex`＋`pthread_cond`）負責壓縮與 CRC；寫出嚴格依照原順序，所以檔案內容、index 與 filter 和原版相同。
- **精確換檔**（`TableBuilder::ReachedTargetFileSize`）：還在壓縮中的 block 大小未定，以「已寫出大小＋未壓縮大小上界」判斷是否可能達到目標檔案大小，只在必要時等待佇列清空，因此輸出檔邊界與原版相同。
- 可選的獨立 writer 執行緒（`sstable_pipeline_writer`）與 DB 共用 pool（`sstable_pipeline_shared`）。

### 2.3 `key_range_pause_on_flush`（與 flush decoupling 的關係）

預設情況下，workers 執行時 coordinator 會同時 flush memtable，等於做了一部分「flush 與 compaction 分離」，而這屬於 flush decoupling 的方向（`feat/flush-decoupling`）。原版則是在 compaction 迴圈中先暫停 compaction 去 flush。

開啟 `key_range_pause_on_flush` 後，coordinator 在 flush 前會先讓所有 worker 在處理下一個 key 前停下，flush 完再放行，行為與原版一致。**報告 key-range 本身的平行化效果、或和 flush decoupling 做 2×2 比較時，請開啟這個選項。**

---

## 3. 建置與測試

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=RelWithDebInfo
cmake --build build -j
cd build && ./leveldb_tests --gtest_filter='*Pthread*'   # 只跑本分支的測試
ctest                                                    # 全部測試
```

`db/pthread_compaction_test.cc` 對 12 種配置（key-range 1／2／4／8、block 1／4、block＋writer、block＋共用 pool、組合、pause-on-flush）檢查：

- 有 snapshot、覆寫、壓在舊資料上的 tombstone、單一 key 1024 個版本時，各 snapshot 的讀取結果正確，而且 compaction 後的**全部 internal entries（user key、sequence、type、value）與選項全關時完全相同**（bytewise 與反向 comparator 各一次）。
- 4 個寫入執行緒與反覆 compaction 同時進行。
- 輸出檔 Sync 失敗時不遺失資料，重開後恢復。
- 目標 level 的 user-key 邊界（被刪除的舊值不能重新出現）。

ThreadSanitizer：

```bash
cmake -S . -B build-tsan -DCMAKE_BUILD_TYPE=Debug \
  -DCMAKE_CXX_FLAGS="-fsanitize=thread -O1 -g" -DCMAKE_EXE_LINKER_FLAGS=-fsanitize=thread
cmake --build build-tsan -j --target leveldb_tests
setarch -R ./build-tsan/leveldb_tests --gtest_filter='*Pthread*'   # 較新 kernel 需要 setarch -R
```

**平台：** 實作直接使用 POSIX threads，只支援 Linux／macOS。本分支的 CI 因此移除了 Windows／MSVC。

---

## 4. 量測方式

### 4.1 db_bench

```bash
# 寫入吞吐（E2）：空 DB 上依序 fillrandom、overwrite
./build/db_bench --num=10000000 --value_size=100 --compression_ratio=0.5 \
  --benchmarks=fillrandom,stats,overwrite,stats \
  --key_range_workers=8 --key_range_pause_on_flush=1 --sstable_pipeline_workers=2

# 固定輸入 compaction（E1）：先用原版建好 DB 並把 memtable flush 掉，
# 每次量測前複製一份，只計時一次全範圍 compaction（過程中沒有寫入也沒有 flush）
./build/db_bench --use_existing_db=1 --benchmarks=compact,stats --key_range_workers=8
```

### 4.2 YCSB

```bash
cmake --build build -j                          # 先編好本分支的 build/libleveldb.a
scripts/pthread_compaction/build_ycsb.sh        # 產生 out/ycsb/ycsb
out/ycsb/ycsb -load -run -db leveldb -P out/ycsb/workloads/workloada \
  -P out/ycsb/leveldb.properties -p leveldb.dbname=/path/on/local/ssd \
  -p leveldb.range_workers=8 -p leveldb.range_pause_on_flush=true \
  -p leveldb.block_workers=2 -s
```

### 4.3 我們的結果（摘要）

平台：AMD Ryzen 9 5950X（16C／32T）、125 GB RAM、Samsung 980 PRO NVMe（ext4）、Linux 6.17、G++ 13.3、`-O3`、Snappy 1.2.2。Speedup ＝ 原版 `bb74ef7` 時間 ÷ 本分支時間；以下 key-range 數字都開啟 `key_range_pause_on_flush`（不含 flush 重疊的效果）。

| 實驗 | Key-range 8 | Key-range 8＋Block 2 | Block-only |
|---|---:|---:|---:|
| db_bench 固定輸入 compaction（10M keys，5 次中位數） | 2.77× | 2.88× | 約 0.97× |
| db_bench fillrandom／overwrite（10M，5 次中位數） | 1.94×／2.05× | 2.06×／2.15× | 約 1.0× |
| YCSB A／F 完整時間（1M records、2M ops，3 次中位數） | 1.71×／1.76× | 1.79×／1.80× | 約 1.07× |

- 效率隨 worker 數下降：要求 8 個 worker 時，依資料量加權平均只用到約 6 個（LevelDB 每次 compaction 的輸入不大），且版本安裝與輸出檔 sync 仍是循序的。各範圍輸入 bytes 的最大÷平均約 1.1，負載平衡不是主要限制。
- Block-only 幾乎沒有加速：compaction 執行緒約 69% 的時間在等同步 I/O（輸出檔 `fdatasync`、版本安裝），壓縮只佔一小部分。
- 不開 `key_range_pause_on_flush` 時，db_bench 寫入吞吐會再高 6–14%（YCSB 0–6%），這部分來自 flush 重疊。

完整報告、原始資料與 runner 在本組的實驗 repo（不在本分支）。

---

## 5. 和 `feat/flush-decoupling` 整合時要注意

兩個分支都修改了 `DBImpl::DoCompactionWork` 附近的程式：

- `decouple_flush=true` 時，key-range coordinator 不應再自己 flush `imm_`（交給專屬 flush 執行緒）。
- key-range 以單一 `LogAndApply` 安裝所有 worker 的輸出；合併後要改走 flush decoupling 的 `InstallVersionEdit()`，取得 manifest-writer token，避免與 flush 執行緒同時安裝版本。
- 各 worker 的輸出檔在安裝完成前必須留在 `pending_outputs_`，避免被當成過時檔案刪除。
- 合併後請重跑 `*Pthread*` 與 `*FlushDecoupling*` 測試，以及 TSan。
- 本分支的 CI 不含 Windows；flush decoupling 分支有。合併時需決定 Windows 上要關閉 Pthreads 功能，或維持只支援 POSIX。
