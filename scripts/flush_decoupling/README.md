# Flush decoupling 實驗

本目錄包含評估 LevelDB **flush decoupling**（專屬 flush 執行緒、取消 major compaction 中的 flush「插隊」）所需的編譯、執行、分析腳本。
設計背景見 repo 外層的 `flush-decoupling.md` 與 proposal〈Design and Evaluation of Parallel Compaction in LevelDB〉§6.2。

本文件分兩部分：

1. **實驗設置**（§1–§6）：需要揭露的內容
2. **重現方式**（§7–§9）：腳本用法與輸出格式

---

## 1. 比較對象（三種 flush mode）

| 標籤 | 代號 | 二進位檔 | 意義 |
|---|---|---|---|
| `upstream` | A0 | 原版 LevelDB，commit `bb74ef7`（由 `build_baseline.sh` 編譯） | baseline |
| `shared` | A1 | 本分支，`decouple_flush=false` | flush 與 major compaction 共用背景執行緒（行為同原版）。A0→A1 用來衡量新程式碼本身的額外成本 |
| `decoupled` | B | 本分支，`decouple_flush=true` | flush 由專屬執行緒處理，compaction 不再被插隊。A1→B 是本實驗的主要效果 |

- 三種模式的 compaction 都是 LevelDB 原本的單執行緒 compaction（結果標籤中的 `single`）。key-range 平行 compaction 不在本分支。

## 2. 硬體與作業系統

| 項目 | 設定 |
|---|---|
| CPU | Intel Core i9-13900K（8 P-core + 16 E-core，32 logical CPUs），L3 36 MiB |
| CPU 綁定 | 所有 benchmark 程序以 `taskset -c 0-15` 執行，也就是只用 8 顆 P-core 及其 Hyper-Threading（最高 5.5 GHz），避免執行緒被排到較慢的 E-core |
| CPU governor | `performance` |
| 記憶體 | 128 GB（`MemTotal` 131,599,980 kB） |
| 儲存裝置 | Seagate FireCuda 530 1 TB NVMe SSD（`/dev/nvme0n1p3`），ext4，掛載選項 `rw,relatime`；資料庫直接放在這顆本機 SSD 上，不是 NFS 或 overlayfs |
| 裝置基準（fio，`O_DIRECT`，psync，QD1） | 1 MiB 循序寫入約 4.6 GiB/s；4 KiB 隨機讀取約 24.6k IOPS（約 96 MiB/s） |
| Host OS / kernel | Linux 6.17.0-40-generic |
| 執行環境 | Docker container（Ubuntu 24.04，`.devcontainer/Dockerfile`），以 `--privileged` 執行（為了能 drop page cache）；SSD 目錄透過 bind mount 掛到 `/bench` |

## 3. 軟體版本與編譯

| 項目 | 版本 / 設定 |
|---|---|
| LevelDB 基準版本 | `bb74ef7`（upstream main，"Add SetCapacity method to leveldb::Cache."） |
| 本分支 | `feat/flush-decoupling`；實驗結果 `config.txt` 中記錄的 LevelDB 程式碼版本是 `49965d9`。`551ffef` 只新增 YCSB 腳本，沒有改動 LevelDB 本體 |
| 編譯器 | GCC 13.3.0（Ubuntu 13.3.0-6ubuntu2~24.04.1） |
| Build type | CMake `RelWithDebInfo`（`-O2 -g -DNDEBUG`）；A0 和 A1/B 用相同的 build type |
| 壓縮 | Snappy（Ubuntu 24.04 `libsnappy-dev`）；未啟用 zstd、crc32c、tcmalloc |
| YCSB-cpp | `github.com/ls4154/YCSB-cpp` commit `6c94fdb`，套用 `ycsb_leveldb_binding.patch`（新增 `leveldb.decouple_flush` property），`-O2 -std=c++17` |

## 4. Workload 與參數

### 4.1 db_bench（`run_2x2.sh`）

| 參數 | 值 |
|---|---|
| Workloads | `fillrandom`，接著在同一個資料庫上跑 `overwrite`（`--use_existing_db=1`） |
| 筆數 | 10,000,000 |
| Key / Value | 16 B / 100 B（compression ratio 0.5，壓縮後約 50 B） |
| 前景執行緒 | 1（db_bench 預設） |
| memtable / SSTable 大小（`write_buffer_size` / `max_file_size`） | 1/2 MiB、4/2 MiB（LevelDB 預設）、64/64 MiB |
| 其他 LevelDB options | db_bench 預設：Snappy 壓縮、block cache 8 MiB（LevelDB 預設）、不使用 Bloom filter、`max_open_files` 1000 |
| 延遲量測 | `--histogram=1`，報告 P50 / P99 / P99.9 |
| 重複次數 | 5 |

總共 2 workloads × 3 sizes × 3 modes × 5 reps = **90 runs**（約 40 分鐘）。

### 4.2 YCSB（`run_ycsb.sh`）

| 參數 | 值 |
|---|---|
| Phases（依序） | load → A → B → C → F → D → E |
| Record | 1 KB（10 fields × 100 B，YCSB 預設） |
| recordcount | 2,000,000 |
| operationcount | 每個 run phase 2,000,000；E（scan）為 200,000 |
| 請求分布 | zipfian（D 為 latest，皆為 YCSB core workload 預設） |
| Client threads | 4 |
| memtable / SSTable 大小 | 4/2 MiB、64/64 MiB |
| LevelDB options（`leveldb.properties`） | Snappy 壓縮、block cache 128 MiB、Bloom filter 10 bits/key、block size 4 KiB、block restart interval 16、`max_open_files` 1000 |
| 延遲量測 | YCSB-cpp `-s` 的 HdrHistogram，取 phase 結束時的累計值（avg / P99 / P99.9 / max） |
| 重複次數 | 5 |

各 workload 的讀寫比例：

| Workload | 操作比例 |
|---|---|
| Load | 100% insert |
| A | 50% read / 50% update |
| B | 95% read / 5% update |
| C | 100% read（沒有寫入，作為對照組） |
| F | 50% read / 50% read-modify-write |
| D | 95% read / 5% insert（latest） |
| E | 95% scan / 5% insert |

總共 7 phases × 2 sizes × 3 modes × 5 reps = **210 runs**（約 9 小時）。

## 5. 實驗流程（控制變因）

- **交錯執行**：在同一個 repetition 裡，三種 flush mode 輪流執行（upstream → shared → decoupled），所以 SSD 狀態或溫度的緩慢漂移會平均地影響三種模式。整體迴圈順序是 `rep → size → mode → workload/phase`。
- **全新資料庫**：db_bench 每次 `fillrandom` 前，以及 YCSB 每個 mode 的 load 前，都會刪除資料庫目錄。
- **Phase 之間的相依性**：
  - db_bench 的 `overwrite` 接在同一個 mode 的 `fillrandom` 資料庫上執行。
  - YCSB 的 A–E 依序接在同一個資料庫上執行，每個 phase 是獨立的 `ycsb` 程序，會重新開啟資料庫。所以後面 phase 的起始狀態取決於前面 phase 的結果，這也是 YCSB 標準的執行方式。
- **清除 page cache**：每個 run 或 phase 開始前都執行 `sync; echo 3 > /proc/sys/vm/drop_caches`。
- **監控**：腳本在每個 run 同時記錄 `iostat -x 1` 和 `pidstat -t -u -d 1`（per-thread CPU / IO），並保留 LevelDB info LOG。全機的 `mpstat_all.log` 不是腳本產生的，是實驗期間另外手動執行 `mpstat` 記錄的。
- **裝置基準**：db_bench 實驗開始前，先在資料庫目錄用 fio 量一次裝置頻寬。

## 6. 指標定義與統計方法

所有 LSM 內部指標都由 `analyze_log.py` 從 LevelDB info LOG 解析而來。本分支在 LOG 中額外輸出 `Flush #N installed ...` 和 `FlushDecouplingStats: ...` 兩種行；原版 LOG 沒有這些行，所以 upstream 的部分指標會留空。

| 指標 | 定義 |
|---|---|
| throughput | db_bench 的 ops/s；YCSB 的 `Load/Run throughput(ops/sec)` |
| preempting flush / compaction time (%) | 「插隊」flush 的總時間 ÷ major compaction 總時間。插隊的定義是：flush 開始時，**同一條**背景執行緒上還有一個沒結束的 major compaction |
| L1→L2 compaction throughput | L1→L2 compaction 的輸入位元組 ÷ 該類 compaction 的 wall-clock 時間 |
| avg L0 files | 以時間加權的 L0 檔案數，取樣點是每次 flush install 和 compaction 結束時 |
| L0 slowdown / memtable-full / L0 stop stall | 寫入端在 `MakeRoomForWrite()` 的等待時間，分別對應 L0 ≥ 8 時每筆寫入延遲 1 ms、memtable 已滿且 imm 尚未 flush 完、L0 ≥ 12 三種情況 |
| write amplification | 寫入 SSTable 的總位元組 ÷ 使用者經 `Write()` 寫入的位元組 |
| manifest-writer token wait | flush 執行緒和 compaction 執行緒競爭 MANIFEST 寫入權而等待的時間（只有 decoupled 模式才會發生） |
| flushes kept in L0 by Race 3 rule | 原本應該被推到 L0 以下、但因為並行安全規則而留在 L0 的 flush 次數 |

**統計方法**（`compare.py`）：

- 每個設定報告 n = 5 次重複的 mean ± 95% 信賴區間，信賴區間用 t 分布計算：t₀.₉₇₅,ₙ₋₁ · s / √n。
- 兩兩比較（A0→A1、A1→B、A0→B）用 Welch's t-test（雙尾），p < 0.05 標記為 `*`。
- delta = (to − from) / from。

## 7. 重現方式

以下指令都在 container 內的 `/workspace/leveldb` 執行。

```bash
# 0. 編譯（只需一次）
bash ../.devcontainer/build-leveldb.sh RelWithDebInfo   # build/db_bench, build/libleveldb.a
scripts/flush_decoupling/build_baseline.sh              # out/baseline/db_bench (bb74ef7)
scripts/flush_decoupling/build_ycsb.sh                  # out/ycsb/ycsb, out/ycsb/ycsb-upstream

# 1. db_bench 實驗（約 40 分鐘）
DB_DIR=/bench/leveldb REPS=5 CPU_LIST=0-15 \
BASELINE_DB_BENCH=out/baseline/db_bench \
  scripts/flush_decoupling/run_2x2.sh

# 2. YCSB 實驗（約 9 小時）
DB_DIR=/bench/ycsb REPS=5 CPU_LIST=0-15 \
  scripts/flush_decoupling/run_ycsb.sh
```

要特別設定的參數：

- `REPS` 的預設值是 3，論文中的數據用的是 5。
- `CPU_LIST` 預設不綁核，論文中的數據綁在 `0-15`。
- `DB_DIR` 預設在 `/tmp`，必須改到受測的 SSD 上。
- db_bench 實驗如果沒設 `BASELINE_DB_BENCH`，會跳過 upstream 模式。

其他參數（workload、筆數、大小組合等）可用環境變數調整，完整列表見各腳本開頭的註解。

事後分析：

```bash
# 重新產生比較表（腳本結束時會自動產生 compare.md）
python3 scripts/flush_decoupling/compare.py results/<dir>/summary.csv > compare.md
# 只看部分指標
python3 scripts/flush_decoupling/compare.py --metrics ops_per_sec,update_p999_us results/<dir>/summary.csv
# 畫圖用的 long-format CSV
python3 scripts/flush_decoupling/compare.py --csv results/<dir>/summary.csv
```

## 8. 輸出檔案

結果放在 `results/<flush-2x2|flush-ycsb>-<timestamp>/`（已在 `.gitignore` 中排除）：

| 檔案 | 內容 |
|---|---|
| `config.txt` | 參數、git hash、kernel、CPU、記憶體、檔案系統、CPU 綁定、governor |
| `summary.csv` | 每個 run 一列，包含所有指標 |
| `compare.md` | mean ± 95% CI 與 Welch t-test 比較表 |
| `fio_*.txt` | 裝置基準（只有 db_bench 實驗有） |
| `run.log` | 執行紀錄（腳本的 stdout） |
| `mpstat_all.log` | 全機 CPU 使用率（手動執行 `mpstat` 產生，不是腳本輸出） |
| `<label>/` | 單一 run 的資料：`LOG`、`db_bench.out` 或 `ycsb.out`、`analysis.txt`、`l0_series.csv`、`iostat.log`、`pidstat.log` |

結果標籤的格式：

- db_bench：`<workload>_mt<memtable MiB>_sst<SSTable MiB>_<compaction>_<flush mode>_r<rep>`
- YCSB：`ycsb-<phase>_mt..._sst..._single_<mode>_r<rep>`

## 9. 注意事項

- **YCSB upstream 第 1 次重複是離群值**：例如 load 4/2 MiB 的 r1 為 46.0k ops/s，r2–r5 約 17.5k ops/s；A 4/2 MiB 的 r1 也明顯偏高。這是整個實驗序列的第一批 run。`results/flush-ycsb-*/summary_no_r1.csv` 是手動排除 r1 的版本，但 `compare.md` 和 `compare_key.md` 仍包含 r1。
- **`config.txt` 的 git hash 不含工作目錄狀態**：YCSB 實驗執行時，YCSB 相關腳本尚未 commit（後來 commit 為 `551ffef`），但 LevelDB 本體沒有未 commit 的改動。
- **只測了單執行緒 compaction**：尚未和 key-range 平行 compaction 組合測試。
- **資料量**：資料量（db_bench 約 1.1 GB raw；YCSB 約 2 GB raw）遠小於記憶體（128 GB），因此讀取路徑會受到 OS page cache 的影響。每個 run 前雖然會清除 page cache，但 run 進行中不受限制。
- **前景執行緒數**：db_bench 只用單一寫入執行緒，YCSB 只用 4 條 client threads，結果不涵蓋更高並行度的寫入。
