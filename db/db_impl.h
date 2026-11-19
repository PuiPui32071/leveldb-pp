// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#ifndef STORAGE_LEVELDB_DB_DB_IMPL_H_
#define STORAGE_LEVELDB_DB_DB_IMPL_H_

#include <atomic>
#include <deque>
#include <set>
#include <string>
#include <thread>

#include "db/dbformat.h"
#include "db/log_writer.h"
#include "db/snapshot.h"
#include "leveldb/db.h"
#include "leveldb/env.h"
#include "port/port.h"
#include "port/thread_annotations.h"

namespace leveldb {

struct FileMetaData;
class MemTable;
class TableCache;
class Version;
class VersionEdit;
class VersionSet;

class DBImpl : public DB {
 public:
  DBImpl(const Options& options, const std::string& dbname);

  DBImpl(const DBImpl&) = delete;
  DBImpl& operator=(const DBImpl&) = delete;

  ~DBImpl() override;

  // Implementations of the DB interface
  Status Put(const WriteOptions&, const Slice& key,
             const Slice& value) override;
  Status Delete(const WriteOptions&, const Slice& key) override;
  Status Write(const WriteOptions& options, WriteBatch* updates) override;
  Status Get(const ReadOptions& options, const Slice& key,
             std::string* value) override;
  Iterator* NewIterator(const ReadOptions&) override;
  const Snapshot* GetSnapshot() override;
  void ReleaseSnapshot(const Snapshot* snapshot) override;
  bool GetProperty(const Slice& property, std::string* value) override;
  void GetApproximateSizes(const Range* range, int n, uint64_t* sizes) override;
  void CompactRange(const Slice* begin, const Slice* end) override;

  // Extra methods (for testing) that are not in the public DB interface

  // Compact any files in the named level that overlap [*begin,*end]
  void TEST_CompactRange(int level, const Slice* begin, const Slice* end);

  // Force current memtable contents to be compacted.
  Status TEST_CompactMemTable();

  // Return an internal iterator over the current state of the database.
  // The keys of this iterator are internal keys (see format.h).
  // The returned iterator should be deleted when no longer needed.
  Iterator* TEST_NewInternalIterator();

  // Return the maximum overlapping data (in bytes) at next level for any
  // file at a level >= 1.
  int64_t TEST_MaxNextLevelOverlappingBytes();

  // Record a sample of bytes read at the specified internal key.
  // Samples are taken approximately once every config::kReadBytesPeriod
  // bytes.
  void RecordReadSample(Slice key);

 private:
  friend class DB;
  struct CompactionState;
  struct RangeCompactionTask;
  static void* RangeCompactionWorker(void* argument);
  Status RunCompactionRange(RangeCompactionTask* task);
  Status DoKeyRangeCompaction(CompactionState* compact)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  struct Writer;

  // Information for a manual compaction
  struct ManualCompaction {
    int level;
    bool done;
    const InternalKey* begin;  // null means beginning of key range
    const InternalKey* end;    // null means end of key range
    InternalKey tmp_storage;   // Used to keep track of compaction progress
  };

  // Measurement counters for the flush decoupling evaluation (proposal §6.2).
  // They are only read by GetProperty("leveldb.flush-decoupling-stats") and
  // by the summary line written to the info LOG when the DB is closed; they
  // never influence behavior.  Time is only sampled when a thread actually
  // has to wait, so the uncontended paths do not call NowMicros().
  struct WaitStats {
    uint64_t count = 0;
    uint64_t micros = 0;
    void Add(uint64_t m) {
      count++;
      micros += m;
    }
  };
  struct InstrumentationStats {
    // Manifest-writer token: count = times it was busy on arrival,
    // micros = total time spent waiting for it.
    WaitStats flush_token;       // Flush thread in CompactMemTable().
    WaitStats compaction_token;  // Compaction picking or installing.
    // Level each flush output was installed at (0..kMaxMemCompactLevel).
    uint64_t flush_level[config::kMaxMemCompactLevel + 1] = {};
    // Flushes that PickLevelForMemTableOutput() would have pushed below
    // level-0 but were kept in level-0 because a compaction was running
    // (Race 3 fix, decoupled mode only).
    uint64_t flush_forced_l0 = 0;
    // Writer stalls in MakeRoomForWrite().
    WaitStats slowdown;       // 1 ms delay at kL0_SlowdownWritesTrigger.
    WaitStats memtable_full;  // Waiting for imm_ to be flushed.
    WaitStats l0_stop;        // Waiting at kL0_StopWritesTrigger.
    // User payload accepted by Write() (WriteBatch contents), the
    // denominator of write amplification.
    uint64_t user_bytes = 0;
    uint64_t user_writes = 0;
  };

  // Formats instr_ and stats_ as "key=value" pairs separated by `sep`.
  std::string FormatInstrumentationStats(char sep)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  // Per level compaction stats.  stats_[level] stores the stats for
  // compactions that produced data for the specified "level".
  struct CompactionStats {
    CompactionStats() : micros(0), bytes_read(0), bytes_written(0) {}

    void Add(const CompactionStats& c) {
      this->micros += c.micros;
      this->bytes_read += c.bytes_read;
      this->bytes_written += c.bytes_written;
    }

    int64_t micros;
    int64_t bytes_read;
    int64_t bytes_written;
  };

  Iterator* NewInternalIterator(const ReadOptions&,
                                SequenceNumber* latest_snapshot,
                                uint32_t* seed);

  Status NewDB();

  // Recover the descriptor from persistent storage.  May do a significant
  // amount of work to recover recently logged updates.  Any changes to
  // be made to the descriptor are added to *edit.
  Status Recover(VersionEdit* edit, bool* save_manifest)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  void MaybeIgnoreError(Status* s) const;

  // Delete any unneeded files and stale in-memory entries.
  void RemoveObsoleteFiles() EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  // Compact the in-memory write buffer to disk.  Switches to a new
  // log-file/memtable and writes a new descriptor iff successful.
  // Errors are recorded in bg_error_.
  void CompactMemTable() EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  Status RecoverLogFile(uint64_t log_number, bool last_log, bool* save_manifest,
                        VersionEdit* edit, SequenceNumber* max_sequence)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  Status WriteLevel0Table(MemTable* mem, VersionEdit* edit, Version* base)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  // Write the contents of "mem" to a new table file described by *meta.
  // Releases mutex_ while building.  meta->number is left in
  // pending_outputs_; the caller must erase it once the file is either
  // referenced by an installed version or abandoned.
  Status BuildLevel0Table(MemTable* mem, FileMetaData* meta)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  // Apply *edit to the VersionSet.  Serializes concurrent installers
  // (flush thread and compaction thread) with the manifest-writer token,
  // because VersionSet::LogAndApply() releases mutex_ and does not allow
  // concurrent callers.
  Status InstallVersionEdit(VersionEdit* edit) EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void ReleaseManifestWriter() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  // Wait until no thread holds the manifest-writer token.
  //
  // Both functions add the time spent waiting for the token (if any) to
  // *waits (measurement only, see InstrumentationStats).
  void AcquireManifestWriter(WaitStats* waits) EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void WaitForManifestWriter(WaitStats* waits) EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  bool flush_decoupled() const { return options_.decouple_flush; }

  Status MakeRoomForWrite(bool force /* compact even if there is room? */)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  WriteBatch* BuildBatchGroup(Writer** last_writer)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  void RecordBackgroundError(const Status& s);

  // Body of the dedicated flush thread (only started when
  // options_.decouple_flush is true).  Sleeps on flush_cv_ until an
  // immutable memtable appears, flushes it to a level-0 table, wakes up
  // waiting writers and asks the scheduler whether a compaction is needed.
  void FlushThreadMain();

  void MaybeScheduleCompaction() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  static void BGWork(void* db);
  void BackgroundCall();
  void BackgroundCompaction() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void CleanupCompaction(CompactionState* compact)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  Status DoCompactionWork(CompactionState* compact)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  Status OpenCompactionOutputFile(CompactionState* compact);
  Status FinishCompactionOutputFile(CompactionState* compact, Iterator* input);
  Status InstallCompactionResults(CompactionState* compact)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  const Comparator* user_comparator() const {
    return internal_comparator_.user_comparator();
  }

  // Constant after construction
  Env* const env_;
  const InternalKeyComparator internal_comparator_;
  const InternalFilterPolicy internal_filter_policy_;
  const Options options_;  // options_.comparator == &internal_comparator_
  const bool owns_info_log_;
  const bool owns_cache_;
  const std::string dbname_;

  // table_cache_ provides its own synchronization
  TableCache* const table_cache_;

  // Lock over the persistent DB state.  Non-null iff successfully acquired.
  FileLock* db_lock_;

  // State below is protected by mutex_
  port::Mutex mutex_;
  std::atomic<bool> shutting_down_;
  port::CondVar background_work_finished_signal_ GUARDED_BY(mutex_);
  MemTable* mem_;
  MemTable* imm_ GUARDED_BY(mutex_);  // Memtable being compacted
  std::atomic<bool> has_imm_;         // So bg thread can detect non-null imm_
  WritableFile* logfile_;
  uint64_t logfile_number_ GUARDED_BY(mutex_);
  log::Writer* log_;
  uint32_t seed_ GUARDED_BY(mutex_);  // For sampling.

  // Queue of writers.
  std::deque<Writer*> writers_ GUARDED_BY(mutex_);
  WriteBatch* tmp_batch_ GUARDED_BY(mutex_);

  SnapshotList snapshots_ GUARDED_BY(mutex_);

  // Set of table files to protect from deletion because they are
  // part of ongoing compactions.
  std::set<uint64_t> pending_outputs_ GUARDED_BY(mutex_);

  // Has a background compaction been scheduled or is running?
  bool background_compaction_scheduled_ GUARDED_BY(mutex_);

  // Manifest-writer token (Race 1).  True while some thread is between
  // choosing the content of a VersionEdit that depends on the current
  // version and finishing VersionSet::LogAndApply() for it.
  bool manifest_writer_busy_ GUARDED_BY(mutex_);
  port::CondVar manifest_writer_cv_ GUARDED_BY(mutex_);

  // True from the moment a major compaction (automatic, manual or trivial
  // move) picks its inputs until its result is installed (Race 3).
  bool compaction_in_progress_ GUARDED_BY(mutex_);

  // Dedicated flush thread (flush decoupling).  Not joinable when
  // options_.decouple_flush is false.  The thread sleeps on flush_cv_,
  // which is signalled when imm_ is created and on shutdown.
  std::thread flush_thread_;
  port::CondVar flush_cv_ GUARDED_BY(mutex_);

  ManualCompaction* manual_compaction_ GUARDED_BY(mutex_);

  VersionSet* const versions_ GUARDED_BY(mutex_);

  // Have we encountered a background error in paranoid mode?
  Status bg_error_ GUARDED_BY(mutex_);

  CompactionStats stats_[config::kNumLevels] GUARDED_BY(mutex_);

  InstrumentationStats instr_ GUARDED_BY(mutex_);
};

// Sanitize db options.  The caller should delete result.info_log if
// it is not equal to src.info_log.
Options SanitizeOptions(const std::string& db,
                        const InternalKeyComparator* icmp,
                        const InternalFilterPolicy* ipolicy,
                        const Options& src);

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_DB_DB_IMPL_H_
