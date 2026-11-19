// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
//
// Tests for Options::decouple_flush (dedicated flush thread).

#include <atomic>
#include <cstdio>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

#include "gtest/gtest.h"
#include "db/db_impl.h"
#include "leveldb/db.h"
#include "leveldb/env.h"
#include "leveldb/iterator.h"
#include "port/port.h"
#include "util/mutexlock.h"
#include "util/testutil.h"

namespace leveldb {

namespace {

bool HasSuffix(const std::string& fname, const char* suffix) {
  const size_t n = std::strlen(suffix);
  return fname.size() >= n && fname.compare(fname.size() - n, n, suffix) == 0;
}

bool IsTableFile(const std::string& fname) { return HasSuffix(fname, ".ldb"); }

// Env that can
//  (a) hold Sync() of the next table file created after ArmGate() until
//      OpenGate() is called, so a test can freeze a flush or a compaction
//      in the middle of writing its output, and
//  (b) fail creation of table files.
class GateEnv : public EnvWrapper {
 public:
  explicit GateEnv(Env* base)
      : EnvWrapper(base),
        fail_table_creation_(false),
        log_files_created_(0),
        cv_(&mu_),
        armed_(false),
        gate_open_(true),
        blocked_(false) {}

  void ArmGate() {
    MutexLock l(&mu_);
    armed_ = true;
    gate_open_ = false;
    blocked_ = false;
  }

  // Wait until the gated file is blocked inside Sync().
  void WaitUntilBlocked() {
    MutexLock l(&mu_);
    while (!blocked_) cv_.Wait();
  }

  void OpenGate() {
    MutexLock l(&mu_);
    gate_open_ = true;
    cv_.SignalAll();
  }

  Status NewWritableFile(const std::string& fname,
                         WritableFile** result) override {
    if (HasSuffix(fname, ".log")) {
      log_files_created_.fetch_add(1, std::memory_order_acq_rel);
    }
    const bool is_table = IsTableFile(fname);
    if (is_table && fail_table_creation_.load(std::memory_order_acquire)) {
      return Status::IOError("injected table creation failure", fname);
    }
    Status s = target()->NewWritableFile(fname, result);
    if (s.ok() && is_table) {
      bool gate_this_file = false;
      {
        MutexLock l(&mu_);
        if (armed_) {
          armed_ = false;
          gate_this_file = true;
        }
      }
      if (gate_this_file) *result = new GatedFile(this, *result);
    }
    return s;
  }

  std::atomic<bool> fail_table_creation_;
  // Number of WAL files created; a memtable switch creates one.
  std::atomic<int> log_files_created_;

 private:
  class GatedFile : public WritableFile {
   public:
    GatedFile(GateEnv* env, WritableFile* base) : env_(env), base_(base) {}
    ~GatedFile() override { delete base_; }
    Status Append(const Slice& data) override { return base_->Append(data); }
    Status Close() override { return base_->Close(); }
    Status Flush() override { return base_->Flush(); }
    Status Sync() override {
      env_->BlockInSync();
      return base_->Sync();
    }

   private:
    GateEnv* const env_;
    WritableFile* const base_;
  };

  void BlockInSync() {
    MutexLock l(&mu_);
    blocked_ = true;
    cv_.SignalAll();
    while (!gate_open_) cv_.Wait();
  }

  port::Mutex mu_;
  port::CondVar cv_;
  bool armed_;
  bool gate_open_;
  bool blocked_;
};

}  // namespace

class FlushDecouplingTest : public testing::Test {
 public:
  FlushDecouplingTest() : env_(Env::Default()), db_(nullptr) {
    dbname_ = testing::TempDir() + "flush_decoupling_test";
    DestroyDB(dbname_, Options());
  }

  ~FlushDecouplingTest() override {
    delete db_;
    DestroyDB(dbname_, Options());
  }

  Options DecoupledOptions() {
    Options options;
    options.create_if_missing = true;
    options.env = &env_;
    options.decouple_flush = true;
    return options;
  }

  void Open(const Options& options) {
    delete db_;
    db_ = nullptr;
    ASSERT_LEVELDB_OK(DB::Open(options, dbname_, &db_));
  }

  DBImpl* dbfull() { return reinterpret_cast<DBImpl*>(db_); }

  int NumFilesAtLevel(int level) {
    std::string value;
    EXPECT_TRUE(db_->GetProperty(
        "leveldb.num-files-at-level" + std::to_string(level), &value));
    return std::stoi(value);
  }

  std::string Get(const std::string& key) {
    std::string value;
    Status s = db_->Get(ReadOptions(), key, &value);
    if (s.IsNotFound()) return "NOT_FOUND";
    if (!s.ok()) return s.ToString();
    return value;
  }

  // Value of one counter of the "leveldb.flush-decoupling-stats" property.
  uint64_t Stat(const std::string& key) {
    std::string value;
    EXPECT_TRUE(db_->GetProperty("leveldb.flush-decoupling-stats", &value));
    const std::string needle = key + "=";
    size_t pos = 0;
    while ((pos = value.find(needle, pos)) != std::string::npos) {
      if (pos == 0 || value[pos - 1] == '\n') {
        return std::stoull(value.substr(pos + needle.size()));
      }
      pos++;
    }
    ADD_FAILURE() << "no counter " << key << " in:\n" << value;
    return 0;
  }

  // Write each key with value "v-<key>" and flush the memtable.
  void FlushKeys(const std::vector<std::string>& keys) {
    for (const std::string& k : keys) {
      ASSERT_LEVELDB_OK(db_->Put(WriteOptions(), k, "v-" + k));
    }
    ASSERT_LEVELDB_OK(dbfull()->TEST_CompactMemTable());
  }

  GateEnv env_;
  std::string dbname_;
  DB* db_;
};

// Race 3.  A flush that finishes while a major compaction is running must
// stay in level-0.  Here the compaction merges level-1 files [c..f] and
// [h..j] (with level-2 files [b..d] and [i..k]) into one level-2 output
// that spans the gap (f, h).  A flush of "g" overlaps nothing in levels
// 0-2, so PickLevelForMemTableOutput() alone would push it to level-2,
// where it would overlap the compaction output once that is installed
// (Debug builds abort in VersionSet::Builder::SaveTo).
//
// The test also shows the decoupling itself: the flush completes while the
// compaction thread is blocked writing its output.
TEST_F(FlushDecouplingTest, FlushDuringCompactionStaysInLevel0) {
  Open(DecoupledOptions());

  FlushKeys({"b", "d"});
  FlushKeys({"i", "k"});
  ASSERT_EQ(2, NumFilesAtLevel(2));
  FlushKeys({"c", "f"});  // Overlaps [b..d] in level-2: stops at level-1.
  FlushKeys({"h", "j"});  // Overlaps [i..k] in level-2: stops at level-1.
  ASSERT_EQ(0, NumFilesAtLevel(0));
  ASSERT_EQ(2, NumFilesAtLevel(1));
  ASSERT_EQ(2, NumFilesAtLevel(2));

  // Freeze the compaction while it writes its level-2 output.
  env_.ArmGate();
  std::thread compactor(
      [this]() { dbfull()->TEST_CompactRange(1, nullptr, nullptr); });
  env_.WaitUntilBlocked();

  // Flush while the compaction is in flight.
  EXPECT_EQ(0, Stat("flush_forced_l0"));
  FlushKeys({"g"});
  EXPECT_EQ(1, NumFilesAtLevel(0));
  // Without the Race 3 rule this flush would have gone to level-2.
  EXPECT_EQ(1, Stat("flush_forced_l0"));
  EXPECT_EQ(2, NumFilesAtLevel(1));  // Compaction result not installed yet.

  env_.OpenGate();
  compactor.join();
  EXPECT_EQ(1, NumFilesAtLevel(0));
  EXPECT_EQ(0, NumFilesAtLevel(1));

  const std::vector<std::string> keys = {"b", "c", "d", "f", "g",
                                         "h", "i", "j", "k"};
  for (const std::string& k : keys) EXPECT_EQ("v-" + k, Get(k));

  // The MANIFEST must describe the same state.
  Open(DecoupledOptions());
  for (const std::string& k : keys) EXPECT_EQ("v-" + k, Get(k));
}

// Many concurrent writers with a tiny write buffer: lots of flushes on the
// flush thread racing with compactions on the background thread (Races 1
// and 2 would show up as lost or deleted table files).
TEST_F(FlushDecouplingTest, ConcurrentWritesAndCompactions) {
  Options options = DecoupledOptions();
  options.write_buffer_size = 64 << 10;  // Smallest allowed.
  Open(options);

  constexpr int kWriters = 4;
  constexpr int kKeysPerWriter = 2500;
  constexpr int kRounds = 4;  // Every key is overwritten kRounds - 1 times.
  static constexpr int kValueSize = 400;

  auto key_of = [](int t, int k) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "t%d-%06d", t, k);
    return std::string(buf);
  };
  auto value_of = [](const std::string& key, int round) {
    std::string v = key + "-r" + std::to_string(round) + "-";
    v.resize(kValueSize, 'x');
    return v;
  };

  std::atomic<bool> writers_done(false);
  std::vector<std::thread> threads;
  for (int t = 0; t < kWriters; t++) {
    threads.emplace_back([&, t]() {
      for (int r = 0; r < kRounds; r++) {
        for (int k = 0; k < kKeysPerWriter; k++) {
          const std::string key = key_of(t, k);
          ASSERT_LEVELDB_OK(db_->Put(WriteOptions(), key, value_of(key, r)));
        }
      }
    });
  }
  // A reader keeps taking references to mem_/imm_/current_ meanwhile.
  std::thread reader([&]() {
    std::string value;
    int i = 0;
    while (!writers_done.load(std::memory_order_acquire)) {
      Status s = db_->Get(ReadOptions(), key_of(i % kWriters, i % kKeysPerWriter),
                          &value);
      ASSERT_TRUE(s.ok() || s.IsNotFound()) << s.ToString();
      i++;
    }
  });
  for (std::thread& th : threads) th.join();
  writers_done.store(true, std::memory_order_release);
  reader.join();

  auto verify = [&]() {
    for (int t = 0; t < kWriters; t++) {
      for (int k = 0; k < kKeysPerWriter; k++) {
        const std::string key = key_of(t, k);
        ASSERT_EQ(value_of(key, kRounds - 1), Get(key));
      }
    }
    Iterator* iter = db_->NewIterator(ReadOptions());
    int count = 0;
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) count++;
    ASSERT_LEVELDB_OK(iter->status());
    delete iter;
    ASSERT_EQ(kWriters * kKeysPerWriter, count);
  };

  verify();
  // Some flushes must have happened.
  int table_files = 0;
  for (int level = 0; level < config::kNumLevels; level++) {
    table_files += NumFilesAtLevel(level);
  }
  ASSERT_GT(table_files, 0);

  // Reopen in decoupled mode, then in the original mode: the on-disk format
  // is unchanged.
  Open(options);
  verify();
  Options shared_thread = options;
  shared_thread.decouple_flush = false;
  Open(shared_thread);
  verify();
}

// A failed flush must surface as an error to writers instead of leaving
// them blocked waiting for imm_ to drain.
TEST_F(FlushDecouplingTest, FlushErrorIsReportedToWriters) {
  Options options = DecoupledOptions();
  options.write_buffer_size = 64 << 10;
  Open(options);
  ASSERT_LEVELDB_OK(db_->Put(WriteOptions(), "foo", "v1"));

  env_.fail_table_creation_.store(true, std::memory_order_release);
  const std::string big(1000, 'x');
  Status s;
  for (int i = 0; i < 2000 && s.ok(); i++) {
    s = db_->Put(WriteOptions(), "k" + std::to_string(i), big);
  }
  EXPECT_FALSE(s.ok());
  EXPECT_FALSE(db_->Put(WriteOptions(), "after", "error").ok());
  env_.fail_table_creation_.store(false, std::memory_order_release);

  // Everything acknowledged before the error is still in the log.
  Open(options);
  EXPECT_EQ("v1", Get("foo"));
}

// Closing the DB while the flush thread is in the middle of a flush: the
// destructor must join the flush thread, and the unflushed data must be
// recovered from the log on the next open.
TEST_F(FlushDecouplingTest, CloseDuringFlush) {
  Options options = DecoupledOptions();
  options.write_buffer_size = 64 << 10;
  Open(options);

  env_.ArmGate();  // The first table file is the flush output.
  const std::string big(1000, 'y');
  int written = 0;
  // Write until the memtable switches (the writer creates a new WAL file
  // synchronously) and stop there, so the new memtable cannot fill up
  // while the flush is held in Sync().
  const int logs_before = env_.log_files_created_.load();
  while (env_.log_files_created_.load() == logs_before) {
    ASSERT_LT(written, 1000);
    ASSERT_LEVELDB_OK(
        db_->Put(WriteOptions(), "k" + std::to_string(written), big));
    written++;
  }
  env_.WaitUntilBlocked();

  std::thread opener([this]() {
    Env::Default()->SleepForMicroseconds(200 * 1000);
    env_.OpenGate();
  });
  delete db_;  // Blocks until the flush thread exits.
  db_ = nullptr;
  opener.join();

  Open(options);
  for (int i = 0; i < written; i++) {
    ASSERT_EQ(big, Get("k" + std::to_string(i)));
  }
}

// Measurement counters (leveldb.flush-decoupling-stats) in both modes.
TEST_F(FlushDecouplingTest, InstrumentationStats) {
  for (bool decoupled : {false, true}) {
    SCOPED_TRACE(decoupled ? "decoupled" : "shared");
    Options options = DecoupledOptions();
    options.decouple_flush = decoupled;
    delete db_;
    db_ = nullptr;
    DestroyDB(dbname_, options);
    Open(options);

    EXPECT_EQ(decoupled ? 1u : 0u, Stat("decoupled"));
    EXPECT_EQ(0u, Stat("user_writes"));

    FlushKeys({"a", "b"});  // Empty tree: pushed to level-2.
    FlushKeys({"a"});       // Overlaps level-2: stops at level-1.
    FlushKeys({"a"});       // Overlaps level-1: level-0.
    EXPECT_EQ(4u, Stat("user_writes"));
    EXPECT_GT(Stat("user_bytes"), 4u);
    EXPECT_EQ(1u, Stat("flush_level0"));
    EXPECT_EQ(1u, Stat("flush_level1"));
    EXPECT_EQ(1u, Stat("flush_level2"));
    EXPECT_EQ(0u, Stat("flush_forced_l0"));
    EXPECT_EQ(0u, Stat("flush_token_waits"));
    // Flush output is counted in stats_[level].bytes_written.
    EXPECT_GT(Stat("L0_bytes_written"), 0u);
    EXPECT_GT(Stat("L2_bytes_written"), 0u);
  }
}

}  // namespace leveldb
