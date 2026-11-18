// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
//
// Tests for the Pthreads compaction options: key-range partitioned
// compaction (Options::key_range_workers, key_range_pause_on_flush) and the
// block-level SSTable pipeline (Options::sstable_pipeline_*).
//
// Every configuration must leave exactly the same internal entries (user key,
// sequence number, type, value) as upstream compaction, so the tests compare
// full internal-iterator dumps against a run with all options off.

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "gtest/gtest.h"
#include "db/db_impl.h"
#include "db/dbformat.h"
#include "db/filename.h"
#include "db/log_writer.h"
#include "db/version_edit.h"
#include "leveldb/comparator.h"
#include "leveldb/db.h"
#include "leveldb/env.h"
#include "leveldb/filter_policy.h"
#include "leveldb/table_builder.h"
#include "util/testutil.h"

namespace leveldb {

namespace {

struct Config {
  const char* name;
  int range_workers;
  int block_workers;
  bool writer;
  bool shared;
  bool pause_on_flush;
};

const Config kConfigs[] = {
    {"Range1", 1, 0, false, false, false},
    {"Range2", 2, 0, false, false, false},
    {"Range4", 4, 0, false, false, false},
    {"Range8", 8, 0, false, false, false},
    {"Block1", 0, 1, false, false, false},
    {"Block4", 0, 4, false, false, false},
    {"Block2Writer", 0, 2, true, false, false},
    {"Block2Shared", 0, 2, false, true, false},
    {"Range4Block2", 4, 2, false, false, false},
    {"Range8Block2WriterShared", 8, 2, true, true, false},
    {"Range4PauseOnFlush", 4, 0, false, false, true},
    {"Range8Block2PauseOnFlush", 8, 2, false, false, true},
};

void Apply(const Config* config, Options* options) {
  if (config == nullptr) return;  // Upstream code paths.
  options->key_range_workers = config->range_workers;
  options->key_range_pause_on_flush = config->pause_on_flush;
  options->sstable_pipeline_workers = config->block_workers;
  options->sstable_pipeline_writer = config->writer;
  options->sstable_pipeline_shared = config->shared;
}

class ReverseComparator : public Comparator {
 public:
  int Compare(const Slice& a, const Slice& b) const override {
    return -a.compare(b);
  }
  const char* Name() const override { return "pthread-compaction.reverse"; }
  void FindShortestSeparator(std::string*, const Slice&) const override {}
  void FindShortSuccessor(std::string*) const override {}
};

const Comparator* Reverse() {
  static const Comparator* const comparator = new ReverseComparator;
  return comparator;
}

std::string Key(int i) {
  char buf[32];
  std::snprintf(buf, sizeof(buf), "key-%08d", i);
  return buf;
}

// Deterministic, poorly compressible value for (key, round).
std::string Value(int i, int round) {
  uint64_t x = static_cast<uint64_t>(i + 1) +
               static_cast<uint64_t>(round + 1) * 100003;
  std::string v(256, ' ');
  for (char& c : v) {
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    c = static_cast<char>(x);
  }
  return v;
}

// Fails Sync() of table files while armed (compaction output cannot be made
// durable), to check that a failed compaction keeps its inputs.
class SyncFailEnv : public EnvWrapper {
 public:
  SyncFailEnv() : EnvWrapper(Env::Default()) {}

  std::atomic<bool> fail{false};
  std::atomic<int> failures{0};

  Status NewWritableFile(const std::string& fname,
                         WritableFile** result) override {
    Status s = target()->NewWritableFile(fname, result);
    if (s.ok() && fname.size() >= 4 &&
        fname.compare(fname.size() - 4, 4, ".ldb") == 0) {
      *result = new FailingFile(*result, this);
    }
    return s;
  }

 private:
  class FailingFile : public WritableFile {
   public:
    FailingFile(WritableFile* base, SyncFailEnv* env) : base_(base), env_(env) {}
    Status Append(const Slice& data) override { return base_->Append(data); }
    Status Close() override { return base_->Close(); }
    Status Flush() override { return base_->Flush(); }
    Status Sync() override {
      if (env_->fail.load()) {
        env_->failures.fetch_add(1);
        return Status::IOError("injected table sync failure");
      }
      return base_->Sync();
    }

   private:
    std::unique_ptr<WritableFile> base_;
    SyncFailEnv* env_;
  };
};

constexpr int kNumKeys = 4000;
constexpr int kHotVersions = 1024;
const char kHotKey[] = "hot-key-history";

class PthreadCompactionTest : public testing::TestWithParam<Config> {
 protected:
  struct Dumps {
    std::string with_snapshots;  // Internal entries while snapshots are held.
    std::string released;        // Internal entries after releasing them.
  };

  PthreadCompactionTest() : filter_(NewBloomFilterPolicy(10)) {
    dbname_ = testing::TempDir() + "pthread_compaction_test";
  }

  ~PthreadCompactionTest() override { DestroyDB(dbname_, Options()); }

  Options MakeOptions(const Config* config, const Comparator* comparator) {
    Options options;
    options.env = &env_;
    options.create_if_missing = true;
    options.paranoid_checks = true;
    // Small memtables and tables: many flushes, many files per compaction,
    // so compactions are split into several ranges.
    options.write_buffer_size = 128 * 1024;
    options.max_file_size = 256 * 1024;
    options.filter_policy = filter_.get();
    if (comparator != nullptr) options.comparator = comparator;
    Apply(config, &options);
    return options;
  }

  DB* Open(const Options& options) {
    DB* db = nullptr;
    EXPECT_LEVELDB_OK(DB::Open(options, dbname_, &db));
    return db;
  }

  // Checks every key at `snapshot` against round `round`; every 7th key is
  // deleted if `deleted`.
  static void Verify(DB* db, const Snapshot* snapshot, int round,
                     bool deleted) {
    ReadOptions read;
    read.verify_checksums = true;
    read.snapshot = snapshot;
    std::unique_ptr<Iterator> it(db->NewIterator(read));
    int count = 0;
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      if (it->key() != Slice(kHotKey)) ++count;
    }
    ASSERT_LEVELDB_OK(it->status());
    ASSERT_EQ(kNumKeys - (deleted ? (kNumKeys + 6) / 7 : 0), count);
    for (int i = 0; i < kNumKeys; ++i) {
      std::string value;
      Status s = db->Get(read, Key(i), &value);
      if (deleted && i % 7 == 0) {
        ASSERT_TRUE(s.IsNotFound()) << Key(i);
      } else {
        ASSERT_LEVELDB_OK(s);
        ASSERT_EQ(Value(i, round), value) << Key(i);
      }
    }
  }

  static std::string DumpInternal(DB* db) {
    std::unique_ptr<Iterator> it(
        static_cast<DBImpl*>(db)->TEST_NewInternalIterator());
    std::string out;
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      out += std::to_string(it->key().size()) + ":";
      out.append(it->key().data(), it->key().size());
      out += std::to_string(it->value().size()) + ":";
      out.append(it->value().data(), it->value().size());
    }
    EXPECT_LEVELDB_OK(it->status());
    return out;
  }

  // Snapshots, overwrites, tombstones above older data, one user key with
  // many versions spanning several tables, and reopen.
  Dumps RunScenario(const Config* config, const Comparator* comparator) {
    DestroyDB(dbname_, Options());
    Options options = MakeOptions(config, comparator);
    options.error_if_exists = true;
    std::unique_ptr<DB> db(Open(options));
    DBImpl* impl = static_cast<DBImpl*>(db.get());
    Dumps dumps;

    for (int i = 0; i < kNumKeys; ++i) {
      EXPECT_LEVELDB_OK(db->Put(WriteOptions(), Key(i), Value(i, 0)));
    }
    db->CompactRange(nullptr, nullptr);
    // The old values now sit below the levels compacted next: a new
    // tombstone must survive until the older value is merged away.
    const Snapshot* first = db->GetSnapshot();
    for (int i = 0; i < kNumKeys; ++i) {
      EXPECT_LEVELDB_OK(db->Put(WriteOptions(), Key(i), Value(i, 1)));
    }
    const Snapshot* second = db->GetSnapshot();
    for (int i = 0; i < kNumKeys; ++i) {
      EXPECT_LEVELDB_OK(db->Put(WriteOptions(), Key(i), Value(i, 2)));
    }
    for (int i = 0; i < kNumKeys; i += 7) {
      EXPECT_LEVELDB_OK(db->Delete(WriteOptions(), Key(i)));
    }
    EXPECT_LEVELDB_OK(impl->TEST_CompactMemTable());
    impl->TEST_CompactRange(0, nullptr, nullptr);
    Verify(db.get(), first, 0, false);
    Verify(db.get(), second, 1, false);
    Verify(db.get(), nullptr, 2, true);

    db->CompactRange(nullptr, nullptr);
    Verify(db.get(), first, 0, false);
    Verify(db.get(), second, 1, false);
    Verify(db.get(), nullptr, 2, true);

    // Versions of one user key never cross a range boundary. The oldest
    // snapshot predates all of them, so every version must be retained.
    for (int i = 0; i < kHotVersions; ++i) {
      EXPECT_LEVELDB_OK(
          db->Put(WriteOptions(), kHotKey, Value(i, 99) + Value(i, 100)));
    }
    EXPECT_LEVELDB_OK(impl->TEST_CompactMemTable());
    db->CompactRange(nullptr, nullptr);
    std::string value;
    ReadOptions old_read;
    old_read.snapshot = first;
    EXPECT_TRUE(db->Get(old_read, kHotKey, &value).IsNotFound());
    EXPECT_LEVELDB_OK(db->Get(ReadOptions(), kHotKey, &value));
    EXPECT_EQ(Value(kHotVersions - 1, 99) + Value(kHotVersions - 1, 100),
              value);
    {
      std::unique_ptr<Iterator> it(impl->TEST_NewInternalIterator());
      int versions = 0;
      for (it->SeekToFirst(); it->Valid(); it->Next()) {
        if (ExtractUserKey(it->key()) == Slice(kHotKey)) ++versions;
      }
      EXPECT_LEVELDB_OK(it->status());
      EXPECT_EQ(kHotVersions, versions);
    }
    dumps.with_snapshots = DumpInternal(db.get());

    db->ReleaseSnapshot(second);
    db->ReleaseSnapshot(first);
    EXPECT_LEVELDB_OK(db->Delete(WriteOptions(), kHotKey));
    db->CompactRange(nullptr, nullptr);
    Verify(db.get(), nullptr, 2, true);
    dumps.released = DumpInternal(db.get());

    db.reset();
    options.error_if_exists = false;
    db.reset(Open(options));
    Verify(db.get(), nullptr, 2, true);
    return dumps;
  }

  // Upstream result for a comparator, computed once per test binary.
  const Dumps& Baseline(const Comparator* comparator) {
    static std::map<const Comparator*, Dumps>* cache =
        new std::map<const Comparator*, Dumps>;
    auto it = cache->find(comparator);
    if (it == cache->end()) {
      it = cache->emplace(comparator, RunScenario(nullptr, comparator)).first;
    }
    return it->second;
  }

  SyncFailEnv env_;
  std::unique_ptr<const FilterPolicy> filter_;
  std::string dbname_;
};

TEST_P(PthreadCompactionTest, SameEntriesAsUpstream) {
  const Dumps& expected = Baseline(nullptr);
  Dumps actual = RunScenario(&GetParam(), nullptr);
  EXPECT_TRUE(expected.with_snapshots == actual.with_snapshots);
  EXPECT_TRUE(expected.released == actual.released);
}

TEST_P(PthreadCompactionTest, SameEntriesAsUpstreamReverseComparator) {
  const Dumps& expected = Baseline(Reverse());
  Dumps actual = RunScenario(&GetParam(), Reverse());
  EXPECT_TRUE(expected.with_snapshots == actual.with_snapshots);
  EXPECT_TRUE(expected.released == actual.released);
}

// Writers on disjoint keys race with repeated manual and background
// compactions (and memtable flushes during range compaction).
TEST_P(PthreadCompactionTest, ConcurrentWritesAndCompactions) {
  DestroyDB(dbname_, Options());
  Options options = MakeOptions(&GetParam(), nullptr);
  std::unique_ptr<DB> db(Open(options));
  for (int i = 0; i < kNumKeys; ++i) {
    ASSERT_LEVELDB_OK(db->Put(WriteOptions(), Key(i), Value(i, 0)));
  }
  constexpr int kWriters = 4;
  std::atomic<bool> start{false};
  std::atomic<bool> writers_done{false};
  std::vector<std::thread> threads;
  for (int id = 0; id < kWriters; ++id) {
    threads.emplace_back([&, id] {
      while (!start.load()) std::this_thread::yield();
      for (int i = id; i < kNumKeys; i += kWriters) {
        EXPECT_LEVELDB_OK(db->Put(WriteOptions(), Key(i), Value(i, 1)));
      }
    });
  }
  std::thread compactor([&] {
    while (!start.load()) std::this_thread::yield();
    do {
      db->CompactRange(nullptr, nullptr);
    } while (!writers_done.load());
  });
  start.store(true);
  for (auto& t : threads) t.join();
  writers_done.store(true);
  compactor.join();
  db->CompactRange(nullptr, nullptr);
  Verify(db.get(), nullptr, 1, false);

  db.reset();
  db.reset(Open(options));
  Verify(db.get(), nullptr, 1, false);
}

// A compaction whose outputs cannot be synced must not lose data: the inputs
// stay live, and the DB recovers after reopening.
TEST_P(PthreadCompactionTest, FailedCompactionKeepsInputs) {
  DestroyDB(dbname_, Options());
  Options options = MakeOptions(&GetParam(), nullptr);
  std::unique_ptr<DB> db(Open(options));
  for (int round = 0; round < 2; ++round) {
    for (int i = 0; i < kNumKeys; ++i) {
      ASSERT_LEVELDB_OK(db->Put(WriteOptions(), Key(i), Value(i, round)));
    }
  }
  ASSERT_LEVELDB_OK(static_cast<DBImpl*>(db.get())->TEST_CompactMemTable());

  env_.fail.store(true);
  db->CompactRange(nullptr, nullptr);
  ASSERT_GT(env_.failures.load(), 0);
  Verify(db.get(), nullptr, 1, false);
  db.reset();
  env_.fail.store(false);

  db.reset(Open(options));
  Verify(db.get(), nullptr, 1, false);
  db->CompactRange(nullptr, nullptr);
  Verify(db.get(), nullptr, 1, false);
}

// Builds a table file directly from internal keys (no DB involved).
void WriteTable(Options options, const std::string& dbname, uint64_t number,
                int level,
                const std::vector<std::pair<InternalKey, std::string>>& rows,
                VersionEdit* edit) {
  InternalKeyComparator icmp(options.comparator);
  options.comparator = &icmp;
  options.filter_policy = nullptr;
  // The shared pool is owned by an open DB; a standalone builder uses its own.
  options.sstable_pipeline_shared = false;
  WritableFile* raw;
  ASSERT_LEVELDB_OK(
      options.env->NewWritableFile(TableFileName(dbname, number), &raw));
  std::unique_ptr<WritableFile> file(raw);
  TableBuilder builder(options, file.get());
  for (const auto& row : rows) builder.Add(row.first.Encode(), row.second);
  ASSERT_LEVELDB_OK(builder.Finish());
  ASSERT_LEVELDB_OK(file->Sync());
  ASSERT_LEVELDB_OK(file->Close());
  edit->AddFile(level, number, builder.FileSize(), rows.front().first,
                rows.back().first);
}

// An overlapping target-level table ends with a tombstone for "b" while the
// next target table starts with an older value of the same user key "b".
// Compacting level 1 must pull in both target tables (user-key boundary), or
// the deleted value would become visible again.
TEST_P(PthreadCompactionTest, TargetLevelUserKeyBoundary) {
  DestroyDB(dbname_, Options());
  Options options = MakeOptions(&GetParam(), nullptr);
  options.filter_policy = nullptr;
  ASSERT_LEVELDB_OK(env_.CreateDir(dbname_));
  VersionEdit edit;
  edit.SetComparatorName(options.comparator->Name());
  edit.SetLogNumber(0);
  edit.SetNextFile(100);
  edit.SetLastSequence(5);
  WriteTable(options, dbname_, 10, 1,
             {{InternalKey("a", 3, kTypeValue), "new-a"}}, &edit);
  WriteTable(options, dbname_, 11, 2,
             {{InternalKey("a", 1, kTypeValue), "old-a"},
              {InternalKey("b", 4, kTypeDeletion), ""}},
             &edit);
  WriteTable(options, dbname_, 12, 2,
             {{InternalKey("b", 2, kTypeValue), "old-b"},
              {InternalKey("c", 5, kTypeValue), "c"}},
             &edit);
  {
    WritableFile* raw;
    ASSERT_LEVELDB_OK(
        env_.NewWritableFile(DescriptorFileName(dbname_, 1), &raw));
    std::unique_ptr<WritableFile> file(raw);
    log::Writer log(file.get());
    std::string record;
    edit.EncodeTo(&record);
    ASSERT_LEVELDB_OK(log.AddRecord(record));
    ASSERT_LEVELDB_OK(file->Sync());
    ASSERT_LEVELDB_OK(file->Close());
  }
  ASSERT_LEVELDB_OK(SetCurrentFile(&env_, dbname_, 1));

  std::unique_ptr<DB> db(Open(options));
  std::string value;
  ASSERT_TRUE(db->Get(ReadOptions(), "b", &value).IsNotFound());
  Slice a("a");
  static_cast<DBImpl*>(db.get())->TEST_CompactRange(1, &a, &a);
  ASSERT_TRUE(db->Get(ReadOptions(), "b", &value).IsNotFound());
  ASSERT_LEVELDB_OK(db->Get(ReadOptions(), "a", &value));
  ASSERT_EQ("new-a", value);
  ASSERT_LEVELDB_OK(db->Get(ReadOptions(), "c", &value));
  ASSERT_EQ("c", value);

  db.reset();
  db.reset(Open(options));
  ASSERT_TRUE(db->Get(ReadOptions(), "b", &value).IsNotFound());
}

INSTANTIATE_TEST_SUITE_P(
    Configs, PthreadCompactionTest, testing::ValuesIn(kConfigs),
    [](const testing::TestParamInfo<Config>& info) { return info.param.name; });

TEST(PthreadCompactionOptionsTest, InvalidPipelineConfigurationIsRejected) {
  std::string dbname = testing::TempDir() + "pthread_compaction_invalid";
  DestroyDB(dbname, Options());
  Options options;
  options.create_if_missing = true;
  options.sstable_pipeline_workers = 17;  // Supported range is 0..16.
  DB* db = nullptr;
  ASSERT_LEVELDB_OK(DB::Open(options, dbname, &db));
  ASSERT_LEVELDB_OK(db->Put(WriteOptions(), "k", "v"));
  EXPECT_FALSE(static_cast<DBImpl*>(db)->TEST_CompactMemTable().ok());
  delete db;
  DestroyDB(dbname, Options());
}

}  // namespace

}  // namespace leveldb
