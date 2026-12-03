// PP_final: byte equivalence and asynchronous pool lifecycle regression tests.
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <thread>
#include "gtest/gtest.h"
#include "leveldb/env.h"
#include "leveldb/filter_policy.h"
#include "leveldb/table_builder.h"
#include "table/sstable_pipeline.h"

namespace leveldb {
namespace {
class MemoryFile : public WritableFile {
 public:
  std::string bytes;
  bool fail = false;
  Status Append(const Slice& s) override {
    if (fail) return Status::IOError("injected append");
    bytes.append(s.data(), s.size()); return Status::OK();
  }
  Status Close() override { return Status::OK(); }
  Status Flush() override { return Status::OK(); }
  Status Sync() override { return Status::OK(); }
};

std::string Build(Options options, bool flush, bool fail = false) {
  MemoryFile file;
  file.fail = fail;
  TableBuilder builder(options, &file);
  for (int i = 0; i < 6000 && builder.status().ok(); ++i) {
    char key[32]; std::snprintf(key, sizeof(key), "%016d", i);
    std::string value(100 + i % 71, char('a' + i % 23));
    // PP_final: exercise both successful compression and raw-block fallback.
    if (i % 2) {
      uint32_t state = 1234567u + i;
      for (char& byte : value) {
        state = state * 1664525u + 1013904223u;
        byte = static_cast<char>(state >> 24);
      }
    }
    builder.Add(key, value);
    if (flush && i % 137 == 0) builder.Flush();
  }
  Status status = builder.Finish();
  if (fail) EXPECT_FALSE(status.ok()); else EXPECT_TRUE(status.ok()) << status.ToString();
  return file.bytes;
}

TEST(BlockBackendTest, BytesMatchSerialIncludingWriterAndSharedPool) {
  std::unique_ptr<const FilterPolicy> filter(NewBloomFilterPolicy(10));
  for (bool flush : {false, true}) {
    Options serial; serial.block_size = 512; serial.filter_policy = filter.get();
    const auto expected = Build(serial, flush);
    for (int workers : {1, 2, 4, 8}) {
      for (bool writer : {false, true}) {
        for (bool shared : {false, true}) {
          Options opt = serial;
          opt.sstable_pipeline_workers = workers;
          opt.sstable_pipeline_writer = writer;
          opt.sstable_pipeline_shared = shared;
          opt.sstable_pipeline_batch_blocks = 32;
          if (shared) opt.sstable_shared_pool = std::make_shared<PipelinePool>(workers);
          const auto actual = Build(opt, flush);
          EXPECT_EQ(expected, actual);
          // PP_final: export one identical case for cross-binary comparison.
          if (flush && workers == 8 && writer && shared) {
            if (const char* directory = std::getenv("STEP14_BYTES_DIR")) {
              std::ofstream(std::string(directory) + "/serial.sst", std::ios::binary).write(expected.data(), expected.size());
              std::ofstream(std::string(directory) + "/pipeline.sst", std::ios::binary).write(actual.data(), actual.size());
            }
          }
        }
      }
    }
  }
}

TEST(BlockBackendTest, SharedConcurrentProducersAndAppendFailure) {
  Options opt; opt.block_size = 512;
  const auto expected = Build(opt, false);
  opt.sstable_pipeline_workers = 2;
  opt.sstable_pipeline_batch_blocks = 1;
  opt.sstable_pipeline_shared = true;
  opt.sstable_shared_pool = std::make_shared<PipelinePool>(2);
  ASSERT_TRUE(opt.sstable_shared_pool->valid());
  std::thread a([&] { EXPECT_EQ(expected, Build(opt, false)); });
  std::thread b([&] { EXPECT_EQ(expected, Build(opt, false)); });
  a.join(); b.join();
  for (bool writer : {false, true}) {
    opt.sstable_pipeline_writer = writer;
    Build(opt, false, true);
    MemoryFile file;
    TableBuilder builder(opt, &file);
    for (int i=0; i<100; ++i) {
      char key[32]; std::snprintf(key, sizeof(key), "%016d", i);
      builder.Add(key, std::string(1000, 'x'));
    }
    builder.Abandon();
  }
  opt.sstable_shared_pool->Stop();
  opt.sstable_shared_pool->Stop();
}

TEST(BlockBackendTest, LauncherFailure) {
  pipeline_fail_thread_after.store(0);
  { PipelinePool pool(2); EXPECT_FALSE(pool.valid()); }
  pipeline_fail_thread_after.store(-1);
}

// PP_final: the host is independent of a producer's active OpenMP region.
TEST(BlockBackendTest, PoolFromParallelProducer) {
#if LEVELDB_BLOCK_OPENMP
  std::atomic<int> completed{0};
#pragma omp parallel num_threads(2)
  {
    PipelinePool pool(2, true);
    EXPECT_TRUE(pool.valid());
    if (pool.valid()) {
      auto batch = std::make_shared<PipelineBatch>();
      auto block = std::make_shared<PipelineBlock>();
      block->raw = std::string(4096, 'x');
      block->type = kSnappyCompression;
      batch->blocks.push_back(block);
      pool.Submit(batch);
      pool.Wait(batch);
      EXPECT_FALSE(block->encoded.empty());
      EXPECT_NE(std::string::npos, pool.StatsJson().find("\"actual_team_size\":2"));
      std::fprintf(stderr, "STEP14_POOL %s\n", pool.StatsJson(false).c_str());
      ++completed;
    }
  }
  EXPECT_EQ(2, completed.load());
#else
  GTEST_SKIP();
#endif
}

TEST(BlockBackendTest, LimitedTeamRejectsBeforeSubmit) {
#if LEVELDB_BLOCK_OPENMP
  if (!std::getenv("STEP14_LIMIT_TEST")) GTEST_SKIP();
  PipelinePool pool(2, true);
  EXPECT_FALSE(pool.valid());
  Options options; options.sstable_pipeline_workers = 2;
  MemoryFile file;
  TableBuilder builder(options, &file);
  EXPECT_FALSE(builder.status().ok());
  builder.Abandon();
  EXPECT_TRUE(file.bytes.empty());
#else
  GTEST_SKIP();
#endif
}
}  // namespace
}  // namespace leveldb
