// Copyright (c) 2026 Parallel-LevelDB contributors. BSD license.
#ifndef LEVELDB_SSTABLE_PIPELINE_H_
#define LEVELDB_SSTABLE_PIPELINE_H_
#include <pthread.h>
#include <time.h>
#include <atomic>
#include <cerrno>
#include <deque>
#include <functional>
#include <memory>
#include <sstream>
#include <string>
#include <vector>
// PP_final: the asynchronous host owns one persistent OpenMP compression team.
#if LEVELDB_BLOCK_OPENMP
#include <omp.h>
#endif
#include "leveldb/options.h"
#include "leveldb/status.h"
#include "port/port.h"
#include "table/format.h"
#include "util/crc32c.h"
namespace leveldb {
inline uint64_t PipelineClock(clockid_t clock = CLOCK_MONOTONIC) {
  timespec ts; clock_gettime(clock, &ts);
  return uint64_t(ts.tv_sec) * 1000000000ULL + ts.tv_nsec;
}
// Deterministic native-test hook. Disabled in ordinary experiments.
inline std::atomic<uint64_t> pipeline_pool_sequence{0};
inline std::atomic<int> pipeline_fail_thread_after{-1};
inline int PipelineCreate(pthread_t* t, void* (*entry)(void*), void* arg) {
  int n = pipeline_fail_thread_after.load();
  while (n >= 0) {
    if (!n) return EAGAIN;
    if (pipeline_fail_thread_after.compare_exchange_weak(n, n - 1)) break;
  }
  return pthread_create(t, nullptr, entry, arg);
}
// Diagnostic spans are inclusive; overlapping parent/child spans are not summed.
class PipelineSpan {
 public:
  PipelineSpan(std::vector<std::string>* events, const char* kind)
      : events_(events), kind_(kind), begin_(events ? PipelineClock() : 0) {}
  ~PipelineSpan() {
    if (!events_) return;
    std::ostringstream event;
    event << "{\"kind\":\"" << kind_ << "\",\"start_ns\":" << begin_
          << ",\"end_ns\":" << PipelineClock() << ",\"thread\":" << pthread_self() << '}';
    events_->push_back(event.str());
  }
 private:
  std::vector<std::string>* events_;
  const char* kind_;
  uint64_t begin_;
};

struct PipelineBlock {
  std::string raw, encoded, first_key, last_key;
  std::vector<std::string> keys;
  CompressionType type;
  int zstd_level = 1;
  uint64_t upper = 0;
  uint32_t crc = 0;
};
struct PipelineBatch {
  std::vector<std::shared_ptr<PipelineBlock>> blocks;
  bool done = false;  // Pool mutex publishes all encoded bytes.
};
class PipelinePool {
 public:
  explicit PipelinePool(int workers, bool diagnostics = false)
      : capacity_(2 * workers), diagnostics_(diagnostics) {
    const uint64_t start = diagnostics_ ? PipelineClock() : 0;
    created_ns_ = start;
    if (workers < 1 || workers > 64) { valid_ = false; return; }
    // PP_final: a host thread keeps the region alive while the producer returns
    // to Add/Submit. No per-batch fork/join, drain, or nested producer region.
#if LEVELDB_BLOCK_OPENMP
    requested_workers_ = workers;
    pthread_t host;
    if (PipelineCreate(&host, TeamEntry, this)) {
      valid_ = false;
    } else {
      threads_.push_back(host);
      pthread_mutex_lock(&mutex_);
      while (!team_ready_) pthread_cond_wait(&complete_, &mutex_);
      pthread_mutex_unlock(&mutex_);
    }
#else
    for (int i = 0; i < workers; ++i) {
      pthread_t thread;
      if (PipelineCreate(&thread, Entry, this)) { valid_ = false; break; }
      threads_.push_back(thread);
    }
#endif
    create_ns_ = diagnostics_ ? PipelineClock() - start : 0;
    if (!valid_) Stop();
  }
  ~PipelinePool() {
    Stop(); pthread_cond_destroy(&work_); pthread_cond_destroy(&complete_);
    pthread_mutex_destroy(&mutex_);
  }
  bool valid() const { return valid_; }
  void Submit(const std::shared_ptr<PipelineBatch>& batch) {
    pthread_mutex_lock(&mutex_);
    while (inflight_ >= capacity_ && !stop_) pthread_cond_wait(&complete_, &mutex_);
    // Stop is called only after all builders have finished/abandoned.
    assert(!stop_ && valid_);
    ++inflight_; work_queue_.push_back(batch);
    pthread_cond_signal(&work_); pthread_mutex_unlock(&mutex_);
  }
  void Wait(const std::shared_ptr<PipelineBatch>& batch) {
    pthread_mutex_lock(&mutex_);
    while (!batch->done) pthread_cond_wait(&complete_, &mutex_);
    pthread_mutex_unlock(&mutex_);
  }
  bool Done(const std::shared_ptr<PipelineBatch>& batch) {
    pthread_mutex_lock(&mutex_); bool done = batch->done;
    pthread_mutex_unlock(&mutex_); return done;
  }
  void Stop() {
    pthread_mutex_lock(&mutex_); stop_ = true;
    pthread_cond_broadcast(&work_); pthread_cond_broadcast(&complete_);
    pthread_mutex_unlock(&mutex_);
    for (pthread_t t : threads_) pthread_join(t, nullptr);
    threads_.clear();
    stopped_ns_ = diagnostics_ ? PipelineClock() : 0;
  }
  std::string StatsJson(bool include_events = true) {
    pthread_mutex_lock(&mutex_);
    std::ostringstream out; out << "{\"pool_id\":" << id_
      << ",\"workers\":" << capacity_/2 << ",\"start_ns\":" << created_ns_
      // PP_final: requested team and admitted lanes are distinct evidence.
#if LEVELDB_BLOCK_OPENMP
      << ",\"backend\":\"OPENMP\",\"actual_team_size\":" << actual_workers_
      << ",\"host_threads\":1"
#else
      << ",\"backend\":\"PTHREAD\""
#endif
      << ",\"snapshot_ns\":" << (stopped_ns_ ? stopped_ns_ : PipelineClock())
      << ",\"create_ns\":" << create_ns_ << ",\"busy_ns\":" << busy_ns_
      << ",\"empty_wait_ns\":" << wait_ns_ << ",\"cpu_ns\":" << cpu_ns_
      << ",\"batches\":" << batches_ << ",\"events\":[";
    for (size_t i = 0; include_events && i < events_.size(); ++i) { if (i) out << ','; out << events_[i]; }
    out << "]}"; pthread_mutex_unlock(&mutex_); return out.str();
  }
 private:
  // PP_final: admission precedes all queue consumption. A reduced team rejects
  // pool construction, and the ordinary TableBuilder error path owns cleanup.
#if LEVELDB_BLOCK_OPENMP
  static void* TeamEntry(void* p) {
    auto* pool = static_cast<PipelinePool*>(p);
    bool admitted = false;
#pragma omp parallel num_threads(pool->requested_workers_) shared(admitted)
    {
#pragma omp master
      {
        pool->actual_workers_ = omp_get_num_threads();
        admitted = pool->actual_workers_ == pool->requested_workers_;
      }
#pragma omp barrier
#pragma omp master
      {
        pthread_mutex_lock(&pool->mutex_);
        pool->valid_ = admitted;
        pool->team_ready_ = true;
        pthread_cond_broadcast(&pool->complete_);
        pthread_mutex_unlock(&pool->mutex_);
      }
      if (admitted) pool->Run();
    }
    return nullptr;
  }
  int requested_workers_ = 0, actual_workers_ = 0;
  bool team_ready_ = false;
#endif
  static void* Entry(void* p) { static_cast<PipelinePool*>(p)->Run(); return nullptr; }
  void Run() {
    for (;;) {
      pthread_mutex_lock(&mutex_);
      const bool waited = work_queue_.empty() && !stop_;
      uint64_t wait_start = diagnostics_ && waited ? PipelineClock() : 0;
      while (work_queue_.empty() && !stop_) pthread_cond_wait(&work_, &mutex_);
      if (diagnostics_ && waited) wait_ns_ += PipelineClock() - wait_start;
      if (work_queue_.empty() && stop_) { pthread_mutex_unlock(&mutex_); return; }
      auto batch = work_queue_.front(); work_queue_.pop_front();
      pthread_mutex_unlock(&mutex_);
      uint64_t begin = diagnostics_ ? PipelineClock() : 0;
      uint64_t cpu = diagnostics_ ? PipelineClock(CLOCK_THREAD_CPUTIME_ID) : 0;
      for (auto& block : batch->blocks) {
        bool compressed = false;
        if (block->type == kSnappyCompression)
          compressed = port::Snappy_Compress(block->raw.data(), block->raw.size(), &block->encoded);
        else if (block->type == kZstdCompression)
          compressed = port::Zstd_Compress(block->zstd_level, block->raw.data(), block->raw.size(), &block->encoded);
        if (!compressed || block->encoded.size() >= block->raw.size() - block->raw.size() / 8u) {
          block->encoded.swap(block->raw); block->type = kNoCompression;
        }
        char type = static_cast<char>(block->type);
        block->crc = crc32c::Extend(crc32c::Value(block->encoded.data(), block->encoded.size()), &type, 1);
      }
      pthread_mutex_lock(&mutex_);
      if (diagnostics_) {
        const uint64_t end = PipelineClock(); busy_ns_ += end - begin;
        cpu_ns_ += PipelineClock(CLOCK_THREAD_CPUTIME_ID) - cpu;
        std::ostringstream event; event << '[' << begin << ',' << end << ',' << pthread_self() << ',' << batch->blocks.size() << ']';
        events_.push_back(event.str()); ++batches_;
      }
      batch->done = true; --inflight_;
      pthread_cond_broadcast(&complete_); pthread_mutex_unlock(&mutex_);
    }
  }
  pthread_mutex_t mutex_ = PTHREAD_MUTEX_INITIALIZER;
  pthread_cond_t work_ = PTHREAD_COND_INITIALIZER, complete_ = PTHREAD_COND_INITIALIZER;
  std::vector<pthread_t> threads_;
  std::deque<std::shared_ptr<PipelineBatch>> work_queue_;
  size_t inflight_ = 0, capacity_;
  bool stop_ = false, valid_ = true, diagnostics_;
  const uint64_t id_ = ++pipeline_pool_sequence;
  uint64_t busy_ns_ = 0, wait_ns_ = 0, cpu_ns_ = 0, batches_ = 0, create_ns_ = 0, created_ns_ = 0, stopped_ns_ = 0;
  std::vector<std::string> events_;
};
struct PipelineOutput {
  Status status;
  uint64_t offset = 0, retired_upper = 0;
};
// Serial executor: callbacks exclusively own WritableFile/index/filter/output state.
// Snapshot publication also provides the memory barrier for status and offsets.
class PipelineWriter {
 public:
  explicit PipelineWriter(size_t capacity) : capacity_(capacity) {
    valid_ = PipelineCreate(&thread_, Entry, this) == 0;
    if (!valid_) snapshot_.status = Status::IOError("writer pthread_create failed");
  }
  ~PipelineWriter() {
    Stop(false); pthread_cond_destroy(&cv_); pthread_mutex_destroy(&mutex_);
  }
  bool valid() const { return valid_; }
  void Submit(std::function<PipelineOutput()> fn) {
    pthread_mutex_lock(&mutex_);
    while (pending_ >= capacity_) pthread_cond_wait(&cv_, &mutex_);
    queue_.push_back(std::move(fn)); ++pending_;
    pthread_cond_broadcast(&cv_); pthread_mutex_unlock(&mutex_);
  }
  PipelineOutput Snapshot() {
    pthread_mutex_lock(&mutex_); auto value = snapshot_;
    pthread_mutex_unlock(&mutex_); return value;
  }
  size_t Pending() {
    pthread_mutex_lock(&mutex_); size_t value = pending_;
    pthread_mutex_unlock(&mutex_); return value;
  }
  void Wait() {
    pthread_mutex_lock(&mutex_);
    while (pending_) pthread_cond_wait(&cv_, &mutex_);
    pthread_mutex_unlock(&mutex_);
  }
  void Stop(bool discard) {
    if (!valid_ || joined_) return;
    pthread_mutex_lock(&mutex_);
    if (discard) { pending_ -= queue_.size(); queue_.clear(); }
    stop_ = true; pthread_cond_broadcast(&cv_); pthread_mutex_unlock(&mutex_);
    pthread_join(thread_, nullptr); joined_ = true;
  }
 private:
  static void* Entry(void* p) { static_cast<PipelineWriter*>(p)->Run(); return nullptr; }
  void Run() {
    for (;;) {
      pthread_mutex_lock(&mutex_);
      while (queue_.empty() && !stop_) pthread_cond_wait(&cv_, &mutex_);
      if (queue_.empty() && stop_) { pthread_mutex_unlock(&mutex_); return; }
      auto fn = std::move(queue_.front()); queue_.pop_front();
      pthread_mutex_unlock(&mutex_); auto value = fn();
      pthread_mutex_lock(&mutex_); snapshot_ = value; --pending_;
      pthread_cond_broadcast(&cv_); pthread_mutex_unlock(&mutex_);
    }
  }
  pthread_mutex_t mutex_ = PTHREAD_MUTEX_INITIALIZER;
  pthread_cond_t cv_ = PTHREAD_COND_INITIALIZER;
  pthread_t thread_;
  bool valid_ = false, stop_ = false, joined_ = false;
  size_t pending_ = 0, capacity_;
  PipelineOutput snapshot_;
  std::deque<std::function<PipelineOutput()>> queue_;
};
}  // namespace leveldb
#endif
