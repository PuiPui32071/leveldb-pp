// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
//
// Pthreads user-key range compaction. The per-key retention loop follows
// DBImpl::DoCompactionWork.
// Included inside namespace leveldb after CompactionState is defined.
// Parks range workers while the coordinator flushes imm_ (pause_on_flush only).
struct RangeFlushGate {
  std::mutex mu;
  std::condition_variable cv;
  std::atomic<bool> pause{false};
  int parked = 0;    // workers waiting at the loop-top checkpoint
  int finished = 0;  // workers that returned
};

struct DBImpl::RangeCompactionTask {
  RangeFlushGate* gate = nullptr;
  DBImpl* db;
  CompactionState* compact;
  Iterator* input;
  bool has_lower = false, has_upper = false;
  std::string lower, upper;
  std::atomic<bool> done{false};
  std::atomic<bool>* cancel;
  Status status;
  uint64_t entries = 0, kept = 0, dropped = 0, input_bytes = 0;
  uint64_t begin_micros = 0, end_micros = 0, cpu_ns = 0;
};

static uint64_t RangeThreadCpuNs() {
  struct timespec time;
  clock_gettime(CLOCK_THREAD_CPUTIME_ID, &time);
  return uint64_t(time.tv_sec) * 1000000000 + time.tv_nsec;
}

void* DBImpl::RangeCompactionWorker(void* argument) {
  RangeCompactionTask* task = static_cast<RangeCompactionTask*>(argument);
  const uint64_t cpu_start = RangeThreadCpuNs();
  task->begin_micros = task->db->env_->NowMicros();
  task->status = task->db->RunCompactionRange(task);
  task->end_micros = task->db->env_->NowMicros();
  task->cpu_ns = RangeThreadCpuNs() - cpu_start;
  if (!task->status.ok()) task->cancel->store(true, std::memory_order_release);
  task->done.store(true, std::memory_order_release);
  if (task->gate != nullptr) {
    std::lock_guard<std::mutex> lock(task->gate->mu);
    ++task->gate->finished;
    task->gate->cv.notify_all();
  }
  return nullptr;
}

Status DBImpl::RunCompactionRange(RangeCompactionTask* task) {
  CompactionState* compact = task->compact;
  Iterator* input = task->input;
  if (task->has_lower) {
    // Maximum sequence/type sorts before EVERY real version of this user key.
    InternalKey start(task->lower, kMaxSequenceNumber, kValueTypeForSeek);
    input->Seek(start.Encode());
  } else {
    input->SeekToFirst();
  }
  Status status;
  ParsedInternalKey ikey;
  std::string current_user_key;
  bool has_current_user_key = false;
  SequenceNumber last_sequence_for_key = kMaxSequenceNumber;
  while (input->Valid() && !shutting_down_.load(std::memory_order_acquire) &&
         !task->cancel->load(std::memory_order_acquire)) {
    RangeFlushGate* gate = task->gate;
    if (gate != nullptr && gate->pause.load(std::memory_order_acquire)) {
      std::unique_lock<std::mutex> lock(gate->mu);
      ++gate->parked;
      gate->cv.notify_all();
      gate->cv.wait(lock, [gate] { return !gate->pause.load(std::memory_order_acquire); });
      --gate->parked;
      continue;  // Re-check shutdown/cancel before consuming the next key.
    }
    Slice key = input->key();
    if (key.size() < 8) { status = Status::Corruption("short internal key in range compaction"); break; }
    // Exclusive upper bound uses USER comparator: no version can cross workers.
    if (task->has_upper &&
        user_comparator()->Compare(ExtractUserKey(key), task->upper) >= 0) break;
    ++task->entries;
    task->input_bytes += key.size() + input->value().size();
    if (compact->compaction->ShouldStopBefore(key) && compact->builder != nullptr) {
      status = FinishCompactionOutputFile(compact, input);
      if (!status.ok()) break;
    }
    bool drop = false;
    if (!ParseInternalKey(key, &ikey)) {
      current_user_key.clear(); has_current_user_key = false;
      last_sequence_for_key = kMaxSequenceNumber;
    } else {
      if (!has_current_user_key ||
          user_comparator()->Compare(ikey.user_key, current_user_key) != 0) {
        current_user_key.assign(ikey.user_key.data(), ikey.user_key.size());
        has_current_user_key = true;
        last_sequence_for_key = kMaxSequenceNumber;
      }
      if (last_sequence_for_key <= compact->smallest_snapshot) {
        drop = true;
      } else if (ikey.type == kTypeDeletion &&
                 ikey.sequence <= compact->smallest_snapshot &&
                 compact->compaction->IsBaseLevelForKey(ikey.user_key)) {
        drop = true;
      }
      last_sequence_for_key = ikey.sequence;
    }
    if (!drop) {
      ++task->kept;
      if (compact->builder == nullptr) {
        status = OpenCompactionOutputFile(compact);
        if (!status.ok()) break;
      }
      if (compact->builder->NumEntries() == 0)
        compact->current_output()->smallest.DecodeFrom(key);
      compact->current_output()->largest.DecodeFrom(key);
      compact->builder->Add(key, input->value());
      if (compact->builder->ReachedTargetFileSize(compact->compaction->MaxOutputFileSize())) {
        status = FinishCompactionOutputFile(compact, input);
        if (!status.ok()) break;
      }
    } else {
      ++task->dropped;
    }
    input->Next();
  }
  if (status.ok() && shutting_down_.load(std::memory_order_acquire))
    status = Status::IOError("Deleting DB during range compaction");
  if (status.ok() && task->cancel->load(std::memory_order_acquire))
    status = Status::IOError("Another compaction range failed");
  if (status.ok() && compact->builder != nullptr)
    status = FinishCompactionOutputFile(compact, input);
  if (status.ok()) status = input->status();
  return status;
}

Status DBImpl::DoKeyRangeCompaction(CompactionState* compact) {
  mutex_.AssertHeld();
  const uint64_t start = env_->NowMicros();
  if (snapshots_.empty()) compact->smallest_snapshot = versions_->LastSequence();
  else compact->smallest_snapshot = snapshots_.oldest()->sequence_number();
  Compaction* original = compact->compaction;
  std::unique_ptr<RangeFlushGate> gate;
  if (options_.key_range_pause_on_flush) gate.reset(new RangeFlushGate);
  // Metadata and Version lifetime remain pinned until install/cleanup. Read SST
  // index blocks without holding the DB mutex; no data-block pre-scan is needed.
  mutex_.Unlock();
  std::vector<std::pair<std::string, uint64_t>> anchors;
  Status status;
  if (options_.key_range_workers > 1) {
    for (int which = 0; which < 2 && status.ok(); ++which) {
      for (int i = 0; i < original->num_input_files(which) && status.ok(); ++i) {
        FileMetaData* file = original->input(which, i);
        Table* table = nullptr;
        ReadOptions read; read.verify_checksums = options_.paranoid_checks; read.fill_cache = false;
        Iterator* hold = table_cache_->NewIterator(read, file->number, file->file_size, &table);
        status = hold->status();
        if (status.ok() && table != nullptr) status = table->CollectRangeAnchors(&anchors);
        delete hold;
      }
    }
  }
  // Corrupt/unknown internal index keys must not become unsafe boundaries.
  std::vector<std::pair<std::string, uint64_t>> user_anchors;
  uint64_t total_weight = 0;
  for (const auto& anchor : anchors) {
    ParsedInternalKey parsed;
    if (!ParseInternalKey(anchor.first, &parsed)) {
      status = Status::Corruption("invalid internal index key"); break;
    }
    user_anchors.push_back(std::make_pair(parsed.user_key.ToString(), anchor.second));
    total_weight += anchor.second;
  }
  std::sort(user_anchors.begin(), user_anchors.end(), [this](
      const std::pair<std::string, uint64_t>& a,
      const std::pair<std::string, uint64_t>& b) {
    return user_comparator()->Compare(a.first, b.first) < 0;
  });
  std::vector<std::string> bounds;
  uint64_t sum = 0;
  const uint64_t target = std::max<uint64_t>(
      total_weight / options_.key_range_workers, original->MaxOutputFileSize());
  for (size_t i = 0; i < user_anchors.size();) {
    size_t next = i + 1;
    uint64_t weight = user_anchors[i].second;
    while (next < user_anchors.size() &&
           user_comparator()->Compare(user_anchors[i].first, user_anchors[next].first) == 0) {
      weight += user_anchors[next++].second;
    }
    sum += weight;
    // Do not emit final anchor (could be larger than every real input key).
    if (next < user_anchors.size() && sum >= target &&
        bounds.size() + 1 < static_cast<size_t>(options_.key_range_workers)) {
      bounds.push_back(user_anchors[i].first);
      sum = 0;
    }
    i = next;
  }
  const uint64_t partition_end = env_->NowMicros();
  mutex_.Lock();
  if (!status.ok()) { RecordBackgroundError(status); return status; }
  std::atomic<bool> cancel{false};
  std::vector<std::unique_ptr<RangeCompactionTask>> tasks;
  for (size_t i = 0; i <= bounds.size(); ++i) {
    std::unique_ptr<RangeCompactionTask> task(new RangeCompactionTask);
    task->db = this; task->cancel = &cancel;
    task->compact = new CompactionState(original->CloneForRange());
    task->compact->smallest_snapshot = compact->smallest_snapshot;
    task->gate = gate.get();
    task->input = versions_->MakeInputIterator(task->compact->compaction);
    if (i > 0) { task->has_lower = true; task->lower = bounds[i - 1]; }
    if (i < bounds.size()) { task->has_upper = true; task->upper = bounds[i]; }
    tasks.push_back(std::move(task));
  }
  mutex_.Unlock();
  const uint64_t work_start = env_->NowMicros();
  uint64_t imm_micros = 0, pause_wait_micros = 0;
  std::vector<pthread_t> threads(tasks.size());
  size_t launched = 0;
  for (; launched < tasks.size(); ++launched) {
    int error = pthread_create(&threads[launched], nullptr, &DBImpl::RangeCompactionWorker,
                               tasks[launched].get());
    if (error != 0) {
      status = Status::IOError("pthread_create", std::to_string(error));
      cancel.store(true, std::memory_order_release); break;
    }
  }
  const uint64_t create_end = env_->NowMicros();
  // Only this coordinator may flush imm_. CompactMemTable temporarily unlocks
  // mutex_, so allowing multiple workers to call it would race/double-flush.
  // With decouple_flush the dedicated flush thread owns imm_, so the
  // coordinator must not flush it as well (same as DoCompactionWork's
  // allow_imm_preemption).
  const bool allow_imm_preemption = !flush_decoupled();
  while (true) {
    bool finished = true;
    for (size_t i = 0; i < launched; ++i)
      if (!tasks[i]->done.load(std::memory_order_acquire)) { finished = false; break; }
    if (finished) break;
    if (allow_imm_preemption && has_imm_.load(std::memory_order_relaxed)) {
      uint64_t imm_start = env_->NowMicros();
      if (gate) {
        std::unique_lock<std::mutex> lock(gate->mu);
        gate->pause.store(true, std::memory_order_release);
        gate->cv.wait(lock, [&] { return gate->parked + gate->finished == static_cast<int>(launched); });
        pause_wait_micros += env_->NowMicros() - imm_start;
      }
      mutex_.Lock();
      if (imm_ != nullptr && bg_error_.ok()) {
        CompactMemTable();
        background_work_finished_signal_.SignalAll();
      }
      if (!bg_error_.ok()) cancel.store(true, std::memory_order_release);
      mutex_.Unlock();
      if (gate) {
        std::lock_guard<std::mutex> lock(gate->mu);
        gate->pause.store(false, std::memory_order_release);
        gate->cv.notify_all();
      }
      imm_micros += env_->NowMicros() - imm_start;
    } else {
      env_->SleepForMicroseconds(1000);
    }
  }
  const uint64_t join_start = env_->NowMicros();
  for (size_t i = 0; i < launched; ++i) pthread_join(threads[i], nullptr);
  for (size_t i = 0; i < launched; ++i)
    if (!tasks[i]->status.ok() && status.ok()) status = tasks[i]->status;
  const uint64_t work_end = env_->NowMicros();
  mutex_.Lock();
  if (status.ok() && !bg_error_.ok()) status = bg_error_;
  if (status.ok() && shutting_down_.load(std::memory_order_acquire))
    status = Status::IOError("Deleting DB during range compaction");
  // Sort and validate ranges before ONE manifest transaction. File numbers are
  // allocated under mutex; workers never mutate the original VersionEdit.
  if (status.ok()) for (auto& task : tasks) {
    compact->outputs.insert(compact->outputs.end(), task->compact->outputs.begin(), task->compact->outputs.end());
    compact->total_bytes += task->compact->total_bytes;
  }
  if (status.ok()) std::sort(compact->outputs.begin(), compact->outputs.end(), [this](
      const CompactionState::Output& a, const CompactionState::Output& b) {
    return internal_comparator_.Compare(a.smallest.Encode(), b.smallest.Encode()) < 0;
  });
  if (status.ok()) {
    for (size_t i = 1; i < compact->outputs.size(); ++i) {
      if (internal_comparator_.Compare(compact->outputs[i-1].largest.Encode(),
                                        compact->outputs[i].smallest.Encode()) >= 0) {
        status = Status::Corruption("overlapping range outputs"); break;
      }
    }
  }
  const uint64_t install_start = env_->NowMicros();
  if (status.ok()) status = InstallCompactionResults(compact);
  const uint64_t install_end = env_->NowMicros();
  if (!status.ok()) RecordBackgroundError(status);
  CompactionStats stats;
  // Workers keep running during coordinator flush: these intervals overlap.
  stats.micros = env_->NowMicros() - start;
  // Without overlap, exclude flush time exactly as stock DoCompactionWork does.
  if (gate) stats.micros -= imm_micros - pause_wait_micros;
  for (int which = 0; which < 2; ++which)
    for (int i = 0; i < original->num_input_files(which); ++i)
      stats.bytes_read += original->input(which, i)->file_size;
  stats.bytes_written = compact->total_bytes;
  stats_[original->level() + 1].Add(stats);
  // One bounded record per task, including failures. It is diagnostic overhead
  // in every experimental variant, not a sampled CPU profile.
  std::ostringstream log;
  log << "KEY_RANGE {\"level\":" << original->level()
      << ",\"requested\":" << options_.key_range_workers
      << ",\"actual\":" << tasks.size() << ",\"input_file_bytes\":" << stats.bytes_read
      << ",\"partition_us\":" << partition_end-start
      << ",\"create_us\":" << create_end-work_start
      << ",\"join_us\":" << work_end-join_start
      << ",\"work_us\":" << work_end-work_start
      << ",\"install_us\":" << install_end-install_start
      << ",\"imm_us\":" << imm_micros;
  if (gate) log << ",\"pause_on_flush\":true,\"pause_wait_us\":" << pause_wait_micros;
  log << ",\"ok\":" << (status.ok()?"true":"false")
      << ",\"workers\":[";
  for (size_t i = 0; i < tasks.size(); ++i) {
    auto& t = tasks[i];
    if (i) log << ',';
    log << "{\"id\":" << i << ",\"entries\":" << t->entries
        << ",\"kept\":" << t->kept << ",\"dropped\":" << t->dropped
        << ",\"input_bytes\":" << t->input_bytes
        << ",\"begin_us\":" << t->begin_micros << ",\"end_us\":" << t->end_micros
        << ",\"cpu_ns\":" << t->cpu_ns << '}';
  }
  log << "]}";
  Log(options_.info_log, "%s", log.str().c_str());
  for (auto& task : tasks) {
    delete task->input;
    Compaction* clone = task->compact->compaction;
    CleanupCompaction(task->compact);
    delete clone;  // Version::Unref under the DB mutex.
  }
  return status;
}
