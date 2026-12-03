// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "leveldb/table_builder.h"

#include <cassert>

#include "leveldb/comparator.h"
#include "leveldb/env.h"
#include "leveldb/filter_policy.h"
#include "leveldb/options.h"
#include "table/block_builder.h"
#include "table/filter_block.h"
#include "table/format.h"
#include "table/sstable_pipeline.h"
#include "util/coding.h"
#include "util/crc32c.h"

namespace leveldb {

struct TableBuilder::Rep {
  Rep(const Options& opt, WritableFile* f)
      : options(opt),
        index_block_options(opt),
        file(f),
        offset(0),
        data_block(&options),
        index_block(&index_block_options),
        num_entries(0),
        closed(false),
        filter_block(opt.filter_policy == nullptr
                         ? nullptr
                         : new FilterBlockBuilder(opt.filter_policy)),
        pending_index_entry(false) {
    index_block_options.block_restart_interval = 1;
    if (opt.sstable_pipeline_workers < 0 || opt.sstable_pipeline_workers > 16 ||
        opt.sstable_pipeline_batch_blocks < 1 || opt.sstable_pipeline_batch_blocks > 128) {
      status = Status::InvalidArgument("invalid SSTable pipeline configuration");
    } else if (opt.sstable_pipeline_workers > 0) {
      pool = opt.sstable_pipeline_shared ? opt.sstable_shared_pool :
          std::make_shared<PipelinePool>(opt.sstable_pipeline_workers, opt.sstable_pipeline_diagnostics);
      // PP_final: includes launcher failure and OpenMP team admission failure.
      if (!pool || !pool->valid()) status = Status::IOError("block worker pool startup failed");
      current_batch.reset(new PipelineBatch);
      if (status.ok() && opt.sstable_pipeline_writer) {
        writer.reset(new PipelineWriter(2 * opt.sstable_pipeline_workers));
        if (!writer->valid()) { status = Status::IOError("writer pthread_create failed"); writer.reset(); }
      }
    }
  }

  Options options;
  Options index_block_options;
  WritableFile* file;
  uint64_t offset;
  Status status;
  BlockBuilder data_block;
  BlockBuilder index_block;
  std::string last_key;
  int64_t num_entries;
  bool closed;  // Either Finish() or Abandon() has been called.
  FilterBlockBuilder* filter_block;

  // We do not emit the index entry for a block until we have seen the
  // first key for the next data block.  This allows us to use shorter
  // keys in the index block.  For example, consider a block boundary
  // between the keys "the quick brown fox" and "the who".  We can use
  // "the r" as the key for the index block entry since it is >= all
  // entries in the first block and < all entries in subsequent
  // blocks.
  //
  // Invariant: r->pending_index_entry is true only if data_block is empty.
  bool pending_index_entry;
  BlockHandle pending_handle;  // Handle to add to index block

  std::string compressed_output;
  std::shared_ptr<PipelinePool> pool;
  std::unique_ptr<PipelineWriter> writer;
  std::shared_ptr<PipelineBatch> current_batch;
  std::deque<std::shared_ptr<PipelineBatch>> batches;
  std::string first_key, output_last_key;
  uint64_t retired_upper = 0;
  std::vector<std::string> producer_events, writer_events;
  std::vector<std::string> block_keys;
  uint64_t pending_upper = 0;

  PipelineOutput Snapshot() {
    return writer ? writer->Snapshot() : PipelineOutput{status, offset, retired_upper};
  }
  void Dispatch(std::function<void()> fn) {
    if (writer) writer->Submit([this, fn] { fn(); return PipelineOutput{status, offset, retired_upper}; });
    else fn();
  }
  void Diagnostics() {
    if (!pool || !options.sstable_pipeline_diagnostics || !options.info_log) return;
    std::ostringstream out; out << "{\"pool\":" << pool->StatsJson(!options.sstable_pipeline_shared) << ",\"events\":[";
    bool comma = false;
    for (const auto* events : {&producer_events, &writer_events}) for (const auto& event : *events) {
      if (comma) out << ','; out << event; comma = true;
    }
    out << "]}"; Log(options.info_log, "PTHREAD_PIPELINE %s", out.str().c_str());
  }
  void AddIndex(const std::string& key, const BlockHandle& handle) {
    std::string encoding;
    handle.EncodeTo(&encoding);
    index_block.Add(key, encoding);
  }
};

TableBuilder::TableBuilder(const Options& options, WritableFile* file)
    : rep_(new Rep(options, file)) {
  if (rep_->filter_block != nullptr) {
    rep_->filter_block->StartBlock(0);
  }
}

TableBuilder::~TableBuilder() {
  assert(rep_->closed);  // Catch errors where caller forgot to call Finish()
  delete rep_->filter_block;
  delete rep_;
}

Status TableBuilder::ChangeOptions(const Options& options) {
  DrainPipeline();
  if (!status().ok()) return status();
  // Note: if more fields are added to Options, update
  // this function to catch changes that should not be allowed to
  // change in the middle of building a Table.
  if (options.comparator != rep_->options.comparator) {
    return Status::InvalidArgument("changing comparator while building table");
  }

  if (options.sstable_pipeline_workers != rep_->options.sstable_pipeline_workers ||
      options.sstable_pipeline_batch_blocks != rep_->options.sstable_pipeline_batch_blocks ||
      options.sstable_buffered_writes != rep_->options.sstable_buffered_writes ||
      options.filter_policy != rep_->options.filter_policy ||
      options.sstable_pipeline_writer != rep_->options.sstable_pipeline_writer ||
      options.sstable_pipeline_shared != rep_->options.sstable_pipeline_shared ||
      options.sstable_shared_pool != rep_->options.sstable_shared_pool ||
      options.sstable_pipeline_shared_workers != rep_->options.sstable_pipeline_shared_workers ||
      options.sstable_pipeline_diagnostics != rep_->options.sstable_pipeline_diagnostics) {
    return Status::InvalidArgument("changing pipeline or filter while building table");
  }

  // Note that any live BlockBuilders point to rep_->options and therefore
  // will automatically pick up the updated options.
  rep_->options = options;
  rep_->index_block_options = options;
  rep_->index_block_options.block_restart_interval = 1;
  return Status::OK();
}

void TableBuilder::Add(const Slice& key, const Slice& value) {
  Rep* r = rep_;
  PipelineSpan span(r->options.sstable_pipeline_diagnostics && r->num_entries % 64 == 0 ? &r->producer_events : nullptr, "produce_sample64");
  assert(!r->closed);
  if (!ok()) return;
  if (r->num_entries > 0) {
    assert(r->options.comparator->Compare(key, Slice(r->last_key)) > 0);
  }

  if (!r->pool && r->pending_index_entry) {
    assert(r->data_block.empty());
    r->options.comparator->FindShortestSeparator(&r->last_key, key);
    r->AddIndex(r->last_key, r->pending_handle);
    r->pending_index_entry = false;
  }
  if (r->data_block.empty()) r->first_key = key.ToString();
  if (r->filter_block != nullptr) {
    if (r->pool) r->block_keys.push_back(key.ToString());
    else r->filter_block->AddKey(key);
  }

  r->last_key.assign(key.data(), key.size());
  r->num_entries++;
  r->data_block.Add(key, value);

  const size_t estimated_block_size = r->data_block.CurrentSizeEstimate();
  if (estimated_block_size >= r->options.block_size) {
    FlushDataBlock();
  }
}

void TableBuilder::Flush() { FlushImpl(true); }

void TableBuilder::FlushImpl(bool explicit_flush) {
  Rep* r = rep_;
  assert(!r->closed);
  if (!ok()) return;
  bool had_data = !r->data_block.empty() || r->pending_upper != 0;
  FlushDataBlock();
  DrainPipeline();
  if (ok() && (explicit_flush || had_data) && (r->pool || r->options.sstable_buffered_writes)) {
    r->Dispatch([r] { if (r->status.ok()) r->status = r->file->Flush(); });
    if (r->writer) r->writer->Wait();
  }
}

void TableBuilder::FlushDataBlock() {
  Rep* r = rep_;
  assert(!r->closed);
  if (!ok() || r->data_block.empty()) return;
  if (r->pool) {
    auto job = std::make_shared<PipelineBlock>();
    job->raw = r->data_block.Finish().ToString();
    job->upper = job->raw.size() + kBlockTrailerSize;
    job->type = r->options.compression;
    job->zstd_level = r->options.zstd_compression_level;
    job->first_key = r->first_key; job->last_key = r->last_key;
    job->keys.swap(r->block_keys);
    r->data_block.Reset();
    r->pending_upper += job->upper;
    r->current_batch->blocks.push_back(job);
    if (r->current_batch->blocks.size() >= r->options.sstable_pipeline_batch_blocks)
      SubmitPipelineBatch();
    while (ok() && !r->batches.empty() && r->pool->Done(r->batches.front())) EmitPipelineBatch();
  } else {
    assert(!r->pending_index_entry);
    WriteBlock(&r->data_block, &r->pending_handle);
    if (ok()) {
      r->pending_index_entry = true;
      if (!r->options.sstable_buffered_writes) r->status = r->file->Flush();
    }
    if (r->filter_block != nullptr) r->filter_block->StartBlock(r->offset);
  }
}

void TableBuilder::SubmitPipelineBatch() {
  Rep* r = rep_;
  if (!r->pool || r->current_batch->blocks.empty() || !ok()) return;
  const size_t capacity = static_cast<size_t>(2 * r->options.sstable_pipeline_workers);
  while (ok() && r->batches.size() + (r->writer ? r->writer->Pending() : 0) >= capacity) {
    if (!r->batches.empty()) EmitPipelineBatch();
    else r->writer->Wait();
  }
  if (!ok()) return;
  {
    PipelineSpan span(r->options.sstable_pipeline_diagnostics ? &r->producer_events : nullptr, "submit_backpressure");
    r->pool->Submit(r->current_batch);
  }
  r->batches.push_back(r->current_batch);
  r->current_batch.reset(new PipelineBatch);
}

void TableBuilder::EmitPipelineBatch() {
  Rep* r = rep_;
  auto batch = r->batches.front(); r->batches.pop_front();
  r->Dispatch([r, batch] {
    PipelineSpan emit(r->options.sstable_pipeline_diagnostics ? &r->writer_events : nullptr, "emit");
    {
      PipelineSpan wait(r->options.sstable_pipeline_diagnostics ? &r->writer_events : nullptr, "wait_result");
      r->pool->Wait(batch);
    }
    for (const auto& job : batch->blocks) {
      if (!r->status.ok()) break;
      if (r->pending_index_entry) {
        r->options.comparator->FindShortestSeparator(&r->output_last_key, job->first_key);
        r->AddIndex(r->output_last_key, r->pending_handle);
      }
      if (r->filter_block)
        for (const auto& key : job->keys) r->filter_block->AddKey(key);
      r->pending_handle.set_offset(r->offset);
      r->pending_handle.set_size(job->encoded.size());
      PipelineSpan append(r->options.sstable_pipeline_diagnostics ? &r->writer_events : nullptr, "append_and_flush");
      r->status = r->file->Append(job->encoded);
      if (r->status.ok()) {
        char trailer[kBlockTrailerSize]; trailer[0] = static_cast<char>(job->type);
        EncodeFixed32(trailer + 1, crc32c::Mask(job->crc));
        r->status = r->file->Append(Slice(trailer, kBlockTrailerSize));
      }
      if (!r->status.ok()) break;
      r->offset += job->encoded.size() + kBlockTrailerSize;
      r->retired_upper += job->upper;
      r->output_last_key = job->last_key; r->pending_index_entry = true;
      if (!r->options.sstable_buffered_writes) r->status = r->file->Flush();
      if (r->filter_block) r->filter_block->StartBlock(r->offset);
    }
  });
}

void TableBuilder::DrainPipeline() {
  Rep* r = rep_;
  if (!r->pool) return;
  SubmitPipelineBatch();
  while (ok() && !r->batches.empty()) EmitPipelineBatch();
  if (r->writer) r->writer->Wait();
}

bool TableBuilder::ReachedTargetFileSize(uint64_t target) {
  Rep* r = rep_;
  auto snapshot = r->Snapshot();
  if (snapshot.offset >= target) return true;
  if (r->pending_upper - snapshot.retired_upper >= target - snapshot.offset) DrainPipeline();
  return r->Snapshot().offset >= target;
}

void TableBuilder::WriteBlock(BlockBuilder* block, BlockHandle* handle) {
  // File format contains a sequence of blocks where each block has:
  //    block_data: uint8[n]
  //    type: uint8
  //    crc: uint32
  Rep* r = rep_;
  assert(r->status.ok());
  Slice raw = block->Finish();

  Slice block_contents;
  CompressionType type = r->options.compression;
  // TODO(postrelease): Support more compression options: zlib?
  switch (type) {
    case kNoCompression:
      block_contents = raw;
      break;

    case kSnappyCompression: {
      std::string* compressed = &r->compressed_output;
      if (port::Snappy_Compress(raw.data(), raw.size(), compressed) &&
          compressed->size() < raw.size() - (raw.size() / 8u)) {
        block_contents = *compressed;
      } else {
        // Snappy not supported, or compressed less than 12.5%, so just
        // store uncompressed form
        block_contents = raw;
        type = kNoCompression;
      }
      break;
    }
    case kZstdCompression: {
      std::string* compressed = &r->compressed_output;
      if (port::Zstd_Compress(r->options.zstd_compression_level, raw.data(),
                              raw.size(), compressed) &&
          compressed->size() < raw.size() - (raw.size() / 8u)) {
        block_contents = *compressed;
      } else {
        // Zstd not supported, or compressed less than 12.5%, so just
        // store uncompressed form
        block_contents = raw;
        type = kNoCompression;
      }
      break;
    }
  }
  WriteRawBlock(block_contents, type, handle);
  r->compressed_output.clear();
  block->Reset();
}

void TableBuilder::WriteRawBlock(const Slice& block_contents,
                                 CompressionType type, BlockHandle* handle) {
  Rep* r = rep_;
  handle->set_offset(r->offset);
  handle->set_size(block_contents.size());
  r->status = r->file->Append(block_contents);
  if (r->status.ok()) {
    char trailer[kBlockTrailerSize];
    trailer[0] = type;
    uint32_t crc = crc32c::Value(block_contents.data(), block_contents.size());
    crc = crc32c::Extend(crc, trailer, 1);  // Extend crc to cover block type
    EncodeFixed32(trailer + 1, crc32c::Mask(crc));
    r->status = r->file->Append(Slice(trailer, kBlockTrailerSize));
    if (r->status.ok()) {
      r->offset += block_contents.size() + kBlockTrailerSize;
    }
  }
}

Status TableBuilder::status() const { return rep_->Snapshot().status; }

Status TableBuilder::Finish() {
  Rep* r = rep_;
  FlushImpl(false);
  assert(!r->closed);
  r->closed = true;

  r->Dispatch([this, r] {
  BlockHandle filter_block_handle, metaindex_block_handle, index_block_handle;

  // Write filter block
  if (r->status.ok() && r->filter_block != nullptr) {
    WriteRawBlock(r->filter_block->Finish(), kNoCompression,
                  &filter_block_handle);
  }

  // Write metaindex block
  if (r->status.ok()) {
    BlockBuilder meta_index_block(&r->options);
    if (r->filter_block != nullptr) {
      // Add mapping from "filter.Name" to location of filter data
      std::string key = "filter.";
      key.append(r->options.filter_policy->Name());
      std::string handle_encoding;
      filter_block_handle.EncodeTo(&handle_encoding);
      meta_index_block.Add(key, handle_encoding);
    }

    // TODO(postrelease): Add stats and other meta blocks
    WriteBlock(&meta_index_block, &metaindex_block_handle);
  }

  // Write index block
  if (r->status.ok()) {
    if (r->pending_index_entry) {
      r->options.comparator->FindShortSuccessor(&(r->pool ? r->output_last_key : r->last_key));
      std::string handle_encoding;
      r->pending_handle.EncodeTo(&handle_encoding);
      r->index_block.Add(r->pool ? r->output_last_key : r->last_key, Slice(handle_encoding));
      r->pending_index_entry = false;
    }
    WriteBlock(&r->index_block, &index_block_handle);
  }

  // Write footer
  if (r->status.ok()) {
    Footer footer;
    footer.set_metaindex_handle(metaindex_block_handle);
    footer.set_index_handle(index_block_handle);
    std::string footer_encoding;
    footer.EncodeTo(&footer_encoding);
    r->status = r->file->Append(footer_encoding);
    if (r->status.ok()) {
      r->offset += footer_encoding.size();
    }
  }
  if (r->status.ok() && r->options.sstable_buffered_writes) r->status = r->file->Flush();
  });
  if (r->writer) { r->writer->Wait(); r->writer->Stop(false); }
  if (r->pool && !r->options.sstable_pipeline_shared) r->pool->Stop();
  r->Diagnostics();
  return status();
}

void TableBuilder::Abandon() {
  Rep* r = rep_; assert(!r->closed); r->closed = true;
  if (r->writer) r->writer->Stop(true);
  // Even abandoned jobs must release their buffers before the DB/pool dies.
  if (r->pool) {
    for (const auto& batch : r->batches) r->pool->Wait(batch);
    if (!r->options.sstable_pipeline_shared) r->pool->Stop();
  }
}

uint64_t TableBuilder::NumEntries() const { return rep_->num_entries; }

uint64_t TableBuilder::FileSize() const { return rep_->Snapshot().offset; }

}  // namespace leveldb
