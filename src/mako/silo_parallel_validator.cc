#include "silo_parallel_validator.h"

#include <cstdlib>

namespace mako {

SiloParallelValidator::SiloParallelValidator() = default;

SiloParallelValidator::~SiloParallelValidator() { Shutdown(); }

SiloParallelValidator& SiloParallelValidator::Instance() {
  static SiloParallelValidator instance;
  return instance;
}

void SiloParallelValidator::Start() { EnsureWorkersStarted(); }

void SiloParallelValidator::Shutdown() {
  {
    std::lock_guard<std::mutex> lk(init_mutex_);
    if (!workers_running_) {
      shutdown_.store(true);
      worker_contexts_.clear();
      return;
    }
    shutdown_.store(true);
  }

  for (auto& ctx : worker_contexts_) {
    if (!ctx)
      continue;
    ctx->cv.notify_all();
  }
  for (auto& thread : workers_) {
    if (thread.joinable())
      thread.join();
  }
  workers_.clear();
  worker_contexts_.clear();
  {
    std::lock_guard<std::mutex> lk(init_mutex_);
    workers_running_ = false;
  }
}

bool SiloParallelValidator::Submit(const std::shared_ptr<Task>& task) {
  if (!task) {
    return false;
  }
  EnsureWorkersStarted();
  auto entry = std::make_shared<Entry>();
  entry->task = task;

  const size_t worker_id = RouteTask(entry);
  auto& ctx = *worker_contexts_[worker_id];
  {
    std::unique_lock<std::mutex> lk(ctx.mutex);
    if (!ctx.has_first_enqueue) {
      ctx.first_enqueue_time = std::chrono::steady_clock::now();
      ctx.has_first_enqueue = true;
    }
    ctx.pending.push_back(entry);
  }
  ctx.cv.notify_one();

  std::unique_lock<std::mutex> entry_lock(entry->mutex);
  entry->cv.wait(entry_lock, [&entry]() { return entry->done; });
  if (entry->error) {
    if (task->ShouldThrow()) {
      std::rethrow_exception(entry->error);
    }
    return false;
  }
  return entry->committed;
}

void SiloParallelValidator::EnsureWorkersStarted() {
  std::lock_guard<std::mutex> lk(init_mutex_);
  if (workers_running_) {
    return;
  }

  shutdown_.store(false);
  batch_size_ = BatchSizeFromEnv();
  if (batch_size_ == 0) {
    batch_size_ = 1;
  }
  max_wait_us_ = MaxWaitFromEnv();
  num_workers_ = NumWorkersFromEnv();
  if (num_workers_ == 0) {
    num_workers_ = 1;
  }

  worker_contexts_.clear();
  worker_contexts_.reserve(num_workers_);
  for (size_t i = 0; i < num_workers_; ++i) {
    worker_contexts_.emplace_back(std::make_unique<WorkerContext>());
  }

  workers_.clear();
  workers_.reserve(num_workers_);
  for (size_t i = 0; i < num_workers_; ++i) {
    workers_.emplace_back([this, i]() { WorkerLoop(i); });
  }
  workers_running_ = true;
}

void SiloParallelValidator::WorkerLoop(size_t worker_id) {
  auto& ctx = *worker_contexts_[worker_id];
  std::vector<std::shared_ptr<Entry>> ready;
  ready.reserve(batch_size_);

  while (true) {
    {
      std::unique_lock<std::mutex> lk(ctx.mutex);
      ctx.cv.wait(lk, [&]() {
        return shutdown_.load(std::memory_order_relaxed) || !ctx.pending.empty();
      });

      if (shutdown_.load(std::memory_order_relaxed) && ctx.pending.empty()) {
        break;
      }

      if (ctx.pending.empty()) {
        continue;
      }

      bool flush_now = ctx.pending.size() >= batch_size_;
      bool timed_out = false;

      if (!flush_now) {
        if (max_wait_us_ == 0) {
          timed_out = true;
        } else {
          const auto deadline = ctx.first_enqueue_time +
              std::chrono::microseconds(max_wait_us_);
          const bool predicate = ctx.cv.wait_until(
              lk,
              deadline,
              [&]() {
                return shutdown_.load(std::memory_order_relaxed) ||
                       ctx.pending.size() >= batch_size_;
              });
          timed_out = !predicate;
        }
      }

      if (shutdown_.load(std::memory_order_relaxed) && ctx.pending.empty()) {
        break;
      }

      if (!(flush_now || timed_out ||
            shutdown_.load(std::memory_order_relaxed))) {
        continue;
      }

      ready.swap(ctx.pending);
      ctx.pending.clear();
      ctx.has_first_enqueue = false;
      ctx.first_enqueue_time = std::chrono::steady_clock::now();
    }

    if (!ready.empty()) {
      Flush(ready);
      ready.clear();
    }
  }

  if (!ready.empty()) {
    Flush(ready);
    ready.clear();
  }
}

void SiloParallelValidator::Flush(std::vector<std::shared_ptr<Entry>>& batch) {
  if (batch.empty()) {
    return;
  }

  // First pass: validate entire batch
  for (auto& entry : batch) {
    if (!entry || !entry->task) {
      continue;
    }
    bool committed = false;
    std::exception_ptr error;
    try {
      committed = entry->task->ValidatePhase();
      if (!committed && !error) {
        error = entry->task->GetException();
      }
    } catch (...) {
      error = std::current_exception();
      committed = false;
    }
    entry->committed = committed;
    if (error) {
      entry->error = error;
    }
  }

  // Second pass: apply or abort
  for (auto& entry : batch) {
    if (!entry || !entry->task) {
      continue;
    }
    try {
      if (entry->committed) {
        entry->task->ApplyPhase();
      } else {
        entry->task->AbortPhase();
      }
    } catch (...) {
      entry->error = entry->error ? entry->error : std::current_exception();
      entry->committed = false;
    }
    {
      std::lock_guard<std::mutex> lk(entry->mutex);
      entry->done = true;
    }
    entry->cv.notify_one();
  }
}

size_t SiloParallelValidator::BatchSizeFromEnv() const {
  const char* env = std::getenv("MAKO_PARALLEL_VALIDATION_BATCH_SIZE");
  if (!env) {
    return batch_size_;
  }
  char* end = nullptr;
  unsigned long long value = std::strtoull(env, &end, 10);
  if (end == env || value == 0) {
    return batch_size_;
  }
  return static_cast<size_t>(value);
}

size_t SiloParallelValidator::MaxWaitFromEnv() const {
  const char* env = std::getenv("MAKO_PARALLEL_VALIDATION_MAX_WAIT_US");
  if (!env) {
    return max_wait_us_;
  }
  char* end = nullptr;
  unsigned long long value = std::strtoull(env, &end, 10);
  if (end == env) {
    return max_wait_us_;
  }
  return static_cast<size_t>(value);
}

size_t SiloParallelValidator::NumWorkersFromEnv() const {
  const char* env = std::getenv("MAKO_PARALLEL_VALIDATION_THREADS");
  if (!env) {
    return num_workers_;
  }
  char* end = nullptr;
  unsigned long long value = std::strtoull(env, &end, 10);
  if (end == env || value == 0) {
    return num_workers_;
  }
  return static_cast<size_t>(value);
}

size_t SiloParallelValidator::RouteTask(
    const std::shared_ptr<Entry>& entry) const {
  if (num_workers_ == 0) {
    return 0;
  }
  const void* key = entry && entry->task
      ? static_cast<const void*>(entry->task.get())
      : static_cast<const void*>(entry.get());
  const size_t hash = std::hash<const void*>{}(key);
  return hash % num_workers_;
}

}  // namespace mako
