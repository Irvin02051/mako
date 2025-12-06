#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

namespace mako {

class SiloParallelValidator {
 public:
  class Task {
   public:
    virtual ~Task() = default;
    virtual bool ValidatePhase() = 0;
    virtual void ApplyPhase() = 0;
    virtual void AbortPhase() = 0;
    virtual bool ShouldThrow() const = 0;
    virtual std::exception_ptr GetException() const = 0;
  };

  static SiloParallelValidator& Instance();

  void Start();
  void Shutdown();

  bool Submit(const std::shared_ptr<Task>& task);

 private:
  struct Entry {
    std::shared_ptr<Task> task;
    bool committed{false};
    bool done{false};
    std::exception_ptr error;
    std::mutex mutex;
    std::condition_variable cv;
  };

  SiloParallelValidator();
  ~SiloParallelValidator();

  SiloParallelValidator(const SiloParallelValidator&) = delete;
  SiloParallelValidator& operator=(const SiloParallelValidator&) = delete;

  void EnsureWorkersStarted();
  void WorkerLoop(size_t worker_id);
  void Flush(std::vector<std::shared_ptr<Entry>>& batch);

  size_t BatchSizeFromEnv() const;
  size_t MaxWaitFromEnv() const;
  size_t NumWorkersFromEnv() const;
  size_t RouteTask(const std::shared_ptr<Entry>& entry) const;

  std::mutex init_mutex_;
  bool workers_running_{false};
  std::atomic<bool> shutdown_{false};
  size_t num_workers_{1};
  size_t batch_size_{16};
  size_t max_wait_us_{50};
  std::vector<std::thread> workers_;

  struct WorkerContext {
    std::mutex mutex;
    std::condition_variable cv;
    std::vector<std::shared_ptr<Entry>> pending;
    std::chrono::steady_clock::time_point first_enqueue_time{
        std::chrono::steady_clock::now()};
    bool has_first_enqueue{false};
  };

  std::vector<std::unique_ptr<WorkerContext>> worker_contexts_;
};

}  // namespace mako
