#pragma once

#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

constexpr size_t kPoolWorkers = 4;

struct Task {
    std::function<void(Task&)> fn;
    void* client = nullptr;
    std::vector<std::string> args;
    std::string reply;
};

class ThreadPool {
public:
    ThreadPool() = default;
    ~ThreadPool();

    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;

    bool init();
    bool submit(std::unique_ptr<Task> task);
    std::deque<std::unique_ptr<Task>> drain_done();
    void stop_workers();
    void shutdown();

    int event_fd() const { return event_fd_; }

private:
    void worker_loop();
    void notify_eventfd();

    std::vector<std::thread> workers_;
    std::mutex work_lock_;
    std::condition_variable work_cv_;
    std::deque<std::unique_ptr<Task>> work_q_;
    bool stop_ = false;

    std::mutex done_lock_;
    std::deque<std::unique_ptr<Task>> done_q_;
    int event_fd_ = -1;
};
