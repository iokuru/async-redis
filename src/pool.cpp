#include "pool.hpp"

#include <cerrno>
#include <cstdint>
#include <sys/eventfd.h>
#include <unistd.h>
#include <utility>

ThreadPool::~ThreadPool() {
    shutdown();
}

bool ThreadPool::init() {
    event_fd_ = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (event_fd_ < 0) {
        return false;
    }

    workers_.reserve(kPoolWorkers);
    for (size_t i = 0; i < kPoolWorkers; i++) {
        workers_.emplace_back(&ThreadPool::worker_loop, this);
    }
    return true;
}

void ThreadPool::notify_eventfd() {
    uint64_t one = 1;
    for (;;) {
        ssize_t n = write(event_fd_, &one, sizeof(one));
        if (n < 0 && errno == EINTR) {
            continue;
        }
        break;
    }
}

void ThreadPool::worker_loop() {
    for (;;) {
        std::unique_ptr<Task> task;
        {
            std::unique_lock<std::mutex> lock(work_lock_);
            work_cv_.wait(lock, [this]() { return !work_q_.empty() || stop_; });
            if (work_q_.empty() && stop_) {
                return;
            }
            task = std::move(work_q_.front());
            work_q_.pop_front();
        }

        if (task && task->fn) {
            task->fn(*task);
        }

        {
            std::lock_guard<std::mutex> lock(done_lock_);
            done_q_.push_back(std::move(task));
        }
        notify_eventfd();
    }
}

bool ThreadPool::submit(std::unique_ptr<Task> task) {
    {
        std::lock_guard<std::mutex> lock(work_lock_);
        if (stop_) {
            return false;
        }
        work_q_.push_back(std::move(task));
    }
    work_cv_.notify_one();
    return true;
}

std::deque<std::unique_ptr<Task>> ThreadPool::drain_done() {
    std::deque<std::unique_ptr<Task>> drained;
    std::lock_guard<std::mutex> lock(done_lock_);
    drained.swap(done_q_);
    return drained;
}

void ThreadPool::shutdown() {
    {
        std::lock_guard<std::mutex> lock(work_lock_);
        if (stop_ && workers_.empty() && event_fd_ < 0) {
            return;
        }
        stop_ = true;
    }
    work_cv_.notify_all();

    for (auto& w : workers_) {
        if (w.joinable()) {
            w.join();
        }
    }
    workers_.clear();

    auto leftover = drain_done();
    leftover.clear();

    if (event_fd_ >= 0) {
        close(event_fd_);
        event_fd_ = -1;
    }
}
