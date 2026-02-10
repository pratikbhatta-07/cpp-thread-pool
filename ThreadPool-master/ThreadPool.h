#ifndef THREAD_POOL_H
#define THREAD_POOL_H

#include <vector>
#include <queue>
#include <memory>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <future>
#include <functional>
#include <stdexcept>
#include <iostream>
#include <chrono>
#include <atomic>
#include <type_traits>

class ThreadPool {
public:
    enum class Priority {
        HIGH = 0,
        NORMAL = 1,
        LOW = 2
    };

    explicit ThreadPool(size_t threads);

    template<class F, class... Args>
    auto enqueue(F&& f, Args&&... args)
        -> std::future<std::invoke_result_t<F, Args...>>;

    template<class F, class... Args>
    auto enqueue(Priority p, F&& f, Args&&... args)
        -> std::future<std::invoke_result_t<F, Args...>>;

    void shutdown();
    void shutdownNow();

    ~ThreadPool();

private:
    struct TaskItem {
        Priority priority;
        uint64_t id;
        std::function<void()> func;

        bool operator<(const TaskItem& other) const {
            if (priority != other.priority)
                return static_cast<int>(priority) > static_cast<int>(other.priority);
            return id > other.id;
        }
    };

    void workerLoop(size_t workerIndex);

private:
    std::vector<std::thread> workers;
    std::priority_queue<TaskItem> tasks;

    std::mutex queue_mutex;
    std::condition_variable condition;

    std::atomic<bool> stopAccepting;
    std::atomic<bool> stopWorkers;

    std::atomic<uint64_t> taskCounter;
};

inline ThreadPool::ThreadPool(size_t threads)
    : stopAccepting(false),
      stopWorkers(false),
      taskCounter(0)
{
    if (threads == 0)
        throw std::invalid_argument("ThreadPool threads must be > 0");

    for (size_t i = 0; i < threads; ++i) {
        workers.emplace_back([this, i]() { this->workerLoop(i); });
    }
}

inline void ThreadPool::workerLoop(size_t workerIndex)
{
    for (;;) {
        TaskItem task;

        {
            std::unique_lock<std::mutex> lock(queue_mutex);

            condition.wait(lock, [this] {
                return stopWorkers.load() || !tasks.empty();
            });

            if (stopWorkers.load())
                return;

            if (!tasks.empty()) {
                task = std::move(const_cast<TaskItem&>(tasks.top()));
                tasks.pop();
            } else {
                continue;
            }
        }

        task.func();
    }
}

template<class F, class... Args>
auto ThreadPool::enqueue(F&& f, Args&&... args)
    -> std::future<std::invoke_result_t<F, Args...>>
{
    return enqueue(Priority::NORMAL, std::forward<F>(f), std::forward<Args>(args)...);
}

template<class F, class... Args>
auto ThreadPool::enqueue(Priority p, F&& f, Args&&... args)
    -> std::future<std::invoke_result_t<F, Args...>>
{
    using return_type = std::invoke_result_t<F, Args...>;

    if (stopAccepting.load())
        throw std::runtime_error("enqueue on stopped ThreadPool");

    const uint64_t id = ++taskCounter;
    auto enqueueTime = std::chrono::steady_clock::now();

    auto boundFunc = std::bind(std::forward<F>(f), std::forward<Args>(args)...);

    auto packagedTask = std::make_shared<std::packaged_task<return_type()>>(
        [boundFunc, enqueueTime, id, p]() mutable -> return_type {

            auto startTime = std::chrono::steady_clock::now();

            std::cout << "[Task " << id << "] START | Priority="
                      << static_cast<int>(p) << "\n";

            if constexpr (std::is_void_v<return_type>) {
                boundFunc();
                auto endTime = std::chrono::steady_clock::now();

                auto waitMs = std::chrono::duration_cast<std::chrono::milliseconds>(startTime - enqueueTime).count();
                auto execMs = std::chrono::duration_cast<std::chrono::milliseconds>(endTime - startTime).count();

                std::cout << "[Task " << id << "] END   | Wait=" << waitMs
                          << "ms | Exec=" << execMs << "ms\n";

            } else {
                return_type result = boundFunc();
                auto endTime = std::chrono::steady_clock::now();

                auto waitMs = std::chrono::duration_cast<std::chrono::milliseconds>(startTime - enqueueTime).count();
                auto execMs = std::chrono::duration_cast<std::chrono::milliseconds>(endTime - startTime).count();

                std::cout << "[Task " << id << "] END   | Wait=" << waitMs
                          << "ms | Exec=" << execMs << "ms\n";

                return result;
            }
        }
    );

    std::future<return_type> res = packagedTask->get_future();

    {
        std::unique_lock<std::mutex> lock(queue_mutex);

        if (stopAccepting.load())
            throw std::runtime_error("enqueue on stopped ThreadPool");

        TaskItem item;
        item.priority = p;
        item.id = id;
        item.func = [packagedTask]() { (*packagedTask)(); };

        tasks.push(std::move(item));
    }

    condition.notify_one();
    return res;
}

inline void ThreadPool::shutdown()
{
    stopAccepting.store(true);

    while (true) {
        {
            std::unique_lock<std::mutex> lock(queue_mutex);
            if (tasks.empty())
                break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    stopWorkers.store(true);
    condition.notify_all();
}

inline void ThreadPool::shutdownNow()
{
    stopAccepting.store(true);

    {
        std::unique_lock<std::mutex> lock(queue_mutex);
        while (!tasks.empty())
            tasks.pop();
    }

    stopWorkers.store(true);
    condition.notify_all();
}

inline ThreadPool::~ThreadPool()
{
    shutdown();

    for (std::thread& worker : workers) {
        if (worker.joinable())
            worker.join();
    }
}

#endif
