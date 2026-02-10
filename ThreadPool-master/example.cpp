#include <iostream>
#include <vector>
#include <chrono>
#include <thread>

#include "ThreadPool.h"

int main()
{
    ThreadPool pool(4);
    std::vector<std::future<int>> results;

    for (int i = 0; i < 4; ++i) {
        results.emplace_back(
            pool.enqueue(ThreadPool::Priority::LOW, [i] {
                std::this_thread::sleep_for(std::chrono::milliseconds(800));
                return i * i;
            })
        );
    }

    for (int i = 4; i < 8; ++i) {
        results.emplace_back(
            pool.enqueue(ThreadPool::Priority::HIGH, [i] {
                std::this_thread::sleep_for(std::chrono::milliseconds(300));
                return i * i;
            })
        );
    }

    for (auto& r : results) {
        std::cout << "Result: " << r.get() << "\n";
    }

    pool.shutdown();c
    std::cout << "ThreadPool shutdown completed.\n";
    return 0;
}
