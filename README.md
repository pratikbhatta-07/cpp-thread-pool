# C++ Thread Pool (Multithreaded Task Scheduler)

This project is a simple C++ thread pool implementation built to practice core multithreading and OS synchronization concepts.

It creates a fixed number of worker threads, accepts tasks from the main thread, and executes them concurrently using a shared task queue. Tasks return results using `std::future`.

I also added a few extra features like task priority, safe shutdown handling, and basic execution-time logging to make it closer to a real-world implementation.

---

## Features

- Fixed-size thread pool (worker threads created once)
- Task queue shared across threads
- Thread-safe task scheduling using:
  - `std::mutex`
  - `std::condition_variable`
- Returns results using `std::future`
- Priority based task scheduling:
  - HIGH
  - NORMAL
  - LOW
- Graceful shutdown (finish queued tasks)
- Force shutdown (drop pending tasks)
- Basic task timing logs (wait time + execution time)

---

## Why I built this

I built this project to strengthen my understanding of:
- Threads vs processes
- Race conditions and critical sections
- Mutex locks and condition variables
- Producer-consumer pattern
- Safe shutdown in multithreaded applications

This type of system is commonly used in real applications like servers, background job schedulers, and performance-critical software.

---

## Project Structure


---

## How it works (high level)

- The constructor starts N worker threads.
- Each worker thread continuously waits for tasks.
- When a task is enqueued:
  - it is pushed into a thread-safe queue
  - one waiting thread is notified
- The worker thread pops a task and executes it.
- The result is returned to the caller using `std::future`.

---

## Build and Run

### Compile (Linux / Mac / Windows using g++)

```bash
g++ -std=c++17 main.cpp -o app -pthread
./app
