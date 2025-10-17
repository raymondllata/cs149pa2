#include "tasksys.h"
#include <thread>
#include <vector>
#include <atomic>
#include <condition_variable>

IRunnable::~IRunnable() {}

ITaskSystem::ITaskSystem(int num_threads) {}
ITaskSystem::~ITaskSystem() {}

/*
 * ================================================================
 * Serial task system implementation
 * ================================================================
 */

const char *TaskSystemSerial::name()
{
    return "Serial";
}

TaskSystemSerial::TaskSystemSerial(int num_threads) : ITaskSystem(num_threads)
{
}

TaskSystemSerial::~TaskSystemSerial() {}

void TaskSystemSerial::run(IRunnable *runnable, int num_total_tasks)
{
    for (int i = 0; i < num_total_tasks; i++)
    {
        runnable->runTask(i, num_total_tasks);
    }
}

TaskID TaskSystemSerial::runAsyncWithDeps(IRunnable *runnable, int num_total_tasks,
                                          const std::vector<TaskID> &deps)
{
    // You do not need to implement this method.
    return 0;
}

void TaskSystemSerial::sync()
{
    // You do not need to implement this method.
    return;
}

/*
 * ================================================================
 * Parallel Task System Implementation
 * ================================================================
 */

const char *TaskSystemParallelSpawn::name()
{
    return "Parallel + Always Spawn";
}

TaskSystemParallelSpawn::TaskSystemParallelSpawn(int num_threads) : ITaskSystem(num_threads)
{
    //
    // TODO: CS149 student implementations may decide to perform setup
    // operations (such as thread pool construction) here.
    // Implementations are free to add new class member variables
    // (requiring changes to tasksys.h).
    //
    this->num_threads = num_threads;
}

TaskSystemParallelSpawn::~TaskSystemParallelSpawn() {}

void TaskSystemParallelSpawn::run(IRunnable *runnable, int num_total_tasks)
{

    //
    // TODO: CS149 students will modify the implementation of this
    // method in Part A.  The implementation provided below runs all
    // tasks sequentially on the calling thread.
    //

    std::vector<std::thread> threads;
    std::atomic<int> next_task(0);

    // Create only num_threads_ threads (e.g., 16)
    for (int i = 0; i < this->num_threads; i++)
    {
        threads.emplace_back([&]()
                             {
            while (true) {
                int task_id = next_task.fetch_add(1);
                if (task_id >= num_total_tasks) break;
                runnable->runTask(task_id, num_total_tasks);
            } });
    }

    for (auto &thread : threads)
    {
        thread.join();
    }
}

TaskID TaskSystemParallelSpawn::runAsyncWithDeps(IRunnable *runnable, int num_total_tasks,
                                                 const std::vector<TaskID> &deps)
{
    // You do not need to implement this method.
    return 0;
}

void TaskSystemParallelSpawn::sync()
{
    // You do not need to implement this method.
    return;
}

/*
 * ================================================================
 * Parallel Thread Pool Spinning Task System Implementation
 * ================================================================
 */

const char *TaskSystemParallelThreadPoolSpinning::name()
{
    return "Parallel + Thread Pool + Spin";
}

TaskSystemParallelThreadPoolSpinning::TaskSystemParallelThreadPoolSpinning(int num_threads) : ITaskSystem(num_threads),
                                                                                              stop(false),
                                                                                              runnable(nullptr),
                                                                                              total_tasks(0)
{
    //
    // TODO: CS149 student implementations may decide to perform setup
    // operations (such as thread pool construction) here.
    // Implementations are free to add new class member variables
    // (requiring changes to tasksys.h).
    //
    for (int i = 0; i < num_threads; i++)
    {
        workers.emplace_back(&TaskSystemParallelThreadPoolSpinning::workTaskHandler, this);
    }
}

TaskSystemParallelThreadPoolSpinning::~TaskSystemParallelThreadPoolSpinning()
{
    stop = true;

    for (auto &worker : workers)
    {
        worker.join();
    }
}

void TaskSystemParallelThreadPoolSpinning::workTaskHandler()
{
    while (!this->stop)
    {
        if (!this->has_work.load(std::memory_order_acquire))
        {
            std::this_thread::yield();
            continue;
        }

        int task_id = this->next_task.fetch_add(1);
        if (task_id < this->total_tasks)
        {
            this->runnable->runTask(task_id, this->total_tasks);
            this->tasks_done.fetch_add(1);
        }
        else
        {
            std::this_thread::yield();
        }
    }
}

void TaskSystemParallelThreadPoolSpinning::run(IRunnable *runnable, int num_total_tasks)
{

    //
    // TODO: CS149 students will modify the implementation of this
    // method in Part A.  The implementation provided below runs all
    // tasks sequentially on the calling thread.
    //

    this->runnable = runnable;
    this->total_tasks = num_total_tasks;
    this->next_task = 0;
    this->tasks_done = 0;
    this->has_work.store(true, std::memory_order_release);

    // Wait until all tasks complete
    while (this->tasks_done.load() < this->total_tasks)
    {
        std::this_thread::yield();
    }

    this->has_work.store(false, std::memory_order_release);
}

TaskID TaskSystemParallelThreadPoolSpinning::runAsyncWithDeps(IRunnable *runnable, int num_total_tasks,
                                                              const std::vector<TaskID> &deps)
{
    // You do not need to implement this method.
    return 0;
}

void TaskSystemParallelThreadPoolSpinning::sync()
{
    // You do not need to implement this method.
    return;
}

/*
 * ================================================================
 * Parallel Thread Pool Sleeping Task System Implementation
 * ================================================================
 */

const char *TaskSystemParallelThreadPoolSleeping::name()
{
    return "Parallel + Thread Pool + Sleep";
}

void TaskSystemParallelThreadPoolSleeping::workTaskHandler()
{

    while (true)
    {
        std::unique_lock<std::mutex> lock(m);
        cv.wait(lock, [this]()
                { return has_work || stop; });

        if (stop)
            break;

        int task_id = next_task.fetch_add(1);
        lock.unlock();

        while (task_id < total_tasks && !stop) // modify if statement here
        {
            IRunnable *local_runnable = runnable;
            local_runnable->runTask(task_id, total_tasks);
            tasks_done.fetch_add(1);
            task_id = next_task.fetch_add(1);
        }

        // re-acquire lock to modify shared flag
        lock.lock();
        if (tasks_done == total_tasks)
        {
            has_work = false;
            lock.unlock();
            cv_done.notify_one();
            continue;
        }
        lock.unlock();
    }
}

TaskSystemParallelThreadPoolSleeping::TaskSystemParallelThreadPoolSleeping(int num_threads) : ITaskSystem(num_threads),
                                                                                              stop(false),
                                                                                              has_work(false),
                                                                                              runnable(nullptr),
                                                                                              total_tasks(0)
{
    //
    // TODO: CS149 student implementations may decide to perform setup
    // operations (such as thread pool construction) here.
    // Implementations are free to add new class member variables
    // (requiring changes to tasksys.h).
    //
    for (int i = 0; i < num_threads; i++)
    {
        workers.emplace_back(&TaskSystemParallelThreadPoolSleeping::workTaskHandler, this);
    }
}

TaskSystemParallelThreadPoolSleeping::~TaskSystemParallelThreadPoolSleeping()
{
    //
    // TODO: CS149 student implementations may decide to perform cleanup
    // operations (such as thread pool shutdown construction) here.
    // Implementations are free to add new class member variables
    // (requiring changes to tasksys.h).
    //
    std::unique_lock<std::mutex> lock(m);
    stop = true;
    cv.notify_all();
    lock.unlock();

    for (auto &worker : workers)
    {
        worker.join();
    }
}

void TaskSystemParallelThreadPoolSleeping::run(IRunnable *runnable, int num_total_tasks)
{

    //
    // TODO: CS149 students will modify the implementation of this
    // method in Parts A and B.  The implementation provided below runs all
    // tasks sequentially on the calling thread.
    //
    {
        std::unique_lock<std::mutex> lock(m);
        this->runnable = runnable;
        this->total_tasks = num_total_tasks;
        this->next_task = 0;
        this->tasks_done = 0;
        this->has_work = true;
    }
    int threads_to_wake = std::min(num_total_tasks, (int)workers.size());

    if (threads_to_wake >= (int)workers.size())
    {
        cv.notify_all();
    }
    else
    {
        for (int i = 0; i < threads_to_wake; i++)
        {
            cv.notify_one();
        }
    }

    // Wait until all tasks complete
    std::unique_lock<std::mutex> lock(m);
    cv_done.wait(lock, [this]()
                 { return tasks_done == total_tasks; });
}

TaskID TaskSystemParallelThreadPoolSleeping::runAsyncWithDeps(IRunnable *runnable, int num_total_tasks,
                                                              const std::vector<TaskID> &deps)
{

    //
    // TODO: CS149 students will implement this method in Part B.
    //

    return 0;
}

void TaskSystemParallelThreadPoolSleeping::sync()
{

    //
    // TODO: CS149 students will modify the implementation of this method in Part B.
    //

    return;
}
