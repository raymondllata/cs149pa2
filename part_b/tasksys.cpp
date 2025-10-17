#include "tasksys.h"
#include <unordered_set>
#include <set>
#include <iostream>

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
    for (int i = 0; i < num_total_tasks; i++)
    {
        runnable->runTask(i, num_total_tasks);
    }

    return 0;
}

void TaskSystemSerial::sync()
{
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
    // NOTE: CS149 students are not expected to implement TaskSystemParallelSpawn in Part B.
}

TaskSystemParallelSpawn::~TaskSystemParallelSpawn() {}

void TaskSystemParallelSpawn::run(IRunnable *runnable, int num_total_tasks)
{
    // NOTE: CS149 students are not expected to implement TaskSystemParallelSpawn in Part B.
    for (int i = 0; i < num_total_tasks; i++)
    {
        runnable->runTask(i, num_total_tasks);
    }
}

TaskID TaskSystemParallelSpawn::runAsyncWithDeps(IRunnable *runnable, int num_total_tasks,
                                                 const std::vector<TaskID> &deps)
{
    // NOTE: CS149 students are not expected to implement TaskSystemParallelSpawn in Part B.
    for (int i = 0; i < num_total_tasks; i++)
    {
        runnable->runTask(i, num_total_tasks);
    }

    return 0;
}

void TaskSystemParallelSpawn::sync()
{
    // NOTE: CS149 students are not expected to implement TaskSystemParallelSpawn in Part B.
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

TaskSystemParallelThreadPoolSpinning::TaskSystemParallelThreadPoolSpinning(int num_threads) : ITaskSystem(num_threads)
{
    // NOTE: CS149 students are not expected to implement TaskSystemParallelThreadPoolSpinning in Part B.
}

TaskSystemParallelThreadPoolSpinning::~TaskSystemParallelThreadPoolSpinning() {}

void TaskSystemParallelThreadPoolSpinning::run(IRunnable *runnable, int num_total_tasks)
{
    // NOTE: CS149 students are not expected to implement TaskSystemParallelThreadPoolSpinning in Part B.
    for (int i = 0; i < num_total_tasks; i++)
    {
        runnable->runTask(i, num_total_tasks);
    }
}

TaskID TaskSystemParallelThreadPoolSpinning::runAsyncWithDeps(IRunnable *runnable, int num_total_tasks,
                                                              const std::vector<TaskID> &deps)
{
    // NOTE: CS149 students are not expected to implement TaskSystemParallelThreadPoolSpinning in Part B.
    for (int i = 0; i < num_total_tasks; i++)
    {
        runnable->runTask(i, num_total_tasks);
    }

    return 0;
}

void TaskSystemParallelThreadPoolSpinning::sync()
{
    // NOTE: CS149 students are not expected to implement TaskSystemParallelThreadPoolSpinning in Part B.
    return;
}

/*
 * ================================================================
 * Parallel Thread Pool (Sleeping) with Task Graph Dependencies
 * ================================================================
 */

const char *TaskSystemParallelThreadPoolSleeping::name()
{
    return "Parallel + Thread Pool + Sleep";
}

TaskSystemParallelThreadPoolSleeping::TaskSystemParallelThreadPoolSleeping(int num_threads)
    : ITaskSystem(num_threads),
      num_threads(num_threads)
{

    // start worker threads
    for (int i = 0; i < num_threads; ++i)
    {
        workers.emplace_back(&TaskSystemParallelThreadPoolSleeping::workTaskHandler, this);
    }
}

TaskSystemParallelThreadPoolSleeping::~TaskSystemParallelThreadPoolSleeping()
{
    {
        std::lock_guard<std::mutex> lk(m);
        stop = true;
    }
    cv.notify_all();
    for (auto &t : workers)
        t.join();
}

void TaskSystemParallelThreadPoolSleeping::run(IRunnable *r, int num_total_tasks)
{
    runAsyncWithDeps(r, num_total_tasks, std::vector<TaskID>{});
    sync();
}

TaskID TaskSystemParallelThreadPoolSleeping::runAsyncWithDeps(
    IRunnable *r, int num_total_tasks, const std::vector<TaskID> &deps)
{

    const TaskID id = task_id_counter.fetch_add(1, std::memory_order_relaxed);

    {
        std::lock_guard<std::mutex> lk(m);

        // create / record launch
        TaskInfo info;
        info.runnable = r;
        info.task_id = id;
        info.num_total_tasks = num_total_tasks;
        info.remaining_deps = 0;

        for (TaskID p : deps)
        {
            if (completed.find(p) == completed.end())
            {
                auto pit = tasks_map.find(p);
                if (pit == tasks_map.end())
                {
                    TaskInfo placeholder;
                    placeholder.task_id = p;
                    tasks_map.emplace(p, std::move(placeholder));
                    pit = tasks_map.find(p);
                }
                pit->second.dependents.insert(id);
                ++info.remaining_deps;
            }
        }

        tasks_map.emplace(id, info);

        // set remaining units for this launch
        unfinished_tasks[id].store(num_total_tasks, std::memory_order_relaxed);

        // Check ready now
        if (info.remaining_deps == 0)
        {
            TaskInfo &stored = tasks_map.at(id);
            enqueue_all_units_unlocked(id, stored);
            cv.notify_all();
        }
    }
    total_tasks.fetch_add(num_total_tasks, std::memory_order_acq_rel);

    return id;
}

// assumes m must be held
void TaskSystemParallelThreadPoolSleeping::enqueue_all_units_unlocked(TaskID id, TaskInfo &info)
{
    for (int i = 0; i < info.num_total_tasks; ++i)
    {
        ready_queue.push(ReadyTask{info.runnable, info.num_total_tasks, i, id});
    }
}

void TaskSystemParallelThreadPoolSleeping::workTaskHandler()
{
    while (true)
    {
        ReadyTask task;

        // wait for work or shutdown
        {
            std::unique_lock<std::mutex> lk(m);
            cv.wait(lk, [this]
                    { return stop || !ready_queue.empty(); });
            if (stop && ready_queue.empty())
                return;

            task = ready_queue.front();
            ready_queue.pop();
        }

        // run without holding the lock
        task.runnable->runTask(task.num, task.num_total_tasks);

        bool enqueued_children = false;

        {
            std::lock_guard<std::mutex> lk(m);

            // incremement global done count
            tasks_done.fetch_add(1, std::memory_order_acq_rel);
            auto unfinished_task = unfinished_tasks.find(task.task_id);
            // debug code
            // assert(unfinished_task != unfinished_tasks.end());
            int left = unfinished_task->second.fetch_sub(1, std::memory_order_acq_rel) - 1;

            // check if this launch is complete
            if (left == 0)
            {
                completed.insert(task.task_id);

                // notify/activate dependents
                auto task_dep = tasks_map.find(task.task_id);
                if (task_dep != tasks_map.end())
                {
                    for (TaskID child_id : task_dep->second.dependents)
                    {
                        auto child_task = tasks_map.find(child_id);
                        if (child_task == tasks_map.end())
                            continue; // defensive

                        TaskInfo &child = child_task->second;
                        int rd = --child.remaining_deps;
                        if (rd == 0)
                        {
                            enqueue_all_units_unlocked(child_id, child);
                            enqueued_children = true;
                        }
                    }
                    tasks_map.erase(task_dep);
                    unfinished_tasks.erase(task.task_id);
                }
            }

            // wake
            cv_done.notify_all();

            if (enqueued_children)
            {
                cv.notify_all();
            }
        }
    }
}

void TaskSystemParallelThreadPoolSleeping::sync()
{
    const int target = total_tasks.load(std::memory_order_acquire);
    std::unique_lock<std::mutex> lk(m);
    cv_done.wait(lk, [this, target]
                 { return tasks_done.load(std::memory_order_acquire) >= target; });
}