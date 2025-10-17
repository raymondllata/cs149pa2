#ifndef _TASKSYS_H
#define _TASKSYS_H

#include "itasksys.h"
#include <atomic>
#include <thread>
#include <vector>
#include <mutex>
#include <condition_variable>
#include <queue>
#include <unordered_map>
#include <unordered_set>

/*
 * TaskSystemSerial: This class is the student's implementation of a
 * serial task execution engine.  See definition of ITaskSystem in
 * itasksys.h for documentation of the ITaskSystem interface.
 */
class TaskSystemSerial : public ITaskSystem
{
public:
    TaskSystemSerial(int num_threads);
    ~TaskSystemSerial();
    const char *name();
    void run(IRunnable *runnable, int num_total_tasks);
    TaskID runAsyncWithDeps(IRunnable *runnable, int num_total_tasks,
                            const std::vector<TaskID> &deps);
    void sync();
};

/*
 * TaskSystemParallelSpawn: This class is the student's implementation of a
 * parallel task execution engine that spawns threads in every run()
 * call.  See definition of ITaskSystem in itasksys.h for documentation
 * of the ITaskSystem interface.
 */
class TaskSystemParallelSpawn : public ITaskSystem
{
public:
    TaskSystemParallelSpawn(int num_threads);
    ~TaskSystemParallelSpawn();
    const char *name();
    void run(IRunnable *runnable, int num_total_tasks);
    TaskID runAsyncWithDeps(IRunnable *runnable, int num_total_tasks,
                            const std::vector<TaskID> &deps);
    void sync();
};

/*
 * TaskSystemParallelThreadPoolSpinning: This class is the student's
 * implementation of a parallel task execution engine that uses a
 * thread pool. See definition of ITaskSystem in itasksys.h for
 * documentation of the ITaskSystem interface.
 */
class TaskSystemParallelThreadPoolSpinning : public ITaskSystem
{
public:
    TaskSystemParallelThreadPoolSpinning(int num_threads);
    ~TaskSystemParallelThreadPoolSpinning();
    const char *name();
    void run(IRunnable *runnable, int num_total_tasks);
    TaskID runAsyncWithDeps(IRunnable *runnable, int num_total_tasks,
                            const std::vector<TaskID> &deps);
    void sync();
};
struct TaskInfo
{
    IRunnable *runnable = nullptr;
    TaskID task_id = 0;
    int num_total_tasks = 0;
    int remaining_deps = 0;                // number of unfinished prerequisites
    std::unordered_set<TaskID> dependents; // tasks that depend on this one
};

struct ReadyTask
{
    IRunnable *runnable;
    int num_total_tasks;
    int num;
    TaskID task_id;
};

class TaskSystemParallelThreadPoolSleeping : public ITaskSystem
{
public:
    TaskSystemParallelThreadPoolSleeping(int num_threads);
    ~TaskSystemParallelThreadPoolSleeping();

    const char *name() override;

    void run(IRunnable *runnable, int num_total_tasks) override;

    TaskID runAsyncWithDeps(IRunnable *runnable, int num_total_tasks,
                            const std::vector<TaskID> &deps) override;

    void sync() override;

    int num_threads;
    std::vector<std::thread> workers;

    std::atomic<int> next_task{0};
    std::atomic<int> tasks_done{0};
    IRunnable *runnable = nullptr;
    std::atomic<int> total_tasks{0}; // counts the issued num of tasks

    std::atomic<bool> stop{false};
    std::atomic<bool> has_work{false};

    std::mutex m;
    std::condition_variable cv;      // workers wait for work / shutdown
    std::condition_variable cv_done; // sync waits here

    // Dependency management (guarded by m)
    std::unordered_map<TaskID, TaskInfo> tasks_map;
    std::unordered_set<TaskID> completed;

    // Queued work (guarded by m)
    std::queue<ReadyTask> ready_queue;

    std::atomic<TaskID> task_id_counter{0};

    // per-launch remaining units
    std::unordered_map<TaskID, std::atomic<int>> unfinished_tasks;

private:
    void workTaskHandler();
    // helper: assumes m is held
    void enqueue_all_units_unlocked(TaskID id, TaskInfo &info);
};

#endif
