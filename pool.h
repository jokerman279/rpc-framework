#ifndef POOL_H
#define POOL_H
#include <queue>
#include <memory>

class FuncBase{
public:
    virtual ~FuncBase() = default;
    virtual void run() = 0;
};

template<typename T>
class FuncImpl : public FuncBase{
public:
    T callable;
    FuncImpl(T t) : callable(std::move(t)) {}
    void run() override {
        callable();
    }
};

class Task {
    std::unique_ptr<FuncBase> inner;
public:
    Task() = default;
    template<typename T>
    Task(T t) {
        inner = std::make_unique<FuncImpl<T>>(std::move(t));
    }
    void operator()() const {
        if (inner) inner->run();
    }
};
extern std::queue<Task> task_queue;
#define WAIT_THING  (-1)
void pool_submit(Task task);
void thread_start();
void reactor_start();
#endif
