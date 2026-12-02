#ifndef POOL_H
#define POOL_H
#include <queue>

extern std::queue<int> task_fd;
#define WAIT_THING  (-1)
typedef void (*handler_fn)(int);
void pool_submit(int fd);
void thread_start(handler_fn (*get_method)(int));
void reactor_start();
#endif
