#include "pool.h"
#include <pthread.h>
#include <unistd.h>
#include <cctype>
#include <unordered_map>
#include <cstdio>
using namespace std;

queue<int> task_fd;

struct node_pthread{
	int thread_no;
	int task_no;
	void (*process)(int);
	int len=0;
	int is_free=0;
};
int min_count = 5;
int max_count = 100;
int thread_protect;
queue<pthread_t> thread_num, temp;
pthread_cond_t have_task;
pthread_mutex_t mutex;
int is_live = 0;
int is_busy = 0;
unordered_map<pthread_t, node_pthread> thread_info;
unordered_map<pthread_t, int> need_destory;

handler_fn (*get_method)(int);


void* func(void* args);
void thread_create();
void* thread_cont(void* arg);
void node_pthread_init(pthread_t pid);
void* thread_wait(void *arg);
void thread_start(handler_fn (*p_get_method)(int));
void reactor_start();
void pool_submit(int fd);

void thread_start(handler_fn (*p_get_method)(int)){
	get_method=p_get_method;
	thread_create();
}

void* func(void* args){
	pthread_t self=pthread_self();

	node_pthread_init(self);
	struct node_pthread* t= &thread_info[self];
	while(1){
		pthread_mutex_lock(&mutex);
		if(need_destory[self]==1){
			need_destory[self]=0;
			is_live--;
			pthread_mutex_unlock(&mutex);
			pthread_exit(NULL);
		}
		while(!t->is_free&&task_fd.empty()){

			if(need_destory[self]==1){
				need_destory[self]=0;
				is_live--;
				pthread_mutex_unlock(&mutex);
				pthread_exit(NULL);
			}
			pthread_cond_wait(&have_task,&mutex);
		}
		is_busy++;
		t->is_free=1;
		if(task_fd.empty()){
			t->is_free=0;
			is_busy--;
			pthread_mutex_unlock(&mutex);
			continue;
		}
		int get_fd=task_fd.front();
		task_fd.pop();
		pthread_mutex_unlock(&mutex);


		thread_info[self].process=get_method(get_fd);
		thread_info[self].process(get_fd);

		pthread_mutex_lock(&mutex);
		thread_info[self].is_free = 0;
		is_busy--;
		pthread_mutex_unlock(&mutex);

	}
}
void thread_create(){
	pthread_cond_init(&have_task,NULL);
	mutex=PTHREAD_MUTEX_INITIALIZER;
	for(int i=0;i<20;i++){
		pthread_t pid;
		pthread_create(&pid,NULL,func,NULL);
		thread_num.push(pid);
		is_live++;
	}
}

void reactor_start() {
    pthread_t pid,wait_pid;
	pthread_create(&pid,NULL,thread_cont,NULL);
	thread_protect=pid;
    pthread_create(&wait_pid, NULL, thread_wait, NULL);
}

void* thread_wait(void* arg){
	pthread_t self=pthread_self();
	thread_info[self].process=get_method(WAIT_THING);
	while(1){
		thread_info[self].process(0);
		pthread_cond_signal(&have_task);
	}
}
void pool_submit(int fd){
	pthread_mutex_lock(&mutex);
	task_fd.push(fd);
	printf("[pool_submit] fd=%d, queue size=%zu\n", fd, task_fd.size());
	pthread_cond_signal(&have_task);
	pthread_mutex_unlock(&mutex);
}
void* thread_cont(void* arg){
	pthread_t self=pthread_self();
	node_pthread_init(self);
	struct node_pthread* t= &thread_info[self];
	while(1){
		sleep(10);
		pthread_mutex_lock(&mutex);
		if(is_live>is_busy*3&&is_live-10>min_count){
			int get=0;
			while(!thread_num.empty()){
				pthread_t pid=thread_num.front();
				thread_num.pop();
				if(get==10){
					while(!temp.empty()){
						thread_num.push(temp.front());
						temp.pop();
					}
					break;
				}
				if(pid==thread_protect){
					temp.push(pid);
					continue;
				}
				if(thread_info[pid].is_free==1){
					temp.push(pid);
				}else{
					need_destory[pid]=1;
					get++;
				}
			}
			pthread_cond_broadcast(&have_task);
		}
		if(task_fd.size()>is_live){
			int jia=is_live;
			pthread_t pid;
			for(int i=0;i<jia;i++){
				pthread_create(&pid,NULL,func,NULL);
				thread_num.push(pid);
				is_live++;
			}
		}
		pthread_mutex_unlock(&mutex);
	}
}
void node_pthread_init(pthread_t pid){
	pthread_mutex_lock(&mutex);
	thread_info[pid] = node_pthread{};
	pthread_mutex_unlock(&mutex);
}

