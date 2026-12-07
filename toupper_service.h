#pragma once

#include <sys/socket.h>
#include <netinet/in.h>
#include <sys/epoll.h>
#include <pthread.h>

#define BUFF_SIZE (64*1024)

class to_upper_service{
public:
	to_upper_service();
	~to_upper_service();

	void service_start(int p_epollfd,int p_lfd,int p_ep_size,struct timeval timer);

	to_upper_service(const to_upper_service &)=delete;
	to_upper_service &operator=(const to_upper_service &)=delete;

private:
	struct node{
		int fd;
		char *ring_buff;
		int len;
		to_upper_service *owner;
		void (to_upper_service::*method)(struct node *);    // ← 参数改 node*
	};

	struct node *init_add(int fd,void (to_upper_service::*method)(struct node *));
	void lianjie(struct node *lp);
	void chuli_read(struct node *a);
	void chuli_send(struct node *a);
	void destroy_conn(struct node *a);

	static void *reactor_loop(void *arg);

	struct node *listen_node;          // ← 唯一保留的一个

	struct epoll_event *event;
	int epollfd;
	int lfd;
	int ep_size;
	socklen_t acc_len;
	struct sockaddr_in acc_addr;

	volatile bool running;
	pthread_t reactor_tid;
	bool tid_valid;
};

