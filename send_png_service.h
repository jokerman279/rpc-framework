#pragma once

#include <sys/socket.h>
#include <netinet/in.h>
#include <sys/epoll.h>
#include <pthread.h>
#include <cstdint>
#include <cstddef>

#define HEAD_SIZE  80
#define NAME_LEN   32
#define TIME_LEN   8
#define SIZE_LEN   8

#define MAX_PNG_SIZE (100ULL*1024*1024)

class send_png_service{
public:
	send_png_service();
	~send_png_service();

	void service_start(int p_epollfd,int p_lfd,int p_ep_size,struct timeval timer);

	send_png_service(const send_png_service &)=delete;
	send_png_service &operator=(const send_png_service &)=delete;

private:
	enum state{ST_HEAD,ST_BODY};

	struct node{
		int fd;
		int file_fd;
		enum state st;

		char send_name[NAME_LEN+1];
		char png_name[NAME_LEN+1];
		char png_time[TIME_LEN+1];
		char png_size[SIZE_LEN+1];

		char head[HEAD_SIZE];
		size_t get_len;
		uint64_t png_expect;
		uint64_t png_recv;

		char file_path[160];

		send_png_service *owner;
		void (send_png_service::*method)(struct node *);
	};

	struct node *init_add(int fd,void (send_png_service::*method)(struct node *));
	void free_str(struct node *a);
	void lianjie(struct node *lp);
	void chuli_read(struct node *a);
	int  decode_png(struct node *a,const char *s,size_t len);
	int  open_png(struct node *a);

	static int  parse_size(const char *s,uint64_t *out);
	static bool name_ok(const char *s);
	static void *reactor_loop(void *arg);

	struct node *listen_node;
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

