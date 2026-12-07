#include "pool.h"
#include <pthread.h>
#include <fcntl.h>
#include <errno.h>
#include <cstdio>
#include <unistd.h>
#include <cctype>
#include <cstdlib>
#include <ctime>
#include <sys/time.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <sys/epoll.h>
using namespace std;
int maxfd=4;
int client[65535];
int maxsize=4;
struct sockaddr_in ser_addr,acc_addr;
struct epoll_event event[65535];
socklen_t acc_len;
int lfd,epollfd,ep_size;

struct node{
	int fd;
	char* ring_buff;
	int len;
	void (*method)(int);
}handler[65535];


void init_add(int fd,void (*method)(int));
void lianjie(int offest);
void chuli_read(int offest);
void chuli_send(int offest);
void chuli_conf(int offest);
void service_start(int p_epollfd,int p_lfd,int p_ep_size,struct timeval timer);
void* reactor_loop(void* arg);


void service_start(int p_epollfd,int p_lfd,int p_ep_size,struct timeval timer){
	epollfd=p_epollfd;
	lfd=p_lfd;
	init_add(lfd,lianjie);
	struct epoll_event ev;
	ep_size=p_ep_size;
	ev.events=EPOLLIN|EPOLLONESHOT;
	ev.data.ptr=&handler[lfd];
	epoll_ctl(epollfd,EPOLL_CTL_ADD,lfd,&ev);
	pthread_t reactor_tid;
    pthread_create(&reactor_tid, nullptr, reactor_loop, nullptr);
	//if(timer.tv_sec==-1){
	//	while(1){
	//		pause();
	//	}
	//}else{
	//	time_t s=time(NULL);
	//	while(1){
	//		sleep(1);
	//		time_t t=time(NULL);
	//		if(timer.tv_sec<t-s){
	//			break;
	//		}
	//	}
	//}

} 


void init_add(int fd,void (*method)(int)){
	handler[fd].method=method;
	int con=fcntl(fd,F_GETFL);
	con|=O_NONBLOCK;
	fcntl(fd,F_SETFL,con);
	handler[fd].fd=fd;
	handler[fd].len=0;
	handler[fd].ring_buff=(char *)malloc(64*1024);
}
void lianjie(int offest){
	struct node* a=&handler[offest];
	acc_len=sizeof(acc_addr);

	int cfd;
	while((cfd=accept(a->fd,(sockaddr *)&acc_addr,&acc_len))>0){
		init_add(cfd,chuli_read);
		struct epoll_event ev;
		ev.events=EPOLLIN|EPOLLONESHOT;
		ev.data.ptr=&handler[cfd];
		epoll_ctl(epollfd,EPOLL_CTL_ADD,cfd,&ev);
	}
	struct epoll_event ev;
    ev.events = EPOLLIN | EPOLLONESHOT;
    ev.data.ptr = a;
    epoll_ctl(epollfd, EPOLL_CTL_MOD, a->fd, &ev);
}

void* reactor_loop(void* arg){
    (void)arg;
    while(1){
        int n=epoll_wait(epollfd,event,ep_size,-1);
        for(int i=0;i<n;i++){
            node *p=(node *)event[i].data.ptr;
			if(p->fd == lfd){
                lianjie(p->fd);
                continue;
            }
            int fd = p->fd;
            auto method = p->method;
            pool_submit([fd, method](){
                method(fd);
            });
        }
    }
    return nullptr;
}

void chuli_read(int offest){
	struct node* a=&handler[offest];
	char buff[1024];
	int len;
	while((len=read(a->fd,buff,1024))>0){
		for(int i=0;i<len;i++){
			a->ring_buff[a->len+i]=toupper(buff[i]);
		}
		a->len+=len;
	}
	if(len==0){
		epoll_ctl(epollfd,EPOLL_CTL_DEL,a->fd,NULL);
		close(a->fd);
		free(a->ring_buff);
		a->ring_buff=NULL;
	}
	if(len==-1){
		if(errno==EAGAIN||errno==EWOULDBLOCK){
			handler[a->fd].method=chuli_send;
			struct epoll_event ev;
			ev.events=EPOLLOUT|EPOLLONESHOT;
			ev.data.ptr=a;
			epoll_ctl(epollfd, EPOLL_CTL_DEL, a->fd, NULL);
			epoll_ctl(epollfd,EPOLL_CTL_ADD,a->fd,&ev);
			printf("read %d bytes, conn len=%d\n", len, a->len);
		}else{
			epoll_ctl(epollfd,EPOLL_CTL_DEL,a->fd,NULL);
			close(a->fd);
			free(a->ring_buff);
			a->ring_buff=NULL;
		}
	}
	return ;
}
void chuli_send(int offest){
	struct node* a=&handler[offest];
	int now=0;
	printf("send start, conn len=%d\n", a->len);
	while(now<a->len){
		if(now+1024<=a->len){
			write(a->fd,a->ring_buff+now,1024);
			now+=1024;
		}
		else {
			write(a->fd,a->ring_buff+now,a->len-now);
			now+=a->len-now;
		}
	}
	a->len=0;
	struct epoll_event ev;
	epoll_ctl(epollfd,EPOLL_CTL_DEL,a->fd,NULL);
	ev.events=EPOLLIN|EPOLLONESHOT;
	handler[a->fd].method=chuli_read;
	ev.data.ptr=a;
	epoll_ctl(epollfd,EPOLL_CTL_ADD,a->fd,&ev);
}
