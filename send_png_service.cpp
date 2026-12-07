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
#include <cstring>
#include <cstdint>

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
    char* send_name;
    char* png_name;
    char* png_time;
    char* png_size;
    size_t get_len;        
    int file_fd;           
    uint64_t png_expect;   
    uint64_t png_recv;    
    void (*method)(int);
}handler[65535];

void init_add(int fd,void (*method)(int));
void free_str(int offest);
void lianjie(int offest);
void chuli_read(int offest);
void service_start(int p_epollfd,int p_lfd,int p_ep_size,struct timeval timer);
void* reactor_loop(void* arg);

int decode_png(int offest, const char* s, size_t len);
static uint64_t parse_size(const char* p);
static int open_png(struct node* a);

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
    struct node* a=&handler[fd];
    memset(a,0,sizeof(*a));
    a->fd=fd;
    a->method=method;
    a->file_fd=-1;

    int con=fcntl(fd,F_GETFL,0);
    fcntl(fd,F_SETFL,con|O_NONBLOCK);

    a->send_name=(char*)calloc(33,1);
    a->png_name =(char*)calloc(33,1);
    a->png_time =(char*)calloc(9,1);
    a->png_size =(char*)calloc(9,1);
}

void free_str(int offest){
    struct node* a=&handler[offest];
    int fd=a->fd;
    epoll_ctl(epollfd,EPOLL_CTL_DEL,fd,NULL);
    if(a->file_fd>=0) close(a->file_fd);
    free(a->send_name);
    free(a->png_name);
    free(a->png_time);
    free(a->png_size);
    a->send_name=a->png_name=a->png_time=a->png_size=NULL;
    a->file_fd=-1;
    a->fd=-1;
    a->get_len=0;
    a->png_recv=0;
    a->png_expect=0;
    a->method=NULL;
    close(fd);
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
//  |--send name--32byte|--png name---32byte|---png time---8byte|--png size--8byte|----png_infomation---|
int decode_png(int offest, const char* s, size_t len){
    struct node* a = &handler[offest];
    size_t i = 0;
    while (i < len) {
        if (a->get_len < 80) {                
        	size_t field_end;
            char*  dst;
            size_t off;

            if      (a->get_len < 32) { field_end = 32; dst = a->send_name; off = a->get_len; }
            else if (a->get_len < 64) { field_end = 64; dst = a->png_name;  off = a->get_len - 32; }
            else if (a->get_len < 72) { field_end = 72; dst = a->png_time;  off = a->get_len - 64; }
            else                      { field_end = 80; dst = a->png_size;  off = a->get_len - 72; }

            size_t take = field_end - a->get_len;   /* 关键：只补到本字段结束 */
            if (take > len - i) take = len - i;

            memcpy(dst + off, s + i, take);
            a->get_len += take;
            i += take;

            if (a->get_len == 80) {
                if (a->send_name[0] == '\0') return -1;
                a->png_expect = parse_size(a->png_size);
                if (open_png(a) < 0) return -1;
            }

		} else {
			if(a->file_fd<0)return 0;
            size_t take = len - i;
        	if(a->png_expect>0 && a->png_recv+take>a->png_expect)
                take=(size_t)(a->png_expect-a->png_recv);
            if(take==0){
                close(a->file_fd);
                a->file_fd=-1;
                return 0;
            }
			ssize_t w=write(a->file_fd,s+i,take);
			if(w<=0)return -1;
			a->png_recv+=(size_t)w;
			a->get_len+=(size_t)w;
			i+=(size_t)w;
			if(a->png_expect>0&&a->png_recv==a->png_expect){
				close(a->file_fd);
				a->file_fd=-1;
			}
		}
    }
	return 0;
}
static uint64_t parse_size(const char* p){
    uint64_t v=0;
    for(int i=0;i<8;i++){
        if(p[i]<'0'||p[i]>'9') return 0;   
        v=v*10+(p[i]-'0');
    }
    return v;
}

static int open_png(struct node* a){
    char path[512];
    snprintf(path,sizeof(path),"%s/pthread/IO/IO_EPOLL/png/%s.png",
             getenv("HOME"),a->send_name);
    a->file_fd=open(path,O_WRONLY|O_CREAT|O_TRUNC,0644);
    return a->file_fd;
}
void chuli_read(int offest){
	struct node* a=&handler[offest];
	char buff[1024];
	ssize_t len;

	while((len=read(a->fd,buff,sizeof(buff)))>0){
		if(decode_png(offest,buff,(size_t)len)<0){
			free_str(offest);
			return;
		}
	}

	if(len==0){
		free_str(offest);
		return;
	}

	if(errno==EAGAIN||errno==EWOULDBLOCK){
		a->method=chuli_read;
		struct epoll_event ev;
		ev.events=EPOLLIN|EPOLLONESHOT;      
		ev.data.ptr=a;
		epoll_ctl(epollfd,EPOLL_CTL_MOD,a->fd,&ev);
		return;
	}

	free_str(offest);
}

