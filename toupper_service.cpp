#include "to_upper_service.h"
#include "pool.h"
#include <fcntl.h>
#include <errno.h>
#include <cstdio>
#include <cstring>
#include <unistd.h>
#include <cctype>
#include <cstdlib>

to_upper_service::to_upper_service(){
	epollfd=-1;
	lfd=-1;
	ep_size=0;
	event=NULL;
	acc_len=sizeof(acc_addr);
	running=false;
	tid_valid=false;
	listen_node=NULL;
}

to_upper_service::~to_upper_service(){
	running=false;
	if(tid_valid) pthread_join(reactor_tid,NULL);

	/* 只清理 listener，其余连接靠进程退出回收 */
	if(listen_node){
		int fd=listen_node->fd;
		if(fd>=0) close(fd);
		free(listen_node->ring_buff);
		listen_node->ring_buff=NULL;
		delete listen_node;
		listen_node=NULL;
	}
	delete [] event;
	event=NULL;
}

void to_upper_service::service_start(int p_epollfd,int p_lfd,int p_ep_size,struct timeval timer){
	(void)timer;
	epollfd=p_epollfd;
	lfd=p_lfd;
	ep_size=p_ep_size;

	event=new struct epoll_event[ep_size];
	if(!event){ perror("event alloc"); return; }

	listen_node=init_add(lfd,NULL);
	if(!listen_node){ perror("init listen"); return; }

	struct epoll_event ev;
	ev.events=EPOLLIN|EPOLLONESHOT;
	ev.data.ptr=listen_node;
	if(epoll_ctl(epollfd,EPOLL_CTL_ADD,lfd,&ev)<0){
		perror("epoll_ctl add lfd");
		return;
	}

	running=true;
	if(pthread_create(&reactor_tid,NULL,reactor_loop,this)!=0){
		perror("pthread_create");
		running=false;
		return;
	}
	tid_valid=true;
}

struct to_upper_service::node *to_upper_service::init_add(int fd,
		void (to_upper_service::*method)(struct node *)){
	if(fd<0) return NULL;

	struct node *a=new struct node();
	a->fd=fd;
	a->len=0;
	a->owner=this;
	a->method=method;
	a->ring_buff=(char*)malloc(BUFF_SIZE);
	if(!a->ring_buff){ delete a; return NULL; }

	int con=fcntl(fd,F_GETFL);
	if(con<0){
		perror("fcntl F_GETFL");
		free(a->ring_buff);
		delete a;
		return NULL;
	}
	if(fcntl(fd,F_SETFL,con|O_NONBLOCK)<0){
		perror("fcntl F_SETFL");
		free(a->ring_buff);
		delete a;
		return NULL;
	}

	return a;                          // ← 不再写数组，直接返回
}

void to_upper_service::destroy_conn(struct node *a){
	if(!a) return;

	int fd=a->fd;
	if(fd>=0){
		epoll_ctl(epollfd,EPOLL_CTL_DEL,fd,NULL);
		close(fd);
	}
	free(a->ring_buff);
	a->ring_buff=NULL;
	delete a;
}

void to_upper_service::lianjie(struct node *lp){
	if(!lp) return;

	acc_len=sizeof(acc_addr);
	for(;;){
		int cfd=accept(lp->fd,(sockaddr*)&acc_addr,&acc_len);
		if(cfd<0){
			if(errno==EINTR) continue;
			if(errno==EAGAIN||errno==EWOULDBLOCK) break;
			perror("accept");
			break;
		}
		struct node *a=init_add(cfd,chuli_read);
		if(!a){
			close(cfd);
			continue;
		}
		struct epoll_event ev;
		ev.events=EPOLLIN|EPOLLONESHOT;
		ev.data.ptr=a;
		if(epoll_ctl(epollfd,EPOLL_CTL_ADD,cfd,&ev)<0){
			perror("epoll_ctl add cfd");
			destroy_conn(a);
		}
	}

	struct epoll_event ev;
	ev.events=EPOLLIN|EPOLLONESHOT;
	ev.data.ptr=lp;
	epoll_ctl(epollfd,EPOLL_CTL_MOD,lp->fd,&ev);
}

void *to_upper_service::reactor_loop(void *arg){
	to_upper_service *self=(to_upper_service*)arg;

	while(self->running){
		int n=epoll_wait(self->epollfd,self->event,self->ep_size,500);
		if(n<0){
			if(errno==EINTR) continue;
			perror("epoll_wait");
			break;
		}
		for(int i=0;i<n;i++){
			struct node *p=(struct node*)self->event[i].data.ptr;
			if(!p) continue;
			if(p==self->listen_node){              // ← 用指针比较，不查 fd
				self->lianjie(p);
				continue;
			}
			to_upper_service *owner=p->owner;
			void (to_upper_service::*method)(struct node *)=p->method;
			pool_submit([owner,method,p](){        // ← 捕获 node 指针
				(owner->*method)(p);
			});
		}
	}
	return NULL;
}

void to_upper_service::chuli_read(struct node *a){
	if(!a) return;

	char buff[8192];
	ssize_t len;

	for(;;){
		len=read(a->fd,buff,sizeof(buff));
		if(len>0){
			if(a->len+(int)len>BUFF_SIZE){
				fprintf(stderr,"conn %d overflow\n",a->fd);
				destroy_conn(a);
				return;
			}
			for(ssize_t i=0;i<len;i++){
				a->ring_buff[a->len+i]=(char)toupper((unsigned char)buff[i]);
			}
			a->len+=(int)len;
			continue;
		}
		if(len==0){
			destroy_conn(a);
			return;
		}
		if(errno==EINTR) continue;
		if(errno==EAGAIN||errno==EWOULDBLOCK) break;
		perror("read");
		destroy_conn(a);
		return;
	}

	a->method=chuli_send;
	struct epoll_event ev;
	ev.events=EPOLLOUT|EPOLLONESHOT;
	ev.data.ptr=a;
	if(epoll_ctl(epollfd,EPOLL_CTL_MOD,a->fd,&ev)<0){
		perror("epoll_ctl mod out");
		destroy_conn(a);
	}
}

void to_upper_service::chuli_send(struct node *a){
	if(!a) return;

	int now=0;
	while(now<a->len){
		ssize_t w=write(a->fd,a->ring_buff+now,a->len-now);
		if(w>0){
			now+=(int)w;
			continue;
		}
		if(w<0&&errno==EINTR) continue;
		if(w<0&&(errno==EAGAIN||errno==EWOULDBLOCK)){
			memmove(a->ring_buff,a->ring_buff+now,a->len-now);
			a->len-=now;
			struct epoll_event ev;
			ev.events=EPOLLOUT|EPOLLONESHOT;
			ev.data.ptr=a;
			epoll_ctl(epollfd,EPOLL_CTL_MOD,a->fd,&ev);
			return;
		}
		perror("write");
		destroy_conn(a);
		return;
	}

	a->len=0;
	a->method=chuli_read;
	struct epoll_event ev;
	ev.events=EPOLLIN|EPOLLONESHOT;
	ev.data.ptr=a;
	epoll_ctl(epollfd,EPOLL_CTL_MOD,a->fd,&ev);
}

