#include "send_png_service.h"
#include "pool.h"
#include <fcntl.h>
#include <errno.h>
#include <unistd.h>
#include <cstdio>
#include <cstring>
#include <cctype>
#include <cstdlib>

send_png_service::send_png_service(){
	epollfd=-1;
	lfd=-1;
	ep_size=0;
	event=NULL;
	acc_len=sizeof(acc_addr);
	running=false;
	tid_valid=false;
	listen_node=NULL;
}

send_png_service::~send_png_service(){
	running=false;
	if(tid_valid) pthread_join(reactor_tid,NULL);

	if(listen_node){
		int fd=listen_node->fd;
		if(fd>=0) close(fd);
		delete listen_node;
		listen_node=NULL;
	}
	delete [] event;
	event=NULL;
}

void send_png_service::service_start(int p_epollfd,int p_lfd,int p_ep_size,struct timeval timer){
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

struct send_png_service::node *send_png_service::init_add(int fd,
		void (send_png_service::*method)(struct node *)){
	if(fd<0) return NULL;

	struct node *a=new struct node();
	a->fd=fd;
	a->file_fd=-1;
	a->st=ST_HEAD;
	a->get_len=0;
	a->png_expect=0;
	a->png_recv=0;
	a->owner=this;
	a->method=method;
	a->send_name[0]=0;
	a->png_name[0]=0;
	a->png_time[0]=0;
	a->png_size[0]=0;
	a->file_path[0]=0;

	int con=fcntl(fd,F_GETFL);
	if(con<0){
		perror("fcntl F_GETFL");
		delete a;
		return NULL;
	}
	if(fcntl(fd,F_SETFL,con|O_NONBLOCK)<0){
		perror("fcntl F_SETFL");
		delete a;
		return NULL;
	}
	return a;
}

void send_png_service::free_str(struct node *a){
	if(!a) return;

	int fd=a->fd;

	/* 半途断开：关文件 + 删掉残缺的 png */
	if(a->file_fd>=0){
		close(a->file_fd);
		a->file_fd=-1;
		if(a->file_path[0] && a->png_recv<a->png_expect){
			unlink(a->file_path);
		}
	}

	if(fd>=0){
		epoll_ctl(epollfd,EPOLL_CTL_DEL,fd,NULL);
		close(fd);
	}

	delete a;
}

void send_png_service::lianjie(struct node *lp){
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
			free_str(a);
		}
	}

	struct epoll_event ev;
	ev.events=EPOLLIN|EPOLLONESHOT;
	ev.data.ptr=lp;
	epoll_ctl(epollfd,EPOLL_CTL_MOD,lp->fd,&ev);
}

void *send_png_service::reactor_loop(void *arg){
	send_png_service *self=(send_png_service*)arg;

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
			if(p==self->listen_node){
				self->lianjie(p);
				continue;
			}
			send_png_service *owner=p->owner;
			void (send_png_service::*method)(struct node *)=p->method;
			pool_submit([owner,method,p](){
				(owner->*method)(p);
			});
		}
	}
	return NULL;
}

int send_png_service::parse_size(const char *s,uint64_t *out){
	uint64_t v=0;
	for(int i=0;i<SIZE_LEN;i++){
		if(s[i]<'0'||s[i]>'9') return -1;
		v=v*10+(uint64_t)(s[i]-'0');
	}
	if(v==0||v>MAX_PNG_SIZE) return -1;
	*out=v;
	return 0;
}

bool send_png_service::name_ok(const char *s){
	int n=(int)strnlen(s,NAME_LEN);
	if(n<=0) return false;
	for(int i=0;i<n;i++){
		unsigned char c=(unsigned char)s[i];
		if(!(isalnum(c)||c=='_'||c=='-')) return false;
	}
	return true;
}

int send_png_service::open_png(struct node *a){
	char path[sizeof(a->file_path)];
	snprintf(path,sizeof(path),"png/%s.png",a->send_name);

	int fd=open(path,O_CREAT|O_WRONLY|O_TRUNC,0644);
	if(fd<0){
		perror("open png");
		return -1;
	}
	a->file_fd=fd;
	memcpy(a->file_path,path,sizeof(a->file_path));
	return 0;
}

int send_png_service::decode_png(struct node *a,const char *s,size_t len){
	size_t i=0;
	while(i<len){
		if(a->st==ST_HEAD){
			size_t need=HEAD_SIZE-a->get_len;
			size_t take=len-i;
			if(take>need) take=need;

			memcpy(a->head+a->get_len,s+i,take);
			a->get_len+=take;
			i+=take;

			if(a->get_len<HEAD_SIZE) continue;

			/* 头收满，拆字段 */
			char t[NAME_LEN+1];

			memcpy(t,a->head,NAME_LEN);
			t[NAME_LEN]=0;
			size_t sl=strnlen(t,NAME_LEN);
			t[sl]=0;
			if(!name_ok(t)) return -1;
			memcpy(a->send_name,t,sl+1);

			memcpy(t,a->head+NAME_LEN,NAME_LEN);
			t[NAME_LEN]=0;
			memcpy(a->png_name,t,strnlen(t,NAME_LEN)+1);

			memcpy(a->png_time,a->head+NAME_LEN*2,TIME_LEN);
			a->png_time[TIME_LEN]=0;

			memcpy(a->png_size,a->head+NAME_LEN*2+TIME_LEN,SIZE_LEN);
			a->png_size[SIZE_LEN]=0;

			uint64_t sz;
			if(parse_size(a->png_size,&sz)<0){
				fprintf(stderr,"bad png_size\n");
				return -1;
			}
			a->png_expect=sz;

			if(open_png(a)<0) return -1;
			a->st=ST_BODY;
		}else{
			size_t remain=(size_t)(a->png_expect-a->png_recv);
			size_t take=len-i;
			if(take>remain) take=remain;

			if(take>0){
				size_t off=0;
				while(off<take){
					ssize_t w=write(a->file_fd,s+i+off,take-off);
					if(w>0){ off+=(size_t)w; continue; }
					if(w<0&&errno==EINTR) continue;
					perror("write png");
					return -1;
				}
				a->png_recv+=take;
				i+=take;
			}

			if(a->png_recv==a->png_expect){
				close(a->file_fd);
				a->file_fd=-1;
				return 1;                /* 1 = 整张图收完 */
			}
		}
	}
	return 0;                            /* 0 = 继续 */
}

void send_png_service::chuli_read(struct node *a){
	if(!a) return;

	char buff[8192];

	for(;;){
		ssize_t len=read(a->fd,buff,sizeof(buff));
		if(len>0){
			int r=decode_png(a,buff,(size_t)len);
			if(r<0){
				free_str(a);
				return;
			}
			if(r==1){
				const char ok[]="OK\n";
				ssize_t w=write(a->fd,ok,sizeof(ok)-1);   /* 尽力而为，失败也无所谓 */
				(void)w;
				free_str(a);
				return;
			}
			continue;
		}
		if(len==0){
			free_str(a);
			return;
		}
		if(errno==EINTR) continue;
		if(errno==EAGAIN||errno==EWOULDBLOCK) break;
		perror("read");
		free_str(a);
		return;
	}

	a->method=chuli_read;
	struct epoll_event ev;
	ev.events=EPOLLIN|EPOLLONESHOT;
	ev.data.ptr=a;
	if(epoll_ctl(epollfd,EPOLL_CTL_MOD,a->fd,&ev)<0){
		perror("epoll_ctl mod");
		free_str(a);
	}
}

