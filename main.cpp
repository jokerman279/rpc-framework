#include "service.h"
#include <fcntl.h>
#include <iostream>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/time.h>
#include <sys/epoll.h>
using namespace std;
void sys_error(const char* s){
	perror(s);
	exit(0);
}
int main(){

	struct sockaddr_in ser_addr;

	int lfd=socket(AF_INET,SOCK_STREAM,0);
	if(lfd==-1){
		sys_error("socker error");
	}
	int opt=1;
	setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

	ser_addr.sin_family=AF_INET;
	ser_addr.sin_port=htons(8080);

	int er=inet_pton(AF_INET,"127.0.0.1",&ser_addr.sin_addr.s_addr);
	if(er==0){
		cout<<"NO EXIT"<<endl;
	}
	if(er==-1){
		sys_error("chang pton error");
	}
	er=bind(lfd,(sockaddr *)&ser_addr,sizeof(sockaddr_in));
	if(er==-1){
		sys_error("bind error");
	}

	er=listen(lfd,128);
	if(er==-1){
		sys_error("listen error");
	}

	struct timeval t;
	t.tv_sec=-1;
	int epollfd=epoll_create(1024);
	thread_start();
	service_start(epollfd,lfd,1024,t);
	reactor_start();
	while(1){
		pause();
	}
	close(lfd);
	return 0;
}

