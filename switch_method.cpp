#include "method_get.h"
#include<iostream>
using namespace std;
void method_change(int get){
	if(get=="SEND_PNG"){
		
	}
	if(get=="TO_UPER")
}
void all_service_start(int epollfd,int lfd,int ep_size,struct timeval timer){
	new send_png_service()->service_start(epollfd,lfd,ep_size,timer);
	new toupper_service()->service_start(epollfd,lfd,ep_size,timer);
}
