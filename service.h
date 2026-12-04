#ifndef SERVICE_H
#define SERVICE_H
#include "pool.h"
#include <sys/time.h>
void service_start(int p_epollfd,int p_lfd,int p_ep_size,struct timeval timer);

#endif 
