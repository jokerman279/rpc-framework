#!/bin/bash
# 批量建立长连接，测试服务端最大承载连接数
for i in $(seq 1 $1); do
    # 后台运行nc，保持连接不退出
    nc 127.0.0.1 8080 &
done
wait

