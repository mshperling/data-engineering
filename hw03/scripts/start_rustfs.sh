#!/bin/bash
# RustFS на 8 папках-дисках (как в ДЗ №2). Для одной физической машины нужен bypass проверки дисков.
LAB=${LAB:-$HOME/rustfs-lab}
mkdir -p "$LAB" && cd "$LAB"
for i in 1 2 3 4 5 6 7 8; do mkdir -p disk$i; done
RUSTFS_UNSAFE_BYPASS_DISK_CHECK=true RUSTFS_ACCESS_KEY=rustfsadmin RUSTFS_SECRET_KEY=rustfsadmin \
  setsid nohup rustfs server --address :9000 --console-enable "$LAB"/disk{1...8} > server.log 2>&1 &
sleep 8 && curl -s -o /dev/null -w "health %{http_code}\n" http://127.0.0.1:9000/health
