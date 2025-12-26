# C++ HTTP Proxy Server

Multithreaded HTTP proxy server built using POSIX sockets (Beej's guide style).

## Features
- Thread pool
- LRU cache with TTL
- HTTP request forwarding

## Build
```bash
g++ proxy.cpp -o proxy -pthread
