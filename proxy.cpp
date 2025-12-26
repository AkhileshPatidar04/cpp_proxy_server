#include <bits/stdc++.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netdb.h>
#include <unistd.h>
#include <arpa/inet.h>

using namespace std;

#define PORT "8080"
#define BACKLOG 50
#define BUF_SIZE 4096
#define THREADS 4
#define CACHE_CAPACITY 100

/* ===================== Utility ===================== */

void *get_in_addr(struct sockaddr *sa) {
    if (sa->sa_family == AF_INET)
        return &(((struct sockaddr_in *)sa)->sin_addr);
    return &(((struct sockaddr_in6 *)sa)->sin6_addr);
}

/* ===================== Cache ===================== */

struct CacheEntry {
    string response;
    time_t expiry;
};

class LRUCache {
    size_t capacity;
    list<string> lru;
    unordered_map<string, pair<list<string>::iterator, CacheEntry>> mp;
    mutex mtx;

public:
    LRUCache(size_t cap) : capacity(cap) {}

    bool get(const string &key, string &value) {
        lock_guard<mutex> lock(mtx);

        if (mp.find(key) == mp.end()) return false;
        if (time(nullptr) > mp[key].second.expiry) {
            lru.erase(mp[key].first);
            mp.erase(key);
            return false;
        }

        lru.splice(lru.begin(), lru, mp[key].first);
        value = mp[key].second.response;
        return true;
    }

    void put(const string &key, const string &value, int ttl = 60) {
        lock_guard<mutex> lock(mtx);

        if (mp.count(key)) {
            lru.erase(mp[key].first);
            mp.erase(key);
        }

        if (mp.size() >= capacity) {
            auto last = lru.back();
            lru.pop_back();
            mp.erase(last);
        }

        lru.push_front(key);
        mp[key] = {lru.begin(), {value, time(nullptr) + ttl}};
    }
};

/* ===================== Thread Pool ===================== */

queue<int> client_queue;
mutex queue_mtx;
condition_variable cv;

/* ===================== Networking ===================== */

int connect_to_server(const string &host, const string &port) {
    struct addrinfo hints{}, *servinfo, *p;
    int sockfd;

    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;

    if (getaddrinfo(host.c_str(), port.c_str(), &hints, &servinfo) != 0)
        return -1;

    for (p = servinfo; p; p = p->ai_next) {
        sockfd = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
        if (sockfd == -1) continue;

        if (connect(sockfd, p->ai_addr, p->ai_addrlen) == -1) {
            close(sockfd);
            continue;
        }
        break;
    }

    freeaddrinfo(servinfo);
    return p ? sockfd : -1;
}

string extract_host(const string &req) {
    size_t pos = req.find("Host:");
    if (pos == string::npos) return "";
    pos += 5;
    size_t end = req.find("\r\n", pos);
    string host = req.substr(pos, end - pos);
    host.erase(remove(host.begin(), host.end(), ' '), host.end());
    return host;
}

/* ===================== Worker ===================== */

void handle_client(int client_fd, LRUCache &cache) {
    char buf[BUF_SIZE];
    int bytes = recv(client_fd, buf, BUF_SIZE - 1, 0);
    if (bytes <= 0) {
        close(client_fd);
        return;
    }

    buf[bytes] = '\0';
    string request(buf);
    string cache_key = request;

    string cached_response;
    if (cache.get(cache_key, cached_response)) {
        send(client_fd, cached_response.c_str(), cached_response.size(), 0);
        close(client_fd);
        return;
    }

    string host = extract_host(request);
    if (host.empty()) {
        close(client_fd);
        return;
    }

    int server_fd = connect_to_server(host, "80");
    if (server_fd == -1) {
        close(client_fd);
        return;
    }

    send(server_fd, request.c_str(), request.size(), 0);

    string response;
    while ((bytes = recv(server_fd, buf, BUF_SIZE, 0)) > 0) {
        response.append(buf, bytes);
        send(client_fd, buf, bytes, 0);
    }

    cache.put(cache_key, response);
    close(server_fd);
    close(client_fd);
}

void worker(LRUCache &cache) {
    while (true) {
        int client_fd;
        {
            unique_lock<mutex> lock(queue_mtx);
            cv.wait(lock, [] { return !client_queue.empty(); });
            client_fd = client_queue.front();
            client_queue.pop();
        }
        handle_client(client_fd, cache);
    }
}

/* ===================== Main ===================== */

int main() {
    struct addrinfo hints{}, *servinfo, *p;
    int sockfd;

    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;

    getaddrinfo(NULL, PORT, &hints, &servinfo);

    for (p = servinfo; p; p = p->ai_next) {
        sockfd = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
        if (sockfd == -1) continue;

        int yes = 1;
        setsockopt(sockfd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(int));

        if (bind(sockfd, p->ai_addr, p->ai_addrlen) == -1) {
            close(sockfd);
            continue;
        }
        break;
    }

    freeaddrinfo(servinfo);
    listen(sockfd, BACKLOG);

    cout << "Proxy running on port 8080\n";

    LRUCache cache(CACHE_CAPACITY);
    vector<thread> pool;
    for (int i = 0; i < THREADS; i++)
        pool.emplace_back(worker, ref(cache));

    while (true) {
        struct sockaddr_storage their_addr;
        socklen_t sin_size = sizeof(their_addr);
        int new_fd = accept(sockfd, (struct sockaddr *)&their_addr, &sin_size);
        if (new_fd == -1) continue;

        {
            lock_guard<mutex> lock(queue_mtx);
            client_queue.push(new_fd);
        }
        cv.notify_one();
    }

    return 0;
}
