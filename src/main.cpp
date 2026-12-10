#include <arpa/inet.h>
#include <cerrno>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <memory>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <string>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>
#include <unordered_map>
#include <utility>

constexpr int kMaxEvents = 64;

struct UniqueFd {
    int fd = -1;
    UniqueFd() = default;
    explicit UniqueFd(int f) : fd(f) {}
    ~UniqueFd() { reset(); }
    UniqueFd(const UniqueFd&) = delete;
    UniqueFd& operator=(const UniqueFd&) = delete;
    UniqueFd(UniqueFd&& other) noexcept : fd(std::exchange(other.fd, -1)) {}
    UniqueFd& operator=(UniqueFd&& other) noexcept {
        if (this != &other) {
            reset(std::exchange(other.fd, -1));
        }
        return *this;
    }
    void reset(int next = -1) {
        if (fd >= 0) {
            close(fd);
        }
        fd = next;
    }
    int get() const { return fd; }
    explicit operator bool() const { return fd >= 0; }
};

struct Client {
    UniqueFd fd;
    uint32_t events = EPOLLIN;
    std::string rbuf;
    std::string wbuf;
    size_t wpos = 0;
    bool closed = false;

    explicit Client(UniqueFd f) : fd(std::move(f)) {}
};

using ClientMap = std::unordered_map<Client*, std::unique_ptr<Client>>;

static int set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) {
        return -1;
    }
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static int parse_port(int argc, char** argv) {
    if (argc < 2) {
        return 6379;
    }
    const char* arg = argv[1];
    if (std::strcmp(arg, "-p") == 0) {
        if (argc < 3) {
            return -1;
        }
        arg = argv[2];
    }
    char* end = nullptr;
    long port = std::strtol(arg, &end, 10);
    if (*arg == '\0' || *end != '\0' || port <= 0 || port > 65535) {
        return -1;
    }
    return static_cast<int>(port);
}

static UniqueFd create_listener(int port) {
    UniqueFd fd(socket(AF_INET, SOCK_STREAM, 0));
    if (!fd) {
        std::perror("socket");
        return {};
    }

    int opt = 1;
    if (setsockopt(fd.get(), SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        std::perror("setsockopt");
        return {};
    }
    if (set_nonblocking(fd.get()) < 0) {
        std::perror("fcntl");
        return {};
    }

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(static_cast<uint16_t>(port));

    if (bind(fd.get(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        std::perror("bind");
        return {};
    }
    if (listen(fd.get(), 511) < 0) {
        std::perror("listen");
        return {};
    }
    return fd;
}

static int update_client_events(int epfd, Client* c, uint32_t events) {
    if (c->events == events) {
        return 0;
    }
    epoll_event ev{};
    ev.events = events;
    ev.data.ptr = c;
    if (epoll_ctl(epfd, EPOLL_CTL_MOD, c->fd.get(), &ev) < 0) {
        return -1;
    }
    c->events = events;
    return 0;
}

static void close_client(int epfd, ClientMap& clients, Client* c) {
    if (c->fd) {
        epoll_ctl(epfd, EPOLL_CTL_DEL, c->fd.get(), nullptr);
        c->fd.reset();
    }
    c->closed = true;
    clients.erase(c);
}

static void flush_client(int epfd, Client* c) {
    while (c->wpos < c->wbuf.size()) {
        ssize_t n = write(c->fd.get(), c->wbuf.data() + c->wpos, c->wbuf.size() - c->wpos);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            }
            c->closed = true;
            return;
        }
        c->wpos += static_cast<size_t>(n);
    }

    if (c->wpos == c->wbuf.size()) {
        c->wbuf.clear();
        c->wpos = 0;
        if (update_client_events(epfd, c, EPOLLIN) < 0) {
            c->closed = true;
        }
    } else {
        if (c->wpos > 4096 && c->wpos > c->wbuf.size() / 2) {
            c->wbuf.erase(0, c->wpos);
            c->wpos = 0;
        }
        if (update_client_events(epfd, c, EPOLLIN | EPOLLOUT) < 0) {
            c->closed = true;
        }
    }
}

static void handle_read(int epfd, Client* c) {
    char buf[8192];
    for (;;) {
        ssize_t n = read(c->fd.get(), buf, sizeof(buf));
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            }
            c->closed = true;
            return;
        }
        if (n == 0) {
            c->closed = true;
            return;
        }
        c->rbuf.append(buf, static_cast<size_t>(n));
    }

    if (!c->rbuf.empty()) {
        c->wbuf.append(c->rbuf);
        c->rbuf.clear();
        flush_client(epfd, c);
    }
}

static void accept_clients(int epfd, int listen_fd, ClientMap& clients) {
    for (;;) {
        UniqueFd cfd(accept(listen_fd, nullptr, nullptr));
        if (!cfd) {
            if (errno == EINTR) {
                continue;
            }
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            }
            std::perror("accept");
            break;
        }
        if (set_nonblocking(cfd.get()) < 0) {
            continue;
        }
        int nodelay = 1;
        setsockopt(cfd.get(), IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(nodelay));

        auto client = std::make_unique<Client>(std::move(cfd));
        Client* raw = client.get();

        epoll_event ev{};
        ev.events = EPOLLIN;
        ev.data.ptr = raw;
        if (epoll_ctl(epfd, EPOLL_CTL_ADD, raw->fd.get(), &ev) < 0) {
            continue;
        }
        clients.emplace(raw, std::move(client));
    }
}

int main(int argc, char** argv) {
    std::signal(SIGPIPE, SIG_IGN);

    int port = parse_port(argc, argv);
    if (port < 0) {
        std::fprintf(stderr, "usage: %s [-p port | port]\n", argv[0]);
        return 1;
    }

    UniqueFd listen_fd = create_listener(port);
    if (!listen_fd) {
        return 1;
    }

    UniqueFd epfd(epoll_create1(0));
    if (!epfd) {
        std::perror("epoll_create1");
        return 1;
    }

    epoll_event listen_ev{};
    listen_ev.events = EPOLLIN;
    listen_ev.data.ptr = nullptr;
    if (epoll_ctl(epfd.get(), EPOLL_CTL_ADD, listen_fd.get(), &listen_ev) < 0) {
        std::perror("epoll_ctl");
        return 1;
    }

    std::printf("listening on port %d\n", port);
    std::fflush(stdout);

    ClientMap clients;
    epoll_event events[kMaxEvents];

    for (;;) {
        int nfds = epoll_wait(epfd.get(), events, kMaxEvents, -1);
        if (nfds < 0) {
            if (errno == EINTR) {
                continue;
            }
            std::perror("epoll_wait");
            break;
        }

        for (int i = 0; i < nfds; i++) {
            if (events[i].data.ptr == nullptr) {
                accept_clients(epfd.get(), listen_fd.get(), clients);
                continue;
            }

            auto* c = static_cast<Client*>(events[i].data.ptr);
            uint32_t rev = events[i].events;

            if (rev & (EPOLLERR | EPOLLHUP)) {
                close_client(epfd.get(), clients, c);
                continue;
            }
            if (rev & EPOLLIN) {
                handle_read(epfd.get(), c);
            }
            if (!c->closed && (rev & EPOLLOUT)) {
                flush_client(epfd.get(), c);
            }
            if (c->closed) {
                close_client(epfd.get(), clients, c);
            }
        }
    }
    return 0;
}
