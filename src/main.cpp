#include "db.hpp"
#include "pool.hpp"
#include "resp.hpp"

#include <arpa/inet.h>
#include <cctype>
#include <cerrno>
#include <chrono>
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
#include <string_view>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <unordered_map>
#include <utility>
#include <vector>

constexpr int kMaxEvents = 64;

static volatile std::sig_atomic_t g_stop = 0;
static int g_stop_fd = -1;

static void handle_signal(int sig) {
    (void)sig;
    g_stop = 1;
    if (g_stop_fd >= 0) {
        uint64_t one = 1;
        ssize_t r = write(g_stop_fd, &one, sizeof(one));
        (void)r;
    }
}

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
    int inflight = 0;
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
    if (c->inflight > 0) {
        return;
    }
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

static bool iequals(std::string_view a, std::string_view b) {
    if (a.size() != b.size()) {
        return false;
    }
    for (size_t i = 0; i < a.size(); i++) {
        if (std::tolower(static_cast<unsigned char>(a[i])) !=
            std::tolower(static_cast<unsigned char>(b[i]))) {
            return false;
        }
    }
    return true;
}

static bool parse_double(const std::string& s, double& out) {
    if (s.empty()) {
        return false;
    }
    char* end = nullptr;
    errno = 0;
    double val = std::strtod(s.c_str(), &end);
    if (errno != 0 || *end != '\0' || val < 0.0) {
        return false;
    }
    out = val;
    return true;
}

static void submit_keys(Database& db, ThreadPool& pool, Client* c, std::vector<std::string>& args) {
    auto task = std::make_unique<Task>();
    task->client = c;
    task->args = std::move(args);
    task->fn = [&db](Task& t) {
        auto matched = db.keys(t.args[1]);
        append_array_hdr(t.reply, matched.size());
        for (const auto& k : matched) {
            append_bulk(t.reply, k);
        }
    };
    if (pool.submit(std::move(task))) {
        c->inflight++;
    } else {
        append_error(c->wbuf, "ERR server shutting down");
    }
}

static void submit_debug_sleep(ThreadPool& pool, Client* c, double seconds) {
    auto task = std::make_unique<Task>();
    task->client = c;
    task->fn = [seconds](Task& t) {
        std::this_thread::sleep_for(std::chrono::duration<double>(seconds));
        append_simple(t.reply, "OK");
    };
    if (pool.submit(std::move(task))) {
        c->inflight++;
    } else {
        append_error(c->wbuf, "ERR server shutting down");
    }
}

static void exec_command(Database& db, ThreadPool& pool, Client* c, std::vector<std::string>& args) {
    if (args.empty()) {
        return;
    }
    const std::string& op = args[0];

    if (iequals(op, "ping")) {
        if (args.size() == 1) {
            append_simple(c->wbuf, "PONG");
        } else if (args.size() == 2) {
            append_bulk(c->wbuf, args[1]);
        } else {
            append_error(c->wbuf, "ERR wrong number of arguments for 'ping' command");
        }
        return;
    }

    if (iequals(op, "get")) {
        if (args.size() != 2) {
            append_error(c->wbuf, "ERR wrong number of arguments for 'get' command");
            return;
        }
        std::string val;
        if (db.get(args[1], val)) {
            append_bulk(c->wbuf, val);
        } else {
            append_null(c->wbuf);
        }
        return;
    }

    if (iequals(op, "set")) {
        if (args.size() != 3) {
            append_error(c->wbuf, "ERR wrong number of arguments for 'set' command");
            return;
        }
        db.set(std::move(args[1]), std::move(args[2]));
        append_simple(c->wbuf, "OK");
        return;
    }

    if (iequals(op, "del")) {
        if (args.size() < 2) {
            append_error(c->wbuf, "ERR wrong number of arguments for 'del' command");
            return;
        }
        long long deleted = 0;
        for (size_t i = 1; i < args.size(); i++) {
            if (db.del(args[i])) {
                deleted++;
            }
        }
        append_int(c->wbuf, deleted);
        return;
    }

    if (iequals(op, "keys")) {
        if (args.size() != 2) {
            append_error(c->wbuf, "ERR wrong number of arguments for 'keys' command");
            return;
        }
        submit_keys(db, pool, c, args);
        return;
    }

    if (iequals(op, "debug") && args.size() >= 2 && iequals(args[1], "sleep")) {
        if (args.size() != 3) {
            append_error(c->wbuf, "ERR wrong number of arguments for 'debug sleep' command");
            return;
        }
        double seconds = 0.0;
        if (!parse_double(args[2], seconds)) {
            append_error(c->wbuf, "ERR invalid sleep duration");
            return;
        }
        submit_debug_sleep(pool, c, seconds);
        return;
    }

    append_error(c->wbuf, "ERR unknown command '" + op.substr(0, 64) + "'");
}

static void process_client_input(int epfd, Database& db, ThreadPool& pool, Client* c) {
    size_t rpos = 0;
    std::vector<std::string> args;
    while (c->inflight == 0 && rpos < c->rbuf.size()) {
        size_t consumed = 0;
        std::string_view view(c->rbuf.data() + rpos, c->rbuf.size() - rpos);
        ParseStatus st = parse_resp(view, consumed, args);
        if (st == ParseStatus::Incomplete) {
            break;
        }
        if (st == ParseStatus::Error) {
            append_error(c->wbuf, "ERR protocol error");
            flush_client(epfd, c);
            c->closed = true;
            return;
        }
        exec_command(db, pool, c, args);
        rpos += consumed;
    }

    if (rpos > 0) {
        c->rbuf.erase(0, rpos);
    }
    if (c->wpos < c->wbuf.size()) {
        flush_client(epfd, c);
    }
}

static void handle_read(int epfd, Database& db, ThreadPool& pool, Client* c) {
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

    process_client_input(epfd, db, pool, c);
}

static void handle_completions(int epfd, Database& db, ThreadPool& pool, ClientMap& clients,
                               bool shutting_down) {
    uint64_t val = 0;
    for (;;) {
        ssize_t n = read(pool.event_fd(), &val, sizeof(val));
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            break;
        }
        if (n == 0) {
            break;
        }
    }

    auto done = pool.drain_done();
    for (auto& task : done) {
        auto* c = static_cast<Client*>(task->client);
        if (!c) {
            continue;
        }
        c->inflight--;
        if (c->closed) {
            if (c->inflight == 0) {
                clients.erase(c);
            }
            continue;
        }
        c->wbuf.append(task->reply);
        flush_client(epfd, c);
        if (!shutting_down && !c->closed && c->inflight == 0 && !c->rbuf.empty()) {
            process_client_input(epfd, db, pool, c);
        }
        if (c->closed) {
            close_client(epfd, clients, c);
        }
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

    UniqueFd stop_fd(eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC));
    if (!stop_fd) {
        std::perror("eventfd");
        return 1;
    }
    g_stop_fd = stop_fd.get();

    struct sigaction sa{};
    sa.sa_handler = handle_signal;
    sigemptyset(&sa.sa_mask);
    if (sigaction(SIGINT, &sa, nullptr) < 0 || sigaction(SIGTERM, &sa, nullptr) < 0) {
        std::perror("sigaction");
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

    ThreadPool pool;
    if (!pool.init()) {
        std::fprintf(stderr, "failed to initialize thread pool\n");
        return 1;
    }

    epoll_event listen_ev{};
    listen_ev.events = EPOLLIN;
    listen_ev.data.ptr = nullptr;
    if (epoll_ctl(epfd.get(), EPOLL_CTL_ADD, listen_fd.get(), &listen_ev) < 0) {
        std::perror("epoll_ctl");
        return 1;
    }

    epoll_event pool_ev{};
    pool_ev.events = EPOLLIN;
    pool_ev.data.ptr = &pool;
    if (epoll_ctl(epfd.get(), EPOLL_CTL_ADD, pool.event_fd(), &pool_ev) < 0) {
        std::perror("epoll_ctl");
        return 1;
    }

    epoll_event stop_ev{};
    stop_ev.events = EPOLLIN;
    stop_ev.data.ptr = &g_stop_fd;
    if (epoll_ctl(epfd.get(), EPOLL_CTL_ADD, stop_fd.get(), &stop_ev) < 0) {
        std::perror("epoll_ctl");
        return 1;
    }

    std::printf("listening on port %d\n", port);
    std::fflush(stdout);

    Database db;
    ClientMap clients;
    epoll_event events[kMaxEvents];

    while (!g_stop) {
        int nfds = epoll_wait(epfd.get(), events, kMaxEvents, -1);
        if (nfds < 0) {
            if (errno == EINTR) {
                continue;
            }
            std::perror("epoll_wait");
            break;
        }

        for (int i = 0; i < nfds; i++) {
            if (events[i].data.ptr == &g_stop_fd) {
                uint64_t v = 0;
                while (read(stop_fd.get(), &v, sizeof(v)) == sizeof(v)) {}
                break;
            }
            if (events[i].data.ptr == nullptr) {
                accept_clients(epfd.get(), listen_fd.get(), clients);
                continue;
            }
            if (events[i].data.ptr == &pool) {
                handle_completions(epfd.get(), db, pool, clients, false);
                continue;
            }

            auto* c = static_cast<Client*>(events[i].data.ptr);
            uint32_t rev = events[i].events;

            if (rev & (EPOLLERR | EPOLLHUP)) {
                close_client(epfd.get(), clients, c);
                continue;
            }
            if (rev & EPOLLIN) {
                handle_read(epfd.get(), db, pool, c);
            }
            if (!c->closed && (rev & EPOLLOUT)) {
                flush_client(epfd.get(), c);
            }
            if (c->closed) {
                close_client(epfd.get(), clients, c);
            }
        }
    }

    epoll_ctl(epfd.get(), EPOLL_CTL_DEL, listen_fd.get(), nullptr);
    listen_fd.reset();

    pool.stop_workers();
    handle_completions(epfd.get(), db, pool, clients, true);
    clients.clear();
    pool.shutdown();
    g_stop_fd = -1;
    return 0;
}
