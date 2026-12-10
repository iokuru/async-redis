#include <arpa/inet.h>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>
#include <utility>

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

int main(int argc, char** argv) {
    int port = parse_port(argc, argv);
    if (port < 0) {
        std::fprintf(stderr, "usage: %s [-p port | port]\n", argv[0]);
        return 1;
    }

    UniqueFd listen_fd = create_listener(port);
    if (!listen_fd) {
        return 1;
    }

    std::printf("listening on port %d\n", port);
    std::fflush(stdout);

    for (;;) {
        int cfd = accept(listen_fd.get(), nullptr, nullptr);
        if (cfd < 0) {
            if (errno == EINTR) {
                continue;
            }
            std::perror("accept");
            break;
        }
        close(cfd);
    }
    return 0;
}
