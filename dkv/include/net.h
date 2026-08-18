// net.h - thin blocking-socket helpers plus a reusable connection object.
#pragma once
#include <string>
#include <cstring>
#include <cerrno>
#include <unistd.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/types.h>
#include "proto.h"

namespace dkv {

inline bool setNonBlocking(int fd) {
    int fl = fcntl(fd, F_GETFL, 0);
    return fl != -1 && fcntl(fd, F_SETFL, fl | O_NONBLOCK) != -1;
}
inline void setNoDelay(int fd) {
    int one = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
}

inline int listenOn(int port, int backlog = 1024) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    int one = 1;
    ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = INADDR_ANY;
    a.sin_port = htons(static_cast<uint16_t>(port));
    if (::bind(fd, reinterpret_cast<sockaddr*>(&a), sizeof(a)) < 0) { ::close(fd); return -1; }
    if (::listen(fd, backlog) < 0) { ::close(fd); return -1; }
    return fd;
}

inline int dialTcp(const std::string& host, int port, int timeout_ms = 1000) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_port   = htons(static_cast<uint16_t>(port));
    if (host == "localhost" || host == "127.0.0.1") a.sin_addr.s_addr = inet_addr("127.0.0.1");
    else {
        hostent* he = ::gethostbyname(host.c_str());
        if (!he) { ::close(fd); return -1; }
        std::memcpy(&a.sin_addr, he->h_addr, static_cast<size_t>(he->h_length));
    }
    timeval tv{ timeout_ms / 1000, (timeout_ms % 1000) * 1000 };
    ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    if (::connect(fd, reinterpret_cast<sockaddr*>(&a), sizeof(a)) < 0) { ::close(fd); return -1; }
    setNoDelay(fd);
    return fd;
}

inline bool writeAll(int fd, const char* p, size_t n) {
    while (n) {
        ssize_t w = ::send(fd, p, n, MSG_NOSIGNAL);
        if (w <= 0) { if (w < 0 && errno == EINTR) continue; return false; }
        p += w; n -= static_cast<size_t>(w);
    }
    return true;
}
inline bool readAll(int fd, char* p, size_t n) {
    while (n) {
        ssize_t r = ::recv(fd, p, n, 0);
        if (r <= 0) { if (r < 0 && errno == EINTR) continue; return false; }
        p += r; n -= static_cast<size_t>(r);
    }
    return true;
}
inline bool readLine(int fd, std::string& out) {
    out.clear();
    char c;
    while (true) {
        ssize_t r = ::recv(fd, &c, 1, 0);
        if (r <= 0) { if (r < 0 && errno == EINTR) continue; return false; }
        if (c == '\n') return true;
        out.push_back(c);
        if (out.size() > 4096) return false;   // header line sanity bound
    }
}

// A persistent client connection with request/response semantics.
class Conn {
public:
    Conn() = default;
    Conn(std::string host, int port) : host_(std::move(host)), port_(port) {}
    ~Conn() { close(); }
    Conn(const Conn&) = delete;
    Conn& operator=(const Conn&) = delete;

    bool connect(int timeout_ms = 1000) {
        close();
        fd_ = dialTcp(host_, port_, timeout_ms);
        return fd_ >= 0;
    }
    void close() { if (fd_ >= 0) { ::close(fd_); fd_ = -1; } }
    bool ok() const { return fd_ >= 0; }
    int  fd() const { return fd_; }

    // Send a request, read one response.  Reconnects once on a dead socket so
    // a transient failure does not permanently poison the pooled connection.
    bool call(const Msg& req, Msg& resp) {
        for (int attempt = 0; attempt < 2; ++attempt) {
            if (fd_ < 0 && !connect()) return false;
            std::string wire = req.encode();
            if (writeAll(fd_, wire.data(), wire.size()) && readResp(resp)) return true;
            close();
        }
        return false;
    }

    bool readResp(Msg& resp) {
        std::string line;
        if (!readLine(fd_, line)) return false;
        size_t plen = 0;
        if (!Msg::parseHeader(line, resp, plen)) return false;
        resp.payload.resize(plen);
        if (plen && !readAll(fd_, resp.payload.data(), plen)) return false;
        return true;
    }

private:
    std::string host_ = "127.0.0.1";
    int         port_ = 0;
    int         fd_   = -1;
};

// Server side: read one full framed message off a blocking fd.
inline bool recvMsg(int fd, Msg& m) {
    std::string line;
    if (!readLine(fd, line)) return false;
    size_t plen = 0;
    if (!Msg::parseHeader(line, m, plen)) return false;
    m.payload.resize(plen);
    if (plen && !readAll(fd, m.payload.data(), plen)) return false;
    return true;
}
inline bool sendMsg(int fd, const Msg& m) {
    std::string wire = m.encode();
    return writeAll(fd, wire.data(), wire.size());
}
inline Msg ok(const std::string& payload = "") { Msg m; m.verb = "OK"; m.payload = payload; return m; }
inline Msg err(const std::string& why)         { Msg m; m.verb = "ERR"; m.a1 = why; return m; }

} // namespace dkv
