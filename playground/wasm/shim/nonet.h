// A browser has no sockets. These always fail, so FlexQL uses its own in-process mode.
#pragma once
#include <errno.h>
#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>
#include <sys/time.h>
#include <sys/uio.h>
typedef unsigned nn_len;
#define socklen_t nn_len
struct sockaddr { unsigned short sa_family; char sa_data[14]; };
struct in_addr { uint32_t s_addr; };
struct sockaddr_in { unsigned short sin_family; unsigned short sin_port; struct in_addr sin_addr; char z[8]; };
struct sockaddr_un { unsigned short sun_family; char sun_path[108]; };
struct msghdr { void* msg_name; nn_len msg_namelen; struct iovec* msg_iov; int msg_iovlen; void* msg_control; nn_len msg_controllen; int msg_flags; };
struct pollfd { int fd; short events; short revents; };
#define POLLIN 1
#define POLLOUT 4
#define POLLERR 8
#define POLLHUP 16
#define POLLNVAL 32
#define AF_UNIX 1
#define AF_INET 2
#define SOCK_STREAM 1
#define SOL_SOCKET 1
#define SO_ERROR 4
#define SO_RCVTIMEO 20
#define SO_SNDTIMEO 21
#define SO_RCVBUF 8
#define SO_SNDBUF 7
#define IPPROTO_TCP 6
#define TCP_NODELAY 1
#define MSG_DONTWAIT 0x40
#define MSG_NOSIGNAL 0x4000
#define MSG_WAITALL 0x100
#define MSG_MORE 0x8000
#define SHUT_RDWR 2
static inline int nn_fail() { errno = ENOTSUP; return -1; }
static inline int socket(int, int, int) { return nn_fail(); }
static inline int connect(int, const struct sockaddr*, nn_len) { return nn_fail(); }
static inline int setsockopt(int, int, int, const void*, nn_len) { return nn_fail(); }
static inline int getsockopt(int, int, int, void*, nn_len*) { return nn_fail(); }
static inline ssize_t send(int, const void*, size_t, int) { return nn_fail(); }
static inline ssize_t recv(int, void*, size_t, int) { return nn_fail(); }
static inline ssize_t sendmsg(int, const struct msghdr*, int) { return nn_fail(); }
static inline int shutdown(int, int) { return nn_fail(); }
static inline int poll(struct pollfd*, unsigned, int) { return nn_fail(); }
static inline uint16_t htons(uint16_t v) { return (uint16_t)(v << 8 | v >> 8); }
static inline int inet_pton(int, const char*, void*) { return 0; }
static inline uint32_t htonl(uint32_t v) { return __builtin_bswap32(v); }
static inline uint32_t ntohl(uint32_t v) { return __builtin_bswap32(v); }
