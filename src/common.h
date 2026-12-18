/*
 * common.h - small helpers shared by server, worker and client.
 *
 *   - TEAM: the team number; every job id starts with it (T12-1, T12-2, ...)
 *   - connect_to(): open a TCP connection to host:port
 *   - write_all(): one write is not one write; loop until everything is sent
 *   - reader_t: one read is not one message; buffer bytes and hand out
 *               whole lines (rd_line) or exactly n bytes (rd_exact)
 */
#ifndef COMMON_H
#define COMMON_H

#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

/* ===> Put YOUR team number here. Job ids become T<TEAM>-1, T<TEAM>-2, ... */
#define TEAM 18

#define MAX_LINE 8192   /* longest protocol line we accept            */
#define MAX_CMD  3800   /* longest command (journal lines are <= 4095) */

/* Mark a descriptor close-on-exec, so job processes never inherit it. */
static inline void set_cloexec(int fd)
{
    int fl = fcntl(fd, F_GETFD);
    if (fl >= 0)
        fcntl(fd, F_SETFD, fl | FD_CLOEXEC);
}

/* Write all n bytes, retrying on short writes and EINTR. 0 = ok, -1 = error. */
static inline int write_all(int fd, const void *buf, size_t n)
{
    const char *p = (const char *)buf;
    while (n > 0) {
        ssize_t w = write(fd, p, n);
        if (w < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        p += w;
        n -= (size_t)w;
    }
    return 0;
}

/* printf-style write of one protocol message. */
static inline int send_fmt(int fd, const char *fmt, ...)
{
    char line[MAX_LINE + 64];
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(line, sizeof line, fmt, ap);
    va_end(ap);
    if (n < 0 || (size_t)n >= sizeof line)
        return -1;
    return write_all(fd, line, (size_t)n);
}

/* Open a TCP connection to host:port. Returns the socket or -1. */
static inline int connect_to(const char *host, const char *port)
{
    struct addrinfo hints, *res, *ai;
    memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    if (getaddrinfo(host, port, &hints, &res) != 0)
        return -1;
    int fd = -1;
    for (ai = res; ai; ai = ai->ai_next) {
        fd = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (fd < 0)
            continue;
        if (connect(fd, ai->ai_addr, ai->ai_addrlen) == 0)
            break;
        close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    if (fd >= 0)
        set_cloexec(fd);
    return fd;
}

/* ---- buffered reader: whole lines and exact byte counts over a socket ---- */

typedef struct {
    int fd;
    char buf[MAX_LINE];
    size_t start, end;      /* unread bytes are buf[start..end) */
} reader_t;

static inline void rd_init(reader_t *r, int fd)
{
    r->fd = fd;
    r->start = r->end = 0;
}

/* Refill the buffer. Returns bytes read, 0 on EOF, -1 on error. */
static inline ssize_t rd_fill(reader_t *r)
{
    if (r->start > 0) {                      /* slide unread bytes to front */
        memmove(r->buf, r->buf + r->start, r->end - r->start);
        r->end -= r->start;
        r->start = 0;
    }
    if (r->end >= sizeof r->buf)
        return -1;                           /* line too long */
    size_t room = sizeof r->buf - r->end;
    for (;;) {
        ssize_t n = read(r->fd, &r->buf[r->end], room);
        if (n < 0 && errno == EINTR)
            continue;
        if (n > 0)
            r->end += (size_t)n;
        return n;
    }
}

/*
 * Read one line (without the '\n') into out.
 * Returns 1 with a line, 0 on EOF (a half line at EOF is dropped), -1 on error.
 */
static inline int rd_line(reader_t *r, char *out, size_t cap)
{
    for (;;) {
        char *nl = (char *)memchr(r->buf + r->start, '\n', r->end - r->start);
        if (nl) {
            size_t len = (size_t)(nl - (r->buf + r->start));
            if (len >= cap)
                return -1;
            memcpy(out, r->buf + r->start, len);
            out[len] = '\0';
            if (len > 0 && out[len - 1] == '\r')   /* tolerate nc/telnet */
                out[len - 1] = '\0';
            r->start += len + 1;
            return 1;
        }
        ssize_t n = rd_fill(r);
        if (n <= 0)
            return n == 0 ? 0 : -1;
    }
}

/*
 * Read exactly n bytes and pass them, chunk by chunk, to sink_fd
 * (sink_fd < 0 means: read and throw away). 0 = ok, -1 = EOF/error.
 */
static inline int rd_exact_to_fd(reader_t *r, size_t n, int sink_fd)
{
    while (n > 0) {
        if (r->start == r->end) {
            ssize_t got = rd_fill(r);
            if (got <= 0)
                return -1;
        }
        size_t take = r->end - r->start;
        if (take > n)
            take = n;
        if (sink_fd >= 0 && write_all(sink_fd, r->buf + r->start, take) < 0)
            sink_fd = -1;                    /* keep draining the socket */
        r->start += take;
        n -= take;
    }
    return 0;
}

#endif
