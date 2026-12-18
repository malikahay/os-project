/*
 * client.c - one request, one answer, exit.
 *
 *   ./client <server-host> <server-port> submit "<command>" <timeout> [priority]
 *   ./client <server-host> <server-port> status <id>
 *   ./client <server-host> <server-port> cancel <id>
 *   ./client <server-host> <server-port> fetch  <id>
 *
 * Exit codes: 0 ok, 1 refused (already finished / not finished / bad use),
 *             2 unknown id, 3 cannot reach the server.
 */
#include "common.h"

static int usage(void)
{
    fprintf(stderr,
            "usage: client <host> <port> submit \"<command>\" <timeout> [priority]\n"
            "       client <host> <port> status|cancel|fetch <id>\n");
    return 1;
}

/* strict integer parse */
static int parse_int(const char *s, int *out)
{
    char *end;
    long v = strtol(s, &end, 10);
    if (*s == '\0' || *end != '\0')
        return -1;
    *out = (int)v;
    return 0;
}

int main(int argc, char **argv)
{
    signal(SIGPIPE, SIG_IGN);
    if (argc < 5)
        return usage();
    const char *host = argv[1], *port = argv[2], *verb = argv[3];

    char req[MAX_LINE];
    int is_fetch = 0;
    if (strcmp(verb, "submit") == 0) {
        int timeout, prio = 0;
        if (argc < 6 || argc > 7)
            return usage();
        const char *cmd = argv[4];
        if (parse_int(argv[5], &timeout) < 0 || timeout < 1) {
            fprintf(stderr, "client: timeout must be a whole number of seconds, at least 1\n");
            return 1;
        }
        if (argc == 7 && (parse_int(argv[6], &prio) < 0 || prio < 0 || prio > 9)) {
            fprintf(stderr, "client: priority must be 0..9\n");
            return 1;
        }
        if (cmd[0] == '\0' || strchr(cmd, '\n') || strlen(cmd) > MAX_CMD) {
            fprintf(stderr, "client: command must be one non-empty line of at most %d bytes\n", MAX_CMD);
            return 1;
        }
        snprintf(req, sizeof req, "SUBMIT %d %d %s\n", timeout, prio, cmd);
    } else if (strcmp(verb, "status") == 0 || strcmp(verb, "cancel") == 0 ||
               strcmp(verb, "fetch") == 0) {
        if (argc != 5 || strlen(argv[4]) > 60 || strchr(argv[4], ' ') || strchr(argv[4], '\n'))
            return usage();
        is_fetch = strcmp(verb, "fetch") == 0;
        snprintf(req, sizeof req, "%s %s\n",
                 verb[0] == 's' ? "STATUS" : verb[0] == 'c' ? "CANCEL" : "FETCH", argv[4]);
    } else {
        return usage();
    }

    int fd = connect_to(host, port);
    if (fd < 0) {
        fprintf(stderr, "client: cannot connect to %s:%s\n", host, port);
        return 3;
    }
    if (write_all(fd, req, strlen(req)) < 0) {
        fprintf(stderr, "client: cannot send to %s:%s\n", host, port);
        return 3;
    }

    reader_t r;
    rd_init(&r, fd);
    char line[MAX_LINE];
    if (rd_line(&r, line, sizeof line) != 1) {
        fprintf(stderr, "client: server closed the connection\n");
        return 3;
    }

    int rc;
    if (strncmp(line, "OK ", 3) == 0) {
        printf("%s\n", line + 3);
        rc = 0;
    } else if (strncmp(line, "NO ", 3) == 0) {
        int code = 1, off = 0;
        sscanf(line, "NO %d %n", &code, &off);
        /* fetch of an unfinished job: nothing on stdout, message on stderr */
        fprintf(is_fetch && code == 1 ? stderr : stdout, "%s\n", line + off);
        rc = code;
    } else if (strncmp(line, "DATA ", 5) == 0) {
        long len = atol(line + 5);
        fflush(stdout);
        /* byte for byte, nothing added */
        rc = rd_exact_to_fd(&r, (size_t)len, 1) == 0 ? 0 : 3;
        if (rc)
            fprintf(stderr, "client: output cut short\n");
    } else {
        fprintf(stderr, "client: %s\n", strncmp(line, "ERR ", 4) == 0 ? line + 4 : line);
        rc = 1;
    }
    close(fd);
    return rc;
}
