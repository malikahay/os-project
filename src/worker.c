/*
 * worker.c - runs jobs for the server.
 *
 *   ./worker <server-host> <server-port> [K]
 *
 * Main thread  : reads RUN / CANCEL lines from the server.
 * run_job()    : THE one place that calls fork(). The child gets its own
 *                process group, sends stdout+stderr into a pipe and execs
 *                /bin/sh -c "<command>".
 * monitor thread (one per job): collects the output, enforces the timeout,
 *                waits for the child (no zombies) and sends the RESULT.
 * signal thread: SIGTERM -> kill all jobs, reap them, report, exit.
 *
 * Why a job was killed is remembered in slot->reason, because waitpid()
 * only says "killed by signal 9" for a timeout, a cancel and a kill by
 * somebody else alike.
 */
#include "common.h"

#include <poll.h>
#include <pthread.h>
#include <sys/time.h>
#include <sys/wait.h>
#include <time.h>

#define MAX_K 64

enum { REASON_NONE = 0, REASON_TIMEOUT, REASON_CANCEL };

typedef struct {
    int   used;
    char  id[32];
    pid_t pid;          /* also the process group id of the job */
    int   reason;
    int   timeout;
    int   rfd;          /* read end of the output pipe */
} slot_t;

static slot_t slots[MAX_K];
static int    K = 1;
static int    server_fd = -1;
static int    active;          /* monitor threads still running */
static int    shutting;

static pthread_mutex_t WM   = PTHREAD_MUTEX_INITIALIZER;  /* slots, active, shutting */
static pthread_cond_t  WC   = PTHREAD_COND_INITIALIZER;
static pthread_mutex_t SEND = PTHREAD_MUTEX_INITIALIZER;  /* one message at a time  */

static void logf_(const char *fmt, ...)
{
    va_list ap;
    va_start(ap, fmt);
    printf("worker: ");
    vprintf(fmt, ap);
    printf("\n");
    va_end(ap);
    fflush(stdout);
}

static double now_sec(void)
{
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return tv.tv_sec + tv.tv_usec / 1e6;
}

/* ---------------------------------------------------------------- monitor */

static void *monitor(void *arg)
{
    slot_t *s = arg;
    pid_t pid = s->pid;
    int rfd = s->rfd;
    char id[32];
    snprintf(id, sizeof id, "%s", s->id);

    double deadline = now_sec() + s->timeout;
    size_t cap = 4096, len = 0;
    char *out = malloc(cap);
    int eof = 0, exited = 0, timed_out = 0, status = 0;
    double exit_time = 0;

    for (;;) {
        /* 1. collect output (wait at most 50 ms) */
        if (!eof) {
            struct pollfd p = { .fd = rfd, .events = POLLIN };
            if (poll(&p, 1, 50) > 0) {
                if (len + 4096 > cap) {
                    cap *= 2;
                    out = realloc(out, cap);
                }
                ssize_t n = read(rfd, out + len, cap - len);
                if (n > 0)
                    len += (size_t)n;
                else if (n == 0 || errno != EINTR)
                    eof = 1;
            }
        } else if (!exited) {
            usleep(50000);
        }

        /* 2. has the shell finished? Look without reaping (WNOWAIT), so the
         *    process group id cannot be reused while we kill leftovers. */
        if (!exited) {
            siginfo_t si;
            memset(&si, 0, sizeof si);
            if (waitid(P_PID, pid, &si, WEXITED | WNOHANG | WNOWAIT) == 0 && si.si_pid == pid) {
                kill(-pid, SIGKILL);           /* anything the job left behind */
                waitpid(pid, &status, 0);      /* reap: no zombie */
                exited = 1;
                exit_time = now_sec();
            }
        }

        /* 3. timeout: remember WHY first, then kill the whole group.
         *    sh -c "sleep 100" is two processes; -pid reaches both. */
        if (!exited && !timed_out && now_sec() >= deadline) {
            pthread_mutex_lock(&WM);
            if (s->reason == REASON_NONE)
                s->reason = REASON_TIMEOUT;
            pthread_mutex_unlock(&WM);
            kill(-pid, SIGKILL);
            timed_out = 1;
        }

        /* 4. done when the shell is reaped and the pipe is drained
         *    (give up draining after 1 s if something escaped the group) */
        if (exited && (eof || now_sec() - exit_time > 1.0))
            break;
    }
    close(rfd);

    /* 5. decide the honest final state */
    char state[48];
    pthread_mutex_lock(&WM);
    int reason = s->reason;
    pthread_mutex_unlock(&WM);
    if (reason == REASON_TIMEOUT)
        snprintf(state, sizeof state, "KILLED TIMEOUT");
    else if (reason == REASON_CANCEL)
        snprintf(state, sizeof state, "CANCELLED");
    else if (WIFEXITED(status))
        snprintf(state, sizeof state, "DONE %d", WEXITSTATUS(status));
    else if (WIFSIGNALED(status))
        snprintf(state, sizeof state, "KILLED SIGNAL %d", WTERMSIG(status));
    else
        snprintf(state, sizeof state, "KILLED SIGNAL 0");

    /* 6. report: RESULT <id> <len> <state>\n<len bytes>. Best effort: if the
     *    server is gone the write simply fails (SIGPIPE is ignored). */
    pthread_mutex_lock(&SEND);
    if (send_fmt(server_fd, "RESULT %s %zu %s\n", id, len, state) == 0)
        write_all(server_fd, out, len);
    pthread_mutex_unlock(&SEND);
    logf_("%s finished: %s (%zu bytes of output)", id, state, len);
    free(out);

    pthread_mutex_lock(&WM);
    s->used = 0;
    active--;
    pthread_cond_broadcast(&WC);
    pthread_mutex_unlock(&WM);
    return NULL;
}

/* ---------------------------------------------------------------- run_job
 * The ONLY function that calls fork(). Caller holds WM.
 */
static void run_job(const char *id, int timeout, const char *cmd)
{
    slot_t *s = NULL;
    for (int i = 0; i < MAX_K; i++)
        if (!slots[i].used) {
            s = &slots[i];
            break;
        }
    int p[2];
    if (!s || pipe(p) < 0) {
        logf_("cannot start %s (no slot or no pipe)", id);
        pthread_mutex_lock(&SEND);
        send_fmt(server_fd, "RESULT %s 0 KILLED SIGNAL 0\n", id);
        pthread_mutex_unlock(&SEND);
        return;
    }
    set_cloexec(p[0]);
    set_cloexec(p[1]);

    pid_t pid = fork();
    if (pid < 0) {
        close(p[0]);
        close(p[1]);
        pthread_mutex_lock(&SEND);
        send_fmt(server_fd, "RESULT %s 0 KILLED SIGNAL 0\n", id);
        pthread_mutex_unlock(&SEND);
        return;
    }
    if (pid == 0) {
        /* child: only async-signal-safe calls until exec */
        setpgid(0, 0);                         /* own group: kill(-pid) gets all */
        sigset_t none;
        sigemptyset(&none);
        sigprocmask(SIG_SETMASK, &none, NULL); /* undo the worker's blocked mask */
        signal(SIGPIPE, SIG_DFL);              /* ignored signals survive exec   */
        int dn = open("/dev/null", O_RDONLY);
        if (dn >= 0) {
            dup2(dn, 0);
            close(dn);
        }
        dup2(p[1], 1);                         /* stdout -> pipe */
        dup2(p[1], 2);                         /* stderr -> pipe ("No such file") */
        /* p[0], p[1] and the server socket are close-on-exec */
        execl("/bin/sh", "sh", "-c", cmd, (char *)NULL);
        _exit(127);
    }
    setpgid(pid, pid);                         /* same, from the parent: no race */
    close(p[1]);                               /* closing rule: parent only reads */

    s->used = 1;
    snprintf(s->id, sizeof s->id, "%s", id);
    s->pid = pid;
    s->reason = REASON_NONE;
    s->timeout = timeout;
    s->rfd = p[0];
    active++;

    pthread_t t;
    pthread_create(&t, NULL, monitor, s);
    pthread_detach(t);
    logf_("running %s (pid %d, timeout %d s): %s", id, (int)pid, timeout, cmd);
}

static void cancel_job(const char *id)
{
    for (int i = 0; i < MAX_K; i++) {
        slot_t *s = &slots[i];
        if (s->used && strcmp(s->id, id) == 0) {
            if (s->reason == REASON_NONE)
                s->reason = REASON_CANCEL;     /* remember why, then kill */
            kill(-s->pid, SIGKILL);
            logf_("cancel %s: killed process group %d", id, (int)s->pid);
            return;
        }
    }
}

/* ---------------------------------------------------------------- shutdown
 * Kill every running job, let the monitors reap and report them
 * (KILLED SIGNAL 9), then exit - within 2 s, server reachable or not.
 */
static void shutdown_worker(const char *why)
{
    pthread_mutex_lock(&WM);
    if (shutting) {
        pthread_mutex_unlock(&WM);
        return;
    }
    shutting = 1;
    int n = 0;
    for (int i = 0; i < MAX_K; i++)
        if (slots[i].used) {
            kill(-slots[i].pid, SIGKILL);
            n++;
        }
    logf_("%s: killing %d running job(s)", why, n);

    struct timespec until;
    clock_gettime(CLOCK_REALTIME, &until);
    until.tv_sec += 1;
    until.tv_nsec += 500000000L;               /* wait at most 1.5 s */
    if (until.tv_nsec >= 1000000000L) {
        until.tv_sec++;
        until.tv_nsec -= 1000000000L;
    }
    while (active > 0)
        if (pthread_cond_timedwait(&WC, &WM, &until) != 0)
            break;
    pthread_mutex_unlock(&WM);
    logf_("exiting");
    fflush(stdout);
    _exit(0);
}

static void *signal_thread(void *arg)
{
    sigset_t *set = arg;
    int sig;
    sigwait(set, &sig);
    shutdown_worker(sig == SIGTERM ? "got SIGTERM" : "got SIGINT");
    return NULL;
}

/* ---------------------------------------------------------------- main */

int main(int argc, char **argv)
{
    if (argc < 3 || argc > 4) {
        fprintf(stderr, "usage: %s <server-host> <server-port> [K]\n", argv[0]);
        return 1;
    }
    if (argc == 4) {
        K = atoi(argv[3]);
        if (K < 1 || K > MAX_K) {
            fprintf(stderr, "worker: K must be 1..%d\n", MAX_K);
            return 1;
        }
    }
    setvbuf(stdout, NULL, _IOLBF, 0);
    signal(SIGPIPE, SIG_IGN);

    static sigset_t set;
    sigemptyset(&set);
    sigaddset(&set, SIGTERM);
    sigaddset(&set, SIGINT);
    pthread_sigmask(SIG_BLOCK, &set, NULL);

    server_fd = connect_to(argv[1], argv[2]);
    if (server_fd < 0) {
        fprintf(stderr, "worker: cannot connect to %s:%s\n", argv[1], argv[2]);
        return 3;
    }
    send_fmt(server_fd, "HELLO %d\n", K);
    printf("worker: connected to %s:%s, K=%d\n", argv[1], argv[2], K);

    pthread_t t;
    pthread_create(&t, NULL, signal_thread, &set);
    pthread_detach(t);

    reader_t r;
    rd_init(&r, server_fd);
    char line[MAX_LINE];
    while (rd_line(&r, line, sizeof line) == 1) {
        char id[32];
        int timeout, off = 0;
        pthread_mutex_lock(&WM);
        if (!shutting) {
            if (sscanf(line, "RUN %31s %d %n", id, &timeout, &off) >= 2 && off > 0)
                run_job(id, timeout, line + off);
            else if (sscanf(line, "CANCEL %31s", id) == 1)
                cancel_job(id);
            else
                logf_("unknown message: %s", line);
        }
        pthread_mutex_unlock(&WM);
    }
    /* The server closed the connection (or died): no jobs without a server. */
    shutdown_worker("server connection closed");
    return 0;
}
