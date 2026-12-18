/*
 * server.c - the job runner's server.
 *
 *   ./server <port>
 *
 * Threads:
 *   main        accept() loop; one detached thread per connection
 *   conn        reads the first line: "HELLO <K>" -> worker connection,
 *               anything else -> one client request, one answer, close
 *   dispatcher  waits on a condition variable until there is a QUEUED job
 *               AND a worker with a free slot, asks the policy which job,
 *               and sends it ("K slots per worker is the limit pattern")
 *   signals     sigwait() for SIGTERM/SIGINT -> clean shutdown
 *
 * All job and worker state is protected by ONE mutex (M).
 *
 * Durability (Part 2): every change of a job goes through record():
 *     1. the line is appended to jobs.log and fsync'ed (journal_append)
 *     2. apply() changes the table from that same line
 *     3. only then the caller answers the client / sends to the worker
 * At start, the journal is replayed with apply() alone.
 */
#include "common.h"
#include "journal.h"

#include <netinet/in.h>
#include <pthread.h>
#include <sys/stat.h>
#include <time.h>

#define JOURNAL_PATH "jobs.log"
#define OUT_DIR      "out"

/* ---------------------------------------------------------------- tables */

typedef struct {
    int  num;              /* T12-<num>                              */
    char id[32];
    int  timeout;          /* seconds, >= 1                          */
    int  prio;             /* 0..9, 9 is the highest                 */
    long submitted;        /* epoch seconds                          */
    long queued_at;        /* when it last became QUEUED (for aging) */
    char *cmd;
    char state[48];        /* QUEUED, RUNNING, DONE 0, KILLED TIMEOUT,
                              KILLED SIGNAL 9, CANCELLED              */
    int  worker;           /* worker id while RUNNING, else -1       */
} job_t;

typedef struct {
    int id;
    int fd;
    int k;                 /* slots, from HELLO                      */
    int running;           /* jobs sent and not yet reported         */
    int alive;
} worker_t;

static job_t   **jobs;     /* jobs[num-1]                            */
static int       njobs, capjobs;
static int       next_num = 1;

static worker_t **workers;
static int        nworkers, capworkers;

static pthread_mutex_t M = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  C = PTHREAD_COND_INITIALIZER;   /* "something changed" */

static int journal_fd = -1;
static int listen_fd  = -1;

/* ---------------------------------------------------------------- policy */

enum { POL_FIFO, POL_SJF, POL_PRIORITY };
static int policy = POL_PRIORITY;
static const char *policy_name[] = { "fifo", "sjf", "priority" };

#define AGING_STEP_SEC  10   /* priority: +1 effective priority per 10 s waited */
#define SJF_STARVE_SEC  30   /* sjf: a job waiting 30 s jumps to the front      */

/* ---------------------------------------------------------------- helpers */

static void logf_(const char *fmt, ...)
{
    va_list ap;
    va_start(ap, fmt);
    printf("server: ");
    vprintf(fmt, ap);
    printf("\n");
    va_end(ap);
    fflush(stdout);
}

static int is_final(const job_t *j)
{
    return strncmp(j->state, "DONE", 4) == 0 ||
           strncmp(j->state, "KILLED", 6) == 0 ||
           strcmp(j->state, "CANCELLED") == 0;
}

static int is_state(const job_t *j, const char *s) { return strcmp(j->state, s) == 0; }

/* "T12-7" -> job, or NULL when this server never issued that id. */
static job_t *find_job(const char *id)
{
    int team, num, used = 0;
    if (sscanf(id, "T%d-%d%n", &team, &num, &used) != 2 || id[used] != '\0')
        return NULL;
    if (team != TEAM || num < 1 || num > njobs)
        return NULL;
    return jobs[num - 1];
}

static worker_t *find_worker(int id)
{
    for (int i = 0; i < nworkers; i++)
        if (workers[i]->id == id)
            return workers[i];
    return NULL;
}

static void out_path(char *buf, size_t n, const char *id, int tmp)
{
    snprintf(buf, n, OUT_DIR "/%s%s", id, tmp ? ".tmp" : "");
}

/* Write an (empty) output file for a job that ends without output. */
static void write_empty_output(const char *id)
{
    char p[256];
    out_path(p, sizeof p, id, 0);
    int fd = open(p, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd >= 0) {
        fsync(fd);
        close(fd);
    }
}

/* --------------------------------------------------- apply / record (journal)
 *
 * Journal line format (one change per line):
 *   SUBMIT <id> <timeout> <prio> <submitted-epoch> <command...>
 *   STATE  <id> <QUEUED | RUNNING | DONE n | KILLED TIMEOUT |
 *                KILLED SIGNAL n | CANCELLED>
 *
 * apply() never writes to the journal; it only changes the table.
 * Unknown or broken lines are skipped.
 */
static void apply(const char *line)
{
    char id[32];
    if (strncmp(line, "SUBMIT ", 7) == 0) {
        int timeout, prio, off = 0;
        long ts;
        if (sscanf(line, "SUBMIT %31s %d %d %ld %n", id, &timeout, &prio, &ts, &off) < 4 || off == 0)
            return;
        int team, num;
        if (sscanf(id, "T%d-%d", &team, &num) != 2 || num < 1)
            return;
        if (num > capjobs) {
            int nc = capjobs ? capjobs : 64;
            while (nc < num)
                nc *= 2;
            jobs = realloc(jobs, sizeof *jobs * (size_t)nc);
            for (int i = capjobs; i < nc; i++)
                jobs[i] = NULL;
            capjobs = nc;
        }
        job_t *j = jobs[num - 1];
        if (!j)
            j = jobs[num - 1] = calloc(1, sizeof *j);
        else
            free(j->cmd);
        j->num = num;
        snprintf(j->id, sizeof j->id, "%s", id);
        j->timeout = timeout;
        j->prio = prio;
        j->submitted = ts;
        j->queued_at = ts;
        j->cmd = strdup(line + off);
        snprintf(j->state, sizeof j->state, "QUEUED");
        j->worker = -1;
        if (num > njobs)
            njobs = num;
        if (num >= next_num)
            next_num = num + 1;          /* ids continue, never reused */
    } else if (strncmp(line, "STATE ", 6) == 0) {
        int off = 0;
        if (sscanf(line, "STATE %31s %n", id, &off) < 1 || off == 0)
            return;
        job_t *j = find_job(id);
        if (!j)
            return;
        snprintf(j->state, sizeof j->state, "%s", line + off);
        if (is_state(j, "QUEUED")) {
            j->queued_at = time(NULL);
            j->worker = -1;
        }
    }
}

/*
 * THE one function through which every job change goes.
 * Caller holds M. Write first (fsync'ed), then change the table.
 * Returns 0 when the change is durable and applied, -1 if the journal failed
 * (then nothing changed and the caller must not answer "ok").
 */
static int record(const char *fmt, ...)
{
    char line[4096];
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(line, sizeof line, fmt, ap);
    va_end(ap);
    if (n < 0 || n >= (int)sizeof line)
        return -1;
    if (journal_append(journal_fd, line) != 0) {      /* 1. write first */
        logf_("ERROR: journal write failed: %s", line);
        return -1;
    }
    apply(line);                                      /* 2. then change */
    return 0;
}

/* ---------------------------------------------------------------- policy */

/*
 * Pick the next QUEUED job, or NULL. Caller holds M.
 *  fifo     : smallest job number (oldest submit)
 *  sjf      : smallest timeout; a job that waited SJF_STARVE_SEC goes first
 *  priority : highest effective priority = prio + waited / AGING_STEP_SEC
 *             (capped at 9); ties go to the oldest job
 */
static job_t *policy_next(long *eff_out)
{
    long now = time(NULL);
    job_t *best = NULL;
    long best_score = 0;
    for (int i = 0; i < njobs; i++) {
        job_t *j = jobs[i];
        if (!j || !is_state(j, "QUEUED"))
            continue;
        long waited = now - j->queued_at, score;
        switch (policy) {
        case POL_SJF:
            score = waited >= SJF_STARVE_SEC ? 1000000L : -(long)j->timeout;
            break;
        case POL_PRIORITY: {
            long eff = j->prio + waited / AGING_STEP_SEC;
            score = eff > 9 ? 9 : eff;
            break;
        }
        default:
            score = 0;   /* all equal -> oldest wins by the tie rule */
        }
        if (!best || score > best_score || (score == best_score && j->num < best->num)) {
            best = j;
            best_score = score;
        }
    }
    if (eff_out)
        *eff_out = best_score;
    return best;
}

/* Worker with the most free slots, or NULL. Caller holds M. */
static worker_t *pick_worker(void)
{
    worker_t *best = NULL;
    for (int i = 0; i < nworkers; i++) {
        worker_t *w = workers[i];
        if (!w->alive || w->running >= w->k)
            continue;
        if (!best || w->k - w->running > best->k - best->running)
            best = w;
    }
    return best;
}

static int count_queued(void)
{
    int n = 0;
    for (int i = 0; i < njobs; i++)
        if (jobs[i] && is_state(jobs[i], "QUEUED"))
            n++;
    return n;
}

static void *dispatcher(void *arg)
{
    (void)arg;
    pthread_mutex_lock(&M);
    for (;;) {
        worker_t *w;
        job_t *j = NULL;
        long eff = 0;
        while (!(w = pick_worker()) || !(j = policy_next(&eff)))
            pthread_cond_wait(&C, &M);

        long waited = time(NULL) - j->queued_at;
        int queued = count_queued();
        if (record("STATE %s RUNNING", j->id) != 0) {
            pthread_mutex_unlock(&M);
            sleep(1);                    /* disk trouble: do not spin */
            pthread_mutex_lock(&M);
            continue;
        }
        j->worker = w->id;
        w->running++;
        logf_("dispatch %s -> worker %d [policy=%s prio=%d timeout=%d waited=%lds score=%ld queued=%d slots=%d/%d]: %s",
              j->id, w->id, policy_name[policy], j->prio, j->timeout, waited, eff,
              queued, w->running, w->k, j->cmd);
        /* If this fails the worker is gone; its reader thread sees EOF and
         * puts the job back to QUEUED. */
        send_fmt(w->fd, "RUN %s %d %s\n", j->id, j->timeout, j->cmd);
    }
    return NULL;
}

/* ---------------------------------------------------------------- workers */

static void serve_worker(reader_t *r, int k)
{
    int fd = r->fd;
    pthread_mutex_lock(&M);
    if (nworkers == capworkers) {
        capworkers = capworkers ? capworkers * 2 : 8;
        workers = realloc(workers, sizeof *workers * (size_t)capworkers);
    }
    static int next_worker_id = 1;
    worker_t *w = calloc(1, sizeof *w);
    w->id = next_worker_id++;
    w->fd = fd;
    w->k = k;
    w->alive = 1;
    workers[nworkers++] = w;
    int wid = w->id;
    logf_("worker %d connected, K=%d", wid, k);
    pthread_cond_broadcast(&C);
    pthread_mutex_unlock(&M);

    char line[MAX_LINE];
    for (;;) {
        if (rd_line(r, line, sizeof line) != 1)
            break;
        /* RESULT <id> <len> <final state...>\n<len bytes of output> */
        char id[32];
        long len;
        int off = 0;
        if (sscanf(line, "RESULT %31s %ld %n", id, &len, &off) < 2 || off == 0 || len < 0) {
            logf_("worker %d: bad message ignored: %s", wid, line);
            continue;
        }
        const char *final_state = line + off;

        /* Output goes to out/<id>.tmp first (no lock: this is slow I/O). */
        char tmp[256], dst[256];
        out_path(tmp, sizeof tmp, id, 1);
        out_path(dst, sizeof dst, id, 0);
        int ofd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        int ok = rd_exact_to_fd(r, (size_t)len, ofd) == 0;
        if (ofd >= 0) {
            fsync(ofd);
            close(ofd);
        }
        if (!ok)
            break;

        pthread_mutex_lock(&M);
        w->running--;
        if (w->running < 0)
            w->running = 0;
        job_t *j = find_job(id);
        if (j && is_state(j, "RUNNING") && j->worker == wid) {
            /* output file is in place BEFORE the job is journalled finished */
            rename(tmp, dst);
            if (record("STATE %s %s", j->id, final_state) == 0)
                logf_("job %s finished on worker %d: %s", j->id, wid, final_state);
        } else {
            unlink(tmp);  /* e.g. it was cancelled: the server already decided */
            logf_("worker %d reported %s %s (ignored, job is %s)", wid, id, final_state,
                  j ? j->state : "unknown");
        }
        pthread_cond_broadcast(&C);
        pthread_mutex_unlock(&M);
    }

    /* The worker said goodbye (or vanished): its unfinished jobs go back. */
    pthread_mutex_lock(&M);
    w->alive = 0;
    int requeued = 0;
    for (int i = 0; i < njobs; i++) {
        job_t *j = jobs[i];
        if (j && is_state(j, "RUNNING") && j->worker == wid)
            if (record("STATE %s QUEUED", j->id) == 0)
                requeued++;
    }
    close(fd);
    w->fd = -1;
    logf_("worker %d disconnected, %d job(s) back to QUEUED", wid, requeued);
    pthread_cond_broadcast(&C);
    pthread_mutex_unlock(&M);
}

/* ---------------------------------------------------------------- clients
 *
 * Client -> server (one line):
 *   SUBMIT <timeout> <prio> <command...>
 *   STATUS <id> | CANCEL <id> | FETCH <id>
 * Server -> client (one line, except DATA):
 *   OK <text>              print text, exit 0
 *   NO <exit> <text>       print text, exit <exit>
 *   DATA <len>\n<bytes>    the output of fetch, exactly len bytes
 *   ERR <text>             malformed request
 */
static void serve_client(int fd, const char *line)
{
    char id[64];
    if (strncmp(line, "SUBMIT ", 7) == 0) {
        int timeout, prio, off = 0;
        if (sscanf(line, "SUBMIT %d %d %n", &timeout, &prio, &off) < 2 || off == 0 ||
            timeout < 1 || prio < 0 || prio > 9 || line[off] == '\0' ||
            strlen(line + off) > MAX_CMD) {
            send_fmt(fd, "ERR bad submit\n");
            return;
        }
        pthread_mutex_lock(&M);
        char newid[32];
        snprintf(newid, sizeof newid, "T%d-%d", TEAM, next_num);
        int rc = record("SUBMIT %s %d %d %ld %s", newid, timeout, prio, (long)time(NULL), line + off);
        if (rc == 0) {
            logf_("job %s accepted (timeout=%d prio=%d): %s", newid, timeout, prio, line + off);
            pthread_cond_broadcast(&C);
        }
        pthread_mutex_unlock(&M);
        /* the SUBMIT line is on disk before the id leaves the server */
        if (rc == 0)
            send_fmt(fd, "OK %s\n", newid);
        else
            send_fmt(fd, "ERR server could not save the job\n");
        return;
    }

    if (sscanf(line, "STATUS %63s", id) == 1 && strncmp(line, "STATUS ", 7) == 0) {
        pthread_mutex_lock(&M);
        job_t *j = find_job(id);
        if (!j)
            send_fmt(fd, "NO 2 %s UNKNOWN\n", id);
        else
            send_fmt(fd, "OK %s %s\n", j->id, j->state);
        pthread_mutex_unlock(&M);
        return;
    }

    if (sscanf(line, "CANCEL %63s", id) == 1 && strncmp(line, "CANCEL ", 7) == 0) {
        pthread_mutex_lock(&M);
        job_t *j = find_job(id);
        if (!j) {
            send_fmt(fd, "NO 2 %s UNKNOWN\n", id);
        } else if (is_final(j)) {
            send_fmt(fd, "NO 1 %s ALREADY FINISHED\n", j->id);
        } else {
            int was_running = is_state(j, "RUNNING");
            worker_t *w = was_running ? find_worker(j->worker) : NULL;
            write_empty_output(j->id);
            if (record("STATE %s CANCELLED", j->id) == 0) {
                /* the worker kills the job's whole process group */
                if (w && w->alive)
                    send_fmt(w->fd, "CANCEL %s\n", j->id);
                logf_("job %s cancelled%s", j->id, was_running ? " (worker told to kill it)" : "");
                send_fmt(fd, "OK %s CANCELLED\n", j->id);
            } else {
                send_fmt(fd, "ERR server could not save the change\n");
            }
        }
        pthread_mutex_unlock(&M);
        return;
    }

    if (sscanf(line, "FETCH %63s", id) == 1 && strncmp(line, "FETCH ", 6) == 0) {
        pthread_mutex_lock(&M);
        job_t *j = find_job(id);
        int finished = j && is_final(j);
        char jid[32] = "";
        if (j)
            snprintf(jid, sizeof jid, "%s", j->id);
        pthread_mutex_unlock(&M);
        if (!j) {
            send_fmt(fd, "NO 2 %s UNKNOWN\n", id);
            return;
        }
        if (!finished) {
            send_fmt(fd, "NO 1 %s NOT FINISHED\n", jid);
            return;
        }
        char p[256];
        out_path(p, sizeof p, jid, 0);
        int ofd = open(p, O_RDONLY);
        struct stat st;
        long len = (ofd >= 0 && fstat(ofd, &st) == 0) ? (long)st.st_size : 0;
        send_fmt(fd, "DATA %ld\n", len);
        char buf[8192];
        long left = len;
        while (ofd >= 0 && left > 0) {
            ssize_t n = read(ofd, buf, sizeof buf);
            if (n <= 0)
                break;
            if (write_all(fd, buf, (size_t)n) < 0)
                break;
            left -= n;
        }
        if (ofd >= 0)
            close(ofd);
        return;
    }

    send_fmt(fd, "ERR unknown request\n");
}

/* ---------------------------------------------------------------- connections */

static void *conn_thread(void *arg)
{
    int fd = (int)(long)arg;
    reader_t *r = malloc(sizeof *r);
    rd_init(r, fd);
    char line[MAX_LINE];
    int k;
    /* A silent client (nc that types nothing) only blocks THIS thread. */
    if (rd_line(r, line, sizeof line) == 1) {
        if (sscanf(line, "HELLO %d", &k) == 1 && strncmp(line, "HELLO ", 6) == 0) {
            serve_worker(r, k < 1 ? 1 : k);      /* closes fd itself */
            free(r);
            return NULL;
        }
        logf_("client request: %s", line);
        serve_client(fd, line);
    }
    close(fd);
    free(r);
    return NULL;
}

/* ---------------------------------------------------------------- signals */

static void *signal_thread(void *arg)
{
    sigset_t *set = arg;
    int sig;
    sigwait(set, &sig);
    /* Handle the signal, do not die from it: print, close, exit. The journal
     * is already on disk (fsync after every line), so nothing is lost. */
    logf_("got %s, shutting down", sig == SIGTERM ? "SIGTERM" : "SIGINT");
    close(listen_fd);
    fflush(stdout);
    _exit(0);
    return NULL;
}

/* ---------------------------------------------------------------- startup */

static void replay_journal(void)
{
    mkdir(OUT_DIR, 0755);
    /* journal_open first: it cuts a half-written last line */
    journal_fd = journal_open(JOURNAL_PATH);
    if (journal_fd < 0) {
        perror("server: cannot open " JOURNAL_PATH);
        exit(1);
    }
    int rfd = journal_read_open(JOURNAL_PATH);
    int lines = 0;
    if (rfd >= 0) {
        char line[4200];
        while (journal_next(rfd, line, sizeof line) == 1) {
            apply(line);                 /* apply only: never re-journal */
            lines++;
        }
        journal_read_close(rfd);
    }
    int finished = 0, queued = 0, requeued = 0;
    for (int i = 0; i < njobs; i++) {
        job_t *j = jobs[i];
        if (!j)
            continue;
        if (is_state(j, "RUNNING")) {
            /* it was running when the server died: run it again from the start */
            if (record("STATE %s QUEUED", j->id) == 0)
                requeued++;
        } else if (is_state(j, "QUEUED")) {
            queued++;
        } else {
            finished++;
        }
    }
    if (lines > 0)
        logf_("replayed %d journal lines: %d finished, %d queued, %d running -> queued again; next id T%d-%d",
              lines, finished, queued, requeued, TEAM, next_num);
}

int main(int argc, char **argv)
{
    if (argc != 2) {
        fprintf(stderr, "usage: %s <port>\n", argv[0]);
        return 1;
    }
    setvbuf(stdout, NULL, _IOLBF, 0);
    signal(SIGPIPE, SIG_IGN);            /* a dead peer is an error code, not death */

    const char *pol = getenv("POLICY");
    if (pol && strcmp(pol, "fifo") == 0)
        policy = POL_FIFO;
    else if (pol && strcmp(pol, "sjf") == 0)
        policy = POL_SJF;

    /* SIGTERM/SIGINT are taken by one thread with sigwait(); block them
     * everywhere else (threads inherit this mask). */
    static sigset_t set;
    sigemptyset(&set);
    sigaddset(&set, SIGTERM);
    sigaddset(&set, SIGINT);
    pthread_sigmask(SIG_BLOCK, &set, NULL);

    replay_journal();

    listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    int one = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one); /* restart at once */
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof addr);
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);                         /* all interfaces */
    addr.sin_port = htons((unsigned short)atoi(argv[1]));
    if (bind(listen_fd, (struct sockaddr *)&addr, sizeof addr) < 0 || listen(listen_fd, 64) < 0) {
        perror("server: bind/listen");
        return 1;
    }
    set_cloexec(listen_fd);
    printf("server: listening on port %s\n", argv[1]);
    logf_("policy %s%s", policy_name[policy],
          policy == POL_PRIORITY ? " (aging: +1 per 10 s waited)" :
          policy == POL_SJF ? " (aging: waited 30 s -> first)" : "");

    pthread_t t;
    pthread_create(&t, NULL, signal_thread, &set);
    pthread_detach(t);
    pthread_create(&t, NULL, dispatcher, NULL);
    pthread_detach(t);

    for (;;) {
        int fd = accept(listen_fd, NULL, NULL);
        if (fd < 0) {
            if (errno == EINTR || errno == ECONNABORTED)
                continue;
            if (errno == EMFILE || errno == ENFILE) {
                usleep(100000);
                continue;
            }
            break;
        }
        set_cloexec(fd);
        logf_("client connected");
        if (pthread_create(&t, NULL, conn_thread, (void *)(long)fd) != 0) {
            close(fd);
            continue;
        }
        pthread_detach(t);
    }
    return 0;
}
