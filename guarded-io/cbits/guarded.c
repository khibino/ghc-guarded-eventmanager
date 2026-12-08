/* guarded-io: epoll と、ノンブロッキング I/O の薄い包み。
 * 失敗はすべて「負の errno」を戻り値で返す。errno という大域変数を Haskell 側から読まない。 */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/epoll.h>
#include <sys/socket.h>

int hs_guarded_epoll_create(void)
{
    int r = epoll_create1(EPOLL_CLOEXEC);
    return r < 0 ? -errno : r;
}

/* 実験用: GUARDED_IO_ONESHOT=1 の時は、通知を 1 回受けたら登録を止める(EPOLLONESHOT)。
 * 待ちに入る側が MOD で登録を戻す。 */
static int oneshot_mode(void)
{
    static int v = -1;
    if (v < 0) {
        const char *e = getenv("GUARDED_IO_ONESHOT");
        v = e && e[0] == '1';
    }
    return v;
}

/* op: 0 = ADD, 1 = MOD, 2 = DEL。登録は常に 読み + 書き、edge-triggered。 */
int hs_guarded_epoll_ctl(int epfd, int op, int fd, uint64_t cookie)
{
    struct epoll_event ev;
    memset(&ev, 0, sizeof ev);
    ev.events = EPOLLIN | EPOLLOUT | EPOLLRDHUP | EPOLLET;
    if (oneshot_mode()) ev.events |= EPOLLONESHOT;
    ev.data.u64 = cookie;
    int kop = op == 0 ? EPOLL_CTL_ADD : op == 1 ? EPOLL_CTL_MOD : EPOLL_CTL_DEL;
    return epoll_ctl(epfd, kop, fd, &ev) < 0 ? -errno : 0;
}

/* 互換層と、実験(ONESHOT)用。dirs: 1 = 読み, 2 = 書き, 4 = ONESHOT。edge-triggered。 */
int hs_guarded_epoll_ctl_dirs(int epfd, int op, int fd, uint64_t cookie, int dirs)
{
    struct epoll_event ev;
    memset(&ev, 0, sizeof ev);
    ev.events = EPOLLET;
    if (dirs & 1) ev.events |= EPOLLIN | EPOLLRDHUP;
    if (dirs & 2) ev.events |= EPOLLOUT;
    if (dirs & 4) ev.events |= EPOLLONESHOT;
    ev.data.u64 = cookie;
    int kop = op == 0 ? EPOLL_CTL_ADD : op == 1 ? EPOLL_CTL_MOD : EPOLL_CTL_DEL;
    return epoll_ctl(epfd, kop, fd, &ev) < 0 ? -errno : 0;
}

/* dirs: 1 = 読み, 2 = 書き。いま ready(エラー、切断を含む)なら 1。ブロックしない。 */
int hs_guarded_poll(int fd, int dirs)
{
    struct pollfd p;
    p.fd = fd;
    p.events = 0;
    if (dirs & 1) p.events |= POLLIN | POLLRDHUP;
    if (dirs & 2) p.events |= POLLOUT;
    p.revents = 0;
    int r = poll(&p, 1, 0);
    if (r < 0) return 1;   /* 判定できない時は ready として、操作に確かめさせる */
    return r > 0 && p.revents != 0;
}

#define HS_GUARDED_MAXEV 256

/* flags: 1 = 読める, 2 = 書ける。エラーと切断は両方に通知する。 */
int hs_guarded_epoll_wait(int epfd, uint64_t *cookies, uint32_t *flags, int max, int timeout_ms)
{
    struct epoll_event evs[HS_GUARDED_MAXEV];
    if (max > HS_GUARDED_MAXEV) max = HS_GUARDED_MAXEV;
    int n = epoll_wait(epfd, evs, max, timeout_ms);
    if (n < 0) return errno == EINTR ? 0 : -errno;
    for (int i = 0; i < n; i++) {
        uint32_t e = evs[i].events, f = 0;
        if (e & (EPOLLIN | EPOLLRDHUP | EPOLLHUP | EPOLLERR)) f |= 1;
        if (e & (EPOLLOUT | EPOLLHUP | EPOLLERR)) f |= 2;
        cookies[i] = evs[i].data.u64;
        flags[i] = f;
    }
    return n;
}

long hs_guarded_read(int fd, void *buf, size_t n)
{
    ssize_t r = read(fd, buf, n);
    return r < 0 ? -errno : r;
}

long hs_guarded_write(int fd, const void *buf, size_t n)
{
    ssize_t r = send(fd, buf, n, MSG_NOSIGNAL);
    if (r < 0 && errno == ENOTSOCK) r = write(fd, buf, n);
    return r < 0 ? -errno : r;
}

int hs_guarded_accept(int fd)
{
    int r = accept4(fd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
    return r < 0 ? -errno : r;
}

int hs_guarded_close(int fd)
{
    return close(fd) < 0 ? -errno : 0;
}

/* fd 番号が開いていれば 1 */
int hs_guarded_fd_valid(int fd)
{
    return fcntl(fd, F_GETFD) >= 0;
}

int hs_guarded_socketpair(int *sv)
{
    return socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, sv) < 0 ? -errno : 0;
}

/* 127.0.0.1 の空きポートで listen する。ポート番号を *port に返す。 */
int hs_guarded_listen_loopback(uint16_t *port, int backlog)
{
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0) return -errno;
    struct sockaddr_in sa;
    memset(&sa, 0, sizeof sa);
    sa.sin_family = AF_INET;
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    socklen_t len = sizeof sa;
    if (bind(fd, (struct sockaddr *)&sa, sizeof sa) < 0 || listen(fd, backlog) < 0 ||
        getsockname(fd, (struct sockaddr *)&sa, &len) < 0) {
        int e = errno;
        close(fd);
        return -e;
    }
    *port = ntohs(sa.sin_port);
    return fd;
}

/* ノンブロッキングの connect を始める。完了は hs_guarded_connect_finish で確かめる。 */
int hs_guarded_connect_loopback(uint16_t port)
{
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0) return -errno;
    struct sockaddr_in sa;
    memset(&sa, 0, sizeof sa);
    sa.sin_family = AF_INET;
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    sa.sin_port = htons(port);
    if (connect(fd, (struct sockaddr *)&sa, sizeof sa) < 0 && errno != EINPROGRESS) {
        int e = errno;
        close(fd);
        return -e;
    }
    return fd;
}

/* 0 = 接続済み, -EAGAIN = まだ, それ以外の負数 = 失敗 */
int hs_guarded_connect_finish(int fd)
{
    int err = 0;
    socklen_t len = sizeof err;
    if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &len) < 0) return -errno;
    if (err != 0) return -err;
    struct sockaddr_storage ss;
    len = sizeof ss;
    if (getpeername(fd, (struct sockaddr *)&ss, &len) < 0)
        return errno == ENOTCONN ? -EAGAIN : -errno;
    return 0;
}

/* 計測用: 空振りを人工的に起こす。
 * GUARDED_IO_INJECT=毎秒の回数 の時、各 epoll に eventfd を登録して(クッキー 0。どのガードにも当たらない)、
 * 別の OS スレッドから一定の間隔で書く。書くたびに、その epoll の poller が起きて、何もせずに戻る。
 * 書く先は、epoll を順に回る。 */
#include <pthread.h>
#include <sys/eventfd.h>
#include <time.h>

static int inject_fds[256];
static int inject_n;
static long inject_period_ns;

static void *inject_main(void *arg)
{
    (void)arg;
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    unsigned i = 0;
    uint64_t one = 1;
    for (;;) {
        t.tv_nsec += inject_period_ns;
        while (t.tv_nsec >= 1000000000L) { t.tv_nsec -= 1000000000L; t.tv_sec++; }
        clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &t, NULL);
        if (write(inject_fds[i++ % inject_n], &one, sizeof one) < 0) { /* 無視 */ }
    }
    return NULL;
}

int hs_guarded_inject_start(int *epfds, int n)
{
    const char *e = getenv("GUARDED_IO_INJECT");
    long rate = e ? atol(e) : 0;
    if (rate <= 0 || n <= 0) return 0;
    if (n > 256) n = 256;
    for (int i = 0; i < n; i++) {
        int fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        if (fd < 0) return -errno;
        struct epoll_event ev;
        memset(&ev, 0, sizeof ev);
        ev.events = EPOLLIN | EPOLLET;
        ev.data.u64 = 0;
        if (epoll_ctl(epfds[i], EPOLL_CTL_ADD, fd, &ev) < 0) return -errno;
        inject_fds[i] = fd;
    }
    inject_n = n;
    inject_period_ns = 1000000000L / rate;
    pthread_t th;
    if (pthread_create(&th, NULL, inject_main, NULL) != 0) return -1;
    pthread_detach(th);
    return 1;
}
