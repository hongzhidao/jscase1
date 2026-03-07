#include <errno.h>
#include <sys/epoll.h>
#include <unistd.h>

#include "event.h"

#define MAX_EVENTS 64

static int epoll_fd;

void event_init(void)
{
    epoll_fd = epoll_create1(0);
}

void event_add(int fd, uint32_t events, EventWatch *w)
{
    struct epoll_event ev;
    ev.events = events;
    ev.data.ptr = w;
    epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, &ev);
}

void event_del(int fd)
{
    epoll_ctl(epoll_fd, EPOLL_CTL_DEL, fd, NULL);
}

void event_loop(volatile sig_atomic_t *running)
{
    struct epoll_event events[MAX_EVENTS];
    while (*running) {
        int nfds = epoll_wait(epoll_fd, events, MAX_EVENTS, 50);
        if (nfds < 0 && errno == EINTR) continue;
        for (int i = 0; i < nfds; i++) {
            EventWatch *w = events[i].data.ptr;
            w->callback(w, events[i].events);
        }
    }
}

void event_cleanup(void)
{
    close(epoll_fd);
}
