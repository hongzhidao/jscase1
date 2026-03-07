#ifndef EVENT_H
#define EVENT_H

#include <stdint.h>
#include <signal.h>

typedef struct EventWatch {
    void (*callback)(struct EventWatch *w, uint32_t events);
} EventWatch;

void event_init(void);
void event_add(int fd, uint32_t events, EventWatch *w);
void event_del(int fd);
void event_loop(volatile sig_atomic_t *running);
void event_cleanup(void);

#endif
