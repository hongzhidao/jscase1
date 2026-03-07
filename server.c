#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>

#include "quickjs.h"
#include "stream.h"

#define MAX_EVENTS 64
#define READ_BUF_SIZE 4096

static volatile sig_atomic_t running = 1;

static void sigterm_handler(int sig)
{
    (void)sig;
    running = 0;
}

typedef struct Connection {
    int fd;
    JSRuntime *rt;
    JSContext *ctx;
    JSValue req_stream;
    StreamData *req_data;
    JSValue handle_promise;
    JSValue resp_reader;
    JSValue read_promise;       /* pending reader.read() promise */
    char *write_buf;
    size_t write_len, write_cap;
    int request_done;
    int response_started;
    int response_done;
    struct Connection *next;
} Connection;

static Connection *conn_list = NULL;
static int epoll_fd;
static char *handler_source = NULL;

static void conn_free(Connection *c)
{
    if (c->fd >= 0) {
        epoll_ctl(epoll_fd, EPOLL_CTL_DEL, c->fd, NULL);
        close(c->fd);
    }
    JS_FreeValue(c->ctx, c->req_stream);
    JS_FreeValue(c->ctx, c->handle_promise);
    JS_FreeValue(c->ctx, c->resp_reader);
    JS_FreeValue(c->ctx, c->read_promise);
    JS_FreeContext(c->ctx);
    JS_FreeRuntime(c->rt);
    free(c->write_buf);
    free(c);
}

static void conn_remove(Connection *c)
{
    Connection **pp = &conn_list;
    while (*pp) {
        if (*pp == c) {
            *pp = c->next;
            conn_free(c);
            return;
        }
        pp = &(*pp)->next;
    }
}

static void set_nonblocking(int fd)
{
    int flags = fcntl(fd, F_GETFL, 0);
    fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static void write_buf_append(Connection *c, const char *data, size_t len)
{
    if (c->write_len + len > c->write_cap) {
        size_t new_cap = c->write_cap ? c->write_cap * 2 : 4096;
        while (new_cap < c->write_len + len) new_cap *= 2;
        c->write_buf = realloc(c->write_buf, new_cap);
        c->write_cap = new_cap;
    }
    memcpy(c->write_buf + c->write_len, data, len);
    c->write_len += len;
}

static void flush_write_buf(Connection *c)
{
    size_t pos = 0;
    while (pos < c->write_len) {
        ssize_t n = write(c->fd, c->write_buf + pos, c->write_len - pos);
        if (n < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
            break;
        }
        pos += n;
    }
    if (pos > 0 && pos < c->write_len) {
        memmove(c->write_buf, c->write_buf + pos, c->write_len - pos);
    }
    c->write_len -= pos;
}

static void dump_exception(JSContext *ctx)
{
    JSValue exc = JS_GetException(ctx);
    const char *str = JS_ToCString(ctx, exc);
    if (str) {
        fprintf(stderr, "JS exception: %s\n", str);
        JS_FreeCString(ctx, str);
    }
    /* Check for stack property */
    JSValue stack = JS_GetPropertyStr(ctx, exc, "stack");
    if (!JS_IsUndefined(stack)) {
        const char *stack_str = JS_ToCString(ctx, stack);
        if (stack_str) {
            fprintf(stderr, "%s\n", stack_str);
            JS_FreeCString(ctx, stack_str);
        }
    }
    JS_FreeValue(ctx, stack);
    JS_FreeValue(ctx, exc);
}

static void run_jobs(JSContext *ctx)
{
    JSRuntime *rt = JS_GetRuntime(ctx);
    JSContext *pctx;
    while (JS_ExecutePendingJob(rt, &pctx) > 0)
        ;
}

/* C callbacks for promise.then() — no JS code involved */
/* func_data[0] = holder object, magic: 1 = resolve, 2 = reject */
static JSValue promise_then_cb(JSContext *ctx, JSValueConst this_val,
                               int argc, JSValueConst *argv,
                               int magic, JSValue *func_data)
{
    (void)this_val;
    JSValue holder = func_data[0];
    JS_SetPropertyStr(ctx, holder, "s", JS_NewInt32(ctx, magic));
    JS_SetPropertyStr(ctx, holder, "v",
                      JS_DupValue(ctx, argc > 0 ? argv[0] : JS_UNDEFINED));
    return JS_UNDEFINED;
}

/* Check if a promise is fulfilled/rejected and extract its result */
/* Returns: 0 = pending, 1 = fulfilled, 2 = rejected */
static int promise_state(JSContext *ctx, JSValue promise, JSValue *result)
{
    JSValue then_fn = JS_GetPropertyStr(ctx, promise, "then");
    if (JS_IsUndefined(then_fn) || JS_IsNull(then_fn)) {
        JS_FreeValue(ctx, then_fn);
        *result = JS_DupValue(ctx, promise);
        return 1;
    }

    /* holder is a plain object used only as C-side storage, never exposed to handler */
    JSValue holder = JS_NewObject(ctx);
    JS_SetPropertyStr(ctx, holder, "s", JS_NewInt32(ctx, 0));

    JSValue resolve_fn = JS_NewCFunctionData(ctx, promise_then_cb, 0, 1 /* magic=resolve */, 1, &holder);
    JSValue reject_fn  = JS_NewCFunctionData(ctx, promise_then_cb, 0, 2 /* magic=reject  */, 1, &holder);

    JSValue args[2] = { resolve_fn, reject_fn };
    JSValue then_result = JS_Call(ctx, then_fn, promise, 2, args);
    JS_FreeValue(ctx, then_result);
    JS_FreeValue(ctx, then_fn);
    JS_FreeValue(ctx, resolve_fn);
    JS_FreeValue(ctx, reject_fn);

    run_jobs(ctx);

    JSValue state_val = JS_GetPropertyStr(ctx, holder, "s");
    int state = 0;
    JS_ToInt32(ctx, &state, state_val);
    JS_FreeValue(ctx, state_val);

    if (state != 0) {
        *result = JS_GetPropertyStr(ctx, holder, "v");
    }

    JS_FreeValue(ctx, holder);
    return state;
}

static void pump_response(Connection *c);

static void pump_connection(Connection *c)
{
    JSContext *ctx = c->ctx;
    run_jobs(ctx);

    if (c->response_done) return;

    /* Check handle promise */
    if (!c->response_started) {
        JSValue result;
        int st = promise_state(ctx, c->handle_promise, &result);
        if (st == 1) {
            /* Got the response stream, get a reader */
            JSValue getReader = JS_GetPropertyStr(ctx, result, "getReader");
            c->resp_reader = JS_Call(ctx, getReader, result, 0, NULL);
            JS_FreeValue(ctx, getReader);
            if (JS_IsException(c->resp_reader)) {
                dump_exception(ctx);
                c->resp_reader = JS_UNDEFINED;
                c->response_done = 1;
                JS_FreeValue(ctx, result);
                return;
            }
            c->response_started = 1;
            JS_FreeValue(ctx, result);
            pump_response(c);
        } else if (st == 2) {
            fprintf(stderr, "handle() rejected\n");
            const char *str = JS_ToCString(ctx, result);
            if (str) {
                fprintf(stderr, "  reason: %s\n", str);
                JS_FreeCString(ctx, str);
            }
            JS_FreeValue(ctx, result);
            c->response_done = 1;
        }
        return;
    }

    pump_response(c);
}

static void pump_response(Connection *c)
{
    JSContext *ctx = c->ctx;

    for (;;) {
        /* If we have a pending read promise, check it */
        if (!JS_IsUndefined(c->read_promise)) {
            JSValue result;
            int st = promise_state(ctx, c->read_promise, &result);
            if (st == 0) return; /* still pending */

            JS_FreeValue(ctx, c->read_promise);
            c->read_promise = JS_UNDEFINED;

            if (st == 2) {
                fprintf(stderr, "reader.read() rejected\n");
                JS_FreeValue(ctx, result);
                c->response_done = 1;
                return;
            }

            /* st == 1: got {value, done} */
            JSValue done_val = JS_GetPropertyStr(ctx, result, "done");
            int done = JS_ToBool(ctx, done_val);
            JS_FreeValue(ctx, done_val);

            if (done) {
                JS_FreeValue(ctx, result);
                flush_write_buf(c);
                c->response_done = 1;
                return;
            }

            JSValue value = JS_GetPropertyStr(ctx, result, "value");
            size_t len;
            const char *str = JS_ToCStringLen(ctx, &len, value);
            if (str) {
                write_buf_append(c, str, len);
                JS_FreeCString(ctx, str);
                flush_write_buf(c);
            }
            JS_FreeValue(ctx, value);
            JS_FreeValue(ctx, result);
        }

        /* Issue next read */
        JSValue read_fn = JS_GetPropertyStr(ctx, c->resp_reader, "read");
        JSValue read_ret = JS_Call(ctx, read_fn, c->resp_reader, 0, NULL);
        JS_FreeValue(ctx, read_fn);

        if (JS_IsException(read_ret)) {
            dump_exception(ctx);
            c->response_done = 1;
            return;
        }

        run_jobs(ctx);

        /* Check if read returned an immediately resolved promise */
        c->read_promise = read_ret;
    }
}

static Connection *create_connection(int fd)
{
    Connection *c = calloc(1, sizeof(Connection));
    c->fd = fd;
    c->write_buf = NULL;
    c->write_len = 0;
    c->write_cap = 0;
    c->request_done = 0;
    c->response_started = 0;
    c->response_done = 0;
    c->read_promise = JS_UNDEFINED;

    /* Create isolated JS environment */
    c->rt = JS_NewRuntime();
    c->ctx = JS_NewContext(c->rt);

    /* Register stream classes */
    stream_init(c->ctx);

    /* Evaluate handler source */
    JSValue eval_ret = JS_Eval(c->ctx, handler_source, strlen(handler_source),
                               "handler.js", JS_EVAL_TYPE_GLOBAL);
    if (JS_IsException(eval_ret)) {
        dump_exception(c->ctx);
        JS_FreeValue(c->ctx, eval_ret);
        c->handle_promise = JS_UNDEFINED;
        c->req_stream = JS_UNDEFINED;
        c->resp_reader = JS_UNDEFINED;
        c->response_done = 1;
        return c;
    }
    JS_FreeValue(c->ctx, eval_ret);

    /* Create request stream (C-controlled) */
    c->req_stream = stream_new_c_controlled(c->ctx, &c->req_data);

    /* Call handle(req) */
    JSValue global = JS_GetGlobalObject(c->ctx);
    JSValue handle_fn = JS_GetPropertyStr(c->ctx, global, "handle");
    JS_FreeValue(c->ctx, global);

    if (JS_IsUndefined(handle_fn)) {
        fprintf(stderr, "handler has no handle() function\n");
        JS_FreeValue(c->ctx, handle_fn);
        c->handle_promise = JS_UNDEFINED;
        c->resp_reader = JS_UNDEFINED;
        c->response_done = 1;
        return c;
    }

    c->handle_promise = JS_Call(c->ctx, handle_fn, JS_UNDEFINED, 1, &c->req_stream);
    JS_FreeValue(c->ctx, handle_fn);

    if (JS_IsException(c->handle_promise)) {
        dump_exception(c->ctx);
        c->handle_promise = JS_UNDEFINED;
        c->resp_reader = JS_UNDEFINED;
        c->response_done = 1;
        return c;
    }

    c->resp_reader = JS_UNDEFINED;

    run_jobs(c->ctx);

    return c;
}

static char *read_file(const char *path)
{
    FILE *f = fopen(path, "rb");
    if (!f) {
        perror(path);
        return NULL;
    }
    fseek(f, 0, SEEK_END);
    long len = ftell(f);
    fseek(f, 0, SEEK_SET);
    char *buf = malloc(len + 1);
    if ((long)fread(buf, 1, len, f) != len) {
        perror("fread");
        free(buf);
        fclose(f);
        return NULL;
    }
    buf[len] = '\0';
    fclose(f);
    return buf;
}

int main(int argc, char **argv)
{
    if (argc != 3) {
        fprintf(stderr, "Usage: %s <port> <handler.js>\n", argv[0]);
        return 1;
    }

    signal(SIGTERM, sigterm_handler);
    signal(SIGINT, sigterm_handler);

    int port = atoi(argv[1]);
    handler_source = read_file(argv[2]);
    if (!handler_source) return 1;

    int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) { perror("socket"); return 1; }

    int opt = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr = {
        .sin_family = AF_INET,
        .sin_port = htons(port),
        .sin_addr.s_addr = INADDR_ANY,
    };

    if (bind(listen_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind"); return 1;
    }
    if (listen(listen_fd, 128) < 0) {
        perror("listen"); return 1;
    }

    set_nonblocking(listen_fd);

    epoll_fd = epoll_create1(0);
    if (epoll_fd < 0) { perror("epoll_create1"); return 1; }

    struct epoll_event ev;
    ev.events = EPOLLIN;
    ev.data.ptr = NULL; /* NULL = listen socket */
    epoll_ctl(epoll_fd, EPOLL_CTL_ADD, listen_fd, &ev);

    fprintf(stderr, "listening on port %d\n", port);

    struct epoll_event events[MAX_EVENTS];

    while (running) {
        int nfds = epoll_wait(epoll_fd, events, MAX_EVENTS, 50);
        if (nfds < 0 && errno == EINTR) continue;

        for (int i = 0; i < nfds; i++) {
            if (events[i].data.ptr == NULL) {
                /* Accept new connections */
                for (;;) {
                    int fd = accept(listen_fd, NULL, NULL);
                    if (fd < 0) break;
                    set_nonblocking(fd);

                    Connection *c = create_connection(fd);
                    c->next = conn_list;
                    conn_list = c;

                    struct epoll_event cev;
                    cev.events = EPOLLIN;
                    cev.data.ptr = c;
                    epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, &cev);
                }
            } else {
                Connection *c = events[i].data.ptr;

                if (events[i].events & EPOLLIN) {
                    char buf[READ_BUF_SIZE];
                    ssize_t n = read(c->fd, buf, sizeof(buf));

                    if (n > 0 && !c->request_done) {
                        JSValue chunk = JS_NewStringLen(c->ctx, buf, n);
                        stream_c_enqueue(c->ctx, c->req_data, chunk);
                        JS_FreeValue(c->ctx, chunk);
                        run_jobs(c->ctx);
                    } else if (n == 0) {
                        /* EOF */
                        if (!c->request_done) {
                            c->request_done = 1;
                            stream_c_close(c->ctx, c->req_data);
                            run_jobs(c->ctx);
                        }
                    }
                    /* n < 0 with EAGAIN is normal for non-blocking */
                }
            }
        }

        /* Pump all connections */
        Connection *c = conn_list;
        while (c) {
            Connection *next = c->next;
            pump_connection(c);
            if (c->response_done) {
                flush_write_buf(c);
                conn_remove(c);
            }
            c = next;
        }
    }

    free(handler_source);
    close(listen_fd);
    close(epoll_fd);
    return 0;
}
