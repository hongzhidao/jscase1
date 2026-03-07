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
#include "event.h"
#include "http.h"

#include <ctype.h>

#define READ_BUF_SIZE 4096

static volatile sig_atomic_t running = 1;

static void sigterm_handler(int sig)
{
    (void)sig;
    running = 0;
}

typedef struct Listener {
    EventWatch watch;
    int fd;
} Listener;

typedef struct Connection {
    EventWatch watch;
    int fd;
    JSRuntime *rt;
    JSContext *ctx;

    /* HTTP header accumulation */
    char *header_buf;
    int header_buf_len;
    int header_buf_cap;
    int headers_done;
    int content_length;     /* -1 if unknown */
    int body_received;

    /* Request body stream (created after headers parsed) */
    JSValue req_body_stream;
    StreamData *req_body_data;

    /* Handler state */
    JSValue handle_promise;
    JSValue resp_reader;
    JSValue read_promise;
    char *write_buf;
    size_t write_len, write_cap;
    int request_done;
    int response_started;
    int resp_headers_sent;
    int response_done;
} Connection;

static char *handler_source = NULL;

static void conn_free(Connection *c)
{
    if (c->fd >= 0) {
        event_del(c->fd);
        close(c->fd);
    }
    JS_FreeValue(c->ctx, c->req_body_stream);
    JS_FreeValue(c->ctx, c->handle_promise);
    JS_FreeValue(c->ctx, c->resp_reader);
    JS_FreeValue(c->ctx, c->read_promise);
    JS_FreeContext(c->ctx);
    JS_FreeRuntime(c->rt);
    free(c->write_buf);
    free(c->header_buf);
    free(c);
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

/* C callbacks for promise.then() */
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

static int promise_state(JSContext *ctx, JSValue promise, JSValue *result)
{
    JSValue then_fn = JS_GetPropertyStr(ctx, promise, "then");
    if (JS_IsUndefined(then_fn) || JS_IsNull(then_fn)) {
        JS_FreeValue(ctx, then_fn);
        *result = JS_DupValue(ctx, promise);
        return 1;
    }

    JSValue holder = JS_NewObject(ctx);
    JS_SetPropertyStr(ctx, holder, "s", JS_NewInt32(ctx, 0));

    JSValue resolve_fn = JS_NewCFunctionData(ctx, promise_then_cb, 0, 1, 1, &holder);
    JSValue reject_fn  = JS_NewCFunctionData(ctx, promise_then_cb, 0, 2, 1, &holder);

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

static void on_conn(EventWatch *w, uint32_t events);
static void pump_response(Connection *c);

static void send_resp_headers(Connection *c, int status, JSValue headers)
{
    char line[256];
    int n = snprintf(line, sizeof(line), "HTTP/1.1 %d %s\r\n",
                     status, http_reason(status));
    write_buf_append(c, line, n);

    /* Enumerate headers object properties */
    JSContext *ctx = c->ctx;
    JSPropertyEnum *ptab;
    uint32_t plen;
    if (JS_GetOwnPropertyNames(ctx, &ptab, &plen, headers,
                                JS_GPN_STRING_MASK | JS_GPN_ENUM_ONLY) == 0) {
        for (uint32_t i = 0; i < plen; i++) {
            JSValue key = JS_AtomToString(ctx, ptab[i].atom);
            JSValue val = JS_GetProperty(ctx, headers, ptab[i].atom);
            const char *ks = JS_ToCString(ctx, key);
            const char *vs = JS_ToCString(ctx, val);
            if (ks && vs) {
                write_buf_append(c, ks, strlen(ks));
                write_buf_append(c, ": ", 2);
                write_buf_append(c, vs, strlen(vs));
                write_buf_append(c, "\r\n", 2);
            }
            if (ks) JS_FreeCString(ctx, ks);
            if (vs) JS_FreeCString(ctx, vs);
            JS_FreeValue(ctx, key);
            JS_FreeValue(ctx, val);
            JS_FreeAtom(ctx, ptab[i].atom);
        }
        js_free(ctx, ptab);
    }

    write_buf_append(c, "\r\n", 2);
    c->resp_headers_sent = 1;
}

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
            /* Got the Response object — extract status, headers, body */
            int status;
            JSValue headers, body;
            if (response_get(ctx, result, &status, &headers, &body) < 0) {
                fprintf(stderr, "handle() did not return a Response\n");
                JS_FreeValue(ctx, result);
                c->response_done = 1;
                return;
            }

            /* Send HTTP response headers */
            send_resp_headers(c, status, headers);
            JS_FreeValue(ctx, headers);
            flush_write_buf(c);

            /* Get a reader from the body stream */
            JSValue getReader = JS_GetPropertyStr(ctx, body, "getReader");
            c->resp_reader = JS_Call(ctx, getReader, body, 0, NULL);
            JS_FreeValue(ctx, getReader);
            JS_FreeValue(ctx, body);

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
        if (!JS_IsUndefined(c->read_promise)) {
            JSValue result;
            int st = promise_state(ctx, c->read_promise, &result);
            if (st == 0) return;

            JS_FreeValue(ctx, c->read_promise);
            c->read_promise = JS_UNDEFINED;

            if (st == 2) {
                fprintf(stderr, "reader.read() rejected\n");
                JS_FreeValue(ctx, result);
                c->response_done = 1;
                return;
            }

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

        JSValue read_fn = JS_GetPropertyStr(ctx, c->resp_reader, "read");
        JSValue read_ret = JS_Call(ctx, read_fn, c->resp_reader, 0, NULL);
        JS_FreeValue(ctx, read_fn);

        if (JS_IsException(read_ret)) {
            dump_exception(ctx);
            c->response_done = 1;
            return;
        }

        run_jobs(ctx);
        c->read_promise = read_ret;
    }
}

static void header_buf_append(Connection *c, const char *data, int len)
{
    if (c->header_buf_len + len > c->header_buf_cap) {
        int new_cap = c->header_buf_cap ? c->header_buf_cap * 2 : 4096;
        while (new_cap < c->header_buf_len + len) new_cap *= 2;
        c->header_buf = realloc(c->header_buf, new_cap);
        c->header_buf_cap = new_cap;
    }
    memcpy(c->header_buf + c->header_buf_len, data, len);
    c->header_buf_len += len;
}

/* Create connection with JS environment but don't call handle() yet */
static Connection *create_connection(int fd)
{
    Connection *c = calloc(1, sizeof(Connection));
    c->watch.callback = on_conn;
    c->fd = fd;
    c->content_length = -1;
    c->read_promise = JS_UNDEFINED;
    c->req_body_stream = JS_UNDEFINED;
    c->handle_promise = JS_UNDEFINED;
    c->resp_reader = JS_UNDEFINED;

    /* Create isolated JS environment */
    c->rt = JS_NewRuntime();
    c->ctx = JS_NewContext(c->rt);

    stream_init(c->ctx);
    response_init(c->ctx);

    /* Evaluate handler source */
    JSValue eval_ret = JS_Eval(c->ctx, handler_source, strlen(handler_source),
                               "handler.js", JS_EVAL_TYPE_GLOBAL);
    if (JS_IsException(eval_ret)) {
        dump_exception(c->ctx);
        JS_FreeValue(c->ctx, eval_ret);
        c->response_done = 1;
        return c;
    }
    JS_FreeValue(c->ctx, eval_ret);

    return c;
}

/* Called once headers are fully parsed — build request object and call handle() */
static void start_request(Connection *c, HttpRequest *req)
{
    JSContext *ctx = c->ctx;

    c->headers_done = 1;
    c->content_length = req->content_length;
    c->body_received = 0;

    /* Create body ReadableStream */
    c->req_body_stream = stream_new_c_controlled(ctx, &c->req_body_data);

    /* Build request plain object */
    JSValue request = JS_NewObject(ctx);
    JS_SetPropertyStr(ctx, request, "method",
                      JS_NewStringLen(ctx, req->method, req->method_len));
    JS_SetPropertyStr(ctx, request, "url",
                      JS_NewStringLen(ctx, req->url, req->url_len));

    /* Headers as plain object with lowercase keys */
    JSValue hdrs = JS_NewObject(ctx);
    for (int i = 0; i < req->header_count; i++) {
        /* Lowercase the header name */
        char name_buf[256];
        int nlen = req->headers[i].name_len;
        if (nlen >= (int)sizeof(name_buf)) nlen = (int)sizeof(name_buf) - 1;
        for (int j = 0; j < nlen; j++)
            name_buf[j] = (char)tolower((unsigned char)req->headers[i].name[j]);
        name_buf[nlen] = '\0';

        JS_SetPropertyStr(ctx, hdrs, name_buf,
                          JS_NewStringLen(ctx, req->headers[i].value,
                                          req->headers[i].value_len));
    }
    JS_SetPropertyStr(ctx, request, "headers", hdrs);
    JS_SetPropertyStr(ctx, request, "body",
                      JS_DupValue(ctx, c->req_body_stream));

    /* If no body expected (Content-Length 0 or absent), close body stream */
    if (c->content_length <= 0) {
        stream_c_close(ctx, c->req_body_data);
        c->request_done = 1;
    }

    /* Call handle(request) */
    JSValue global = JS_GetGlobalObject(ctx);
    JSValue handle_fn = JS_GetPropertyStr(ctx, global, "handle");
    JS_FreeValue(ctx, global);

    if (JS_IsUndefined(handle_fn)) {
        fprintf(stderr, "handler has no handle() function\n");
        JS_FreeValue(ctx, handle_fn);
        JS_FreeValue(ctx, request);
        c->response_done = 1;
        return;
    }

    c->handle_promise = JS_Call(ctx, handle_fn, JS_UNDEFINED, 1, &request);
    JS_FreeValue(ctx, handle_fn);
    JS_FreeValue(ctx, request);

    if (JS_IsException(c->handle_promise)) {
        dump_exception(ctx);
        c->handle_promise = JS_UNDEFINED;
        c->response_done = 1;
        return;
    }

    run_jobs(ctx);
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

static void on_listen(EventWatch *w, uint32_t events)
{
    (void)events;
    Listener *l = (Listener *)w;
    for (;;) {
        int fd = accept(l->fd, NULL, NULL);
        if (fd < 0) break;
        set_nonblocking(fd);

        Connection *c = create_connection(fd);
        event_add(fd, EPOLLIN, &c->watch);
    }
}

static void on_conn(EventWatch *w, uint32_t events)
{
    Connection *c = (Connection *)w;

    if (events & EPOLLIN) {
        char buf[READ_BUF_SIZE];
        ssize_t n = read(c->fd, buf, sizeof(buf));

        if (n > 0) {
            if (!c->headers_done) {
                /* Phase 1: accumulate header bytes */
                header_buf_append(c, buf, (int)n);

                HttpRequest req;
                int rc = http_parse_headers(c->header_buf, c->header_buf_len, &req);
                if (rc == 0) {
                    /* Headers complete — start the request */
                    int leftover = c->header_buf_len - req.header_end;
                    start_request(c, &req);

                    /* Feed leftover bytes (body data after headers) into body stream */
                    if (leftover > 0 && !c->request_done) {
                        JSValue chunk = JS_NewStringLen(c->ctx,
                            c->header_buf + req.header_end, leftover);
                        stream_c_enqueue(c->ctx, c->req_body_data, chunk);
                        JS_FreeValue(c->ctx, chunk);
                        c->body_received += leftover;
                        run_jobs(c->ctx);

                        /* Check if body is complete */
                        if (c->content_length >= 0 &&
                            c->body_received >= c->content_length) {
                            stream_c_close(c->ctx, c->req_body_data);
                            c->request_done = 1;
                            run_jobs(c->ctx);
                        }
                    }
                }
                /* rc == -1: need more data, keep accumulating */
            } else if (!c->request_done) {
                /* Phase 2: feed body data */
                JSValue chunk = JS_NewStringLen(c->ctx, buf, n);
                stream_c_enqueue(c->ctx, c->req_body_data, chunk);
                JS_FreeValue(c->ctx, chunk);
                c->body_received += (int)n;
                run_jobs(c->ctx);

                if (c->content_length >= 0 &&
                    c->body_received >= c->content_length) {
                    stream_c_close(c->ctx, c->req_body_data);
                    c->request_done = 1;
                    run_jobs(c->ctx);
                }
            }
        } else if (n == 0) {
            /* EOF — close body stream if still open */
            if (!c->request_done && c->headers_done) {
                c->request_done = 1;
                stream_c_close(c->ctx, c->req_body_data);
                run_jobs(c->ctx);
            }
        }
    }

    if (c->headers_done)
        pump_connection(c);
    if (c->response_done) {
        flush_write_buf(c);
        conn_free(c);
    }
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

    event_init();

    Listener listener = {
        .watch = { .callback = on_listen },
        .fd = listen_fd,
    };
    event_add(listen_fd, EPOLLIN, &listener.watch);

    fprintf(stderr, "listening on port %d\n", port);

    event_loop(&running);

    free(handler_source);
    close(listen_fd);
    event_cleanup();
    return 0;
}
