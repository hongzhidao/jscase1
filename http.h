#ifndef HTTP_H
#define HTTP_H

#include "quickjs.h"

#define HTTP_MAX_HEADERS 64

typedef struct {
    const char *method;     /* points into buf */
    int method_len;
    const char *url;        /* points into buf */
    int url_len;
    struct {
        const char *name;   /* points into buf */
        int name_len;
        const char *value;  /* points into buf */
        int value_len;
    } headers[HTTP_MAX_HEADERS];
    int header_count;
    int content_length;     /* -1 if not present */
    int header_end;         /* offset past \r\n\r\n in buf */
} HttpRequest;

/* Parse HTTP request headers from buf[0..len).
 * Returns 0 if headers are complete and parsed OK.
 * Returns -1 if headers are incomplete (need more data).
 * Returns -2 on parse error. */
int http_parse_headers(const char *buf, int len, HttpRequest *req);

/* Get the reason phrase for a status code */
const char *http_reason(int status);

/* Register Response class on the global object */
void response_init(JSContext *ctx);

/* Extract status, headers object, and body stream from a Response JSValue.
 * Returns 0 on success, -1 if not a Response. */
int response_get(JSContext *ctx, JSValueConst resp, int *status,
                 JSValue *headers, JSValue *body);

#endif
