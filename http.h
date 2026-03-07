#ifndef HTTP_H
#define HTTP_H

#include "quickjs.h"
#include "stream.h"

#define HTTP_MAX_HEADERS 64
#define HTTP_MAX_HEADER_SIZE 8192

typedef struct {
    char *name;
    char *value;
} HttpHeader;

typedef struct {
    char *method;
    char *url;
    HttpHeader headers[HTTP_MAX_HEADERS];
    int header_count;
    int content_length;    /* -1 if not present */
    int header_end_offset; /* offset past \r\n\r\n */
} HttpRequest;

/* Parse HTTP request headers from buffer.
   Returns: 1 = complete, 0 = incomplete, -1 = error */
int http_parse_request(const char *buf, int len, HttpRequest *req);

/* Free parsed request fields */
void http_request_free(HttpRequest *req);

/* Check if method typically has a body */
int http_method_has_body(const char *method);

/* Case-insensitive header lookup */
const char *http_get_header(HttpRequest *req, const char *name);

/* Register Request and Response JS classes */
void http_init(JSContext *ctx);

/* Create a Request JS object from C-side parsed data.
   body_stream: ReadableStream | JS_NULL */
JSValue http_request_new(JSContext *ctx, const char *method, const char *url,
                         HttpRequest *parsed, JSValue body_stream);

/* Extract fields from a Response JS object */
int http_response_get_status(JSContext *ctx, JSValue response);
JSValue http_response_get_headers(JSContext *ctx, JSValue response);
JSValue http_response_get_body(JSContext *ctx, JSValue response);

#endif
