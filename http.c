#include "http.h"
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <stdio.h>

/* ---- HTTP Parser ---- */

int http_parse_request(const char *buf, int len, HttpRequest *req)
{
    memset(req, 0, sizeof(*req));
    req->content_length = -1;

    /* Find \r\n\r\n */
    const char *end = NULL;
    for (int i = 0; i <= len - 4; i++) {
        if (buf[i] == '\r' && buf[i+1] == '\n' &&
            buf[i+2] == '\r' && buf[i+3] == '\n') {
            end = buf + i;
            break;
        }
    }
    if (!end) return 0; /* incomplete */

    req->header_end_offset = (int)(end - buf) + 4;

    /* Parse request line */
    const char *line_end = memchr(buf, '\r', len);
    if (!line_end) return -1;

    /* Method */
    const char *sp1 = memchr(buf, ' ', line_end - buf);
    if (!sp1) return -1;
    int method_len = (int)(sp1 - buf);
    req->method = malloc(method_len + 1);
    memcpy(req->method, buf, method_len);
    req->method[method_len] = '\0';

    /* URL */
    const char *url_start = sp1 + 1;
    const char *sp2 = memchr(url_start, ' ', line_end - url_start);
    if (!sp2) return -1;
    int url_len = (int)(sp2 - url_start);
    req->url = malloc(url_len + 1);
    memcpy(req->url, url_start, url_len);
    req->url[url_len] = '\0';

    /* Parse headers */
    const char *p = line_end + 2; /* skip \r\n */
    while (p < end) {
        const char *hline_end = memchr(p, '\r', (end + 2) - p);
        if (!hline_end) break;

        const char *colon = memchr(p, ':', hline_end - p);
        if (!colon) {
            p = hline_end + 2;
            continue;
        }

        if (req->header_count >= HTTP_MAX_HEADERS) break;

        int name_len = (int)(colon - p);
        req->headers[req->header_count].name = malloc(name_len + 1);
        memcpy(req->headers[req->header_count].name, p, name_len);
        req->headers[req->header_count].name[name_len] = '\0';

        /* Skip colon and leading whitespace */
        const char *val = colon + 1;
        while (val < hline_end && *val == ' ') val++;
        int val_len = (int)(hline_end - val);
        req->headers[req->header_count].value = malloc(val_len + 1);
        memcpy(req->headers[req->header_count].value, val, val_len);
        req->headers[req->header_count].value[val_len] = '\0';

        /* Check Content-Length */
        if (strcasecmp(req->headers[req->header_count].name, "Content-Length") == 0) {
            req->content_length = atoi(req->headers[req->header_count].value);
        }

        req->header_count++;
        p = hline_end + 2;
    }

    return 1;
}

void http_request_free(HttpRequest *req)
{
    free(req->method);
    free(req->url);
    for (int i = 0; i < req->header_count; i++) {
        free(req->headers[i].name);
        free(req->headers[i].value);
    }
    memset(req, 0, sizeof(*req));
}

int http_method_has_body(const char *method)
{
    return strcasecmp(method, "POST") == 0 ||
           strcasecmp(method, "PUT") == 0 ||
           strcasecmp(method, "PATCH") == 0;
}

const char *http_get_header(HttpRequest *req, const char *name)
{
    for (int i = 0; i < req->header_count; i++) {
        if (strcasecmp(req->headers[i].name, name) == 0)
            return req->headers[i].value;
    }
    return NULL;
}

/* ---- Request JS Class ---- */

static JSClassID request_class_id;

typedef struct {
    char *method;
    char *url;
    JSValue headers; /* plain JS object */
    JSValue body;    /* ReadableStream | JS_NULL */
} RequestData;

static void request_finalizer(JSRuntime *rt, JSValue val)
{
    RequestData *rd = JS_GetOpaque(val, request_class_id);
    if (!rd) return;
    free(rd->method);
    free(rd->url);
    JS_FreeValueRT(rt, rd->headers);
    JS_FreeValueRT(rt, rd->body);
    js_free_rt(rt, rd);
}

static void request_gc_mark(JSRuntime *rt, JSValueConst val, JS_MarkFunc *mark_func)
{
    RequestData *rd = JS_GetOpaque(val, request_class_id);
    if (!rd) return;
    JS_MarkValue(rt, rd->headers, mark_func);
    JS_MarkValue(rt, rd->body, mark_func);
}

static JSValue request_get_method(JSContext *ctx, JSValueConst this_val)
{
    RequestData *rd = JS_GetOpaque2(ctx, this_val, request_class_id);
    if (!rd) return JS_EXCEPTION;
    return JS_NewString(ctx, rd->method);
}

static JSValue request_get_url(JSContext *ctx, JSValueConst this_val)
{
    RequestData *rd = JS_GetOpaque2(ctx, this_val, request_class_id);
    if (!rd) return JS_EXCEPTION;
    return JS_NewString(ctx, rd->url);
}

static JSValue request_get_headers(JSContext *ctx, JSValueConst this_val)
{
    RequestData *rd = JS_GetOpaque2(ctx, this_val, request_class_id);
    if (!rd) return JS_EXCEPTION;
    return JS_DupValue(ctx, rd->headers);
}

static JSValue request_get_body(JSContext *ctx, JSValueConst this_val)
{
    RequestData *rd = JS_GetOpaque2(ctx, this_val, request_class_id);
    if (!rd) return JS_EXCEPTION;
    return JS_DupValue(ctx, rd->body);
}

static const JSCFunctionListEntry request_proto_funcs[] = {
    JS_CGETSET_DEF("method", request_get_method, NULL),
    JS_CGETSET_DEF("url", request_get_url, NULL),
    JS_CGETSET_DEF("headers", request_get_headers, NULL),
    JS_CGETSET_DEF("body", request_get_body, NULL),
};

/* ---- Response JS Class ---- */

static JSClassID response_class_id;

typedef struct {
    int status;
    JSValue headers; /* plain JS object */
    JSValue body;    /* string | ReadableStream | JS_NULL */
} ResponseData;

static void response_finalizer(JSRuntime *rt, JSValue val)
{
    ResponseData *rd = JS_GetOpaque(val, response_class_id);
    if (!rd) return;
    JS_FreeValueRT(rt, rd->headers);
    JS_FreeValueRT(rt, rd->body);
    js_free_rt(rt, rd);
}

static void response_gc_mark(JSRuntime *rt, JSValueConst val, JS_MarkFunc *mark_func)
{
    ResponseData *rd = JS_GetOpaque(val, response_class_id);
    if (!rd) return;
    JS_MarkValue(rt, rd->headers, mark_func);
    JS_MarkValue(rt, rd->body, mark_func);
}

static JSValue response_constructor(JSContext *ctx, JSValueConst new_target,
                                    int argc, JSValueConst *argv)
{
    ResponseData *rd = js_malloc(ctx, sizeof(ResponseData));
    if (!rd) return JS_EXCEPTION;

    rd->status = 200;
    rd->headers = JS_NewObject(ctx);
    rd->body = JS_NULL;

    /* body argument */
    if (argc > 0 && !JS_IsUndefined(argv[0]) && !JS_IsNull(argv[0])) {
        rd->body = JS_DupValue(ctx, argv[0]);
    }

    /* init argument: { status, headers } */
    if (argc > 1 && JS_IsObject(argv[1])) {
        JSValue status_val = JS_GetPropertyStr(ctx, argv[1], "status");
        if (!JS_IsUndefined(status_val)) {
            JS_ToInt32(ctx, &rd->status, status_val);
        }
        JS_FreeValue(ctx, status_val);

        JSValue hdrs = JS_GetPropertyStr(ctx, argv[1], "headers");
        if (JS_IsObject(hdrs)) {
            JS_FreeValue(ctx, rd->headers);
            rd->headers = JS_DupValue(ctx, hdrs);
        }
        JS_FreeValue(ctx, hdrs);
    }

    JSValue proto = JS_GetPropertyStr(ctx, new_target, "prototype");
    JSValue obj = JS_NewObjectProtoClass(ctx, proto, response_class_id);
    JS_FreeValue(ctx, proto);
    if (JS_IsException(obj)) {
        JS_FreeValue(ctx, rd->headers);
        JS_FreeValue(ctx, rd->body);
        js_free(ctx, rd);
        return JS_EXCEPTION;
    }
    JS_SetOpaque(obj, rd);
    return obj;
}

static JSValue response_get_status(JSContext *ctx, JSValueConst this_val)
{
    ResponseData *rd = JS_GetOpaque2(ctx, this_val, response_class_id);
    if (!rd) return JS_EXCEPTION;
    return JS_NewInt32(ctx, rd->status);
}

static JSValue response_get_headers(JSContext *ctx, JSValueConst this_val)
{
    ResponseData *rd = JS_GetOpaque2(ctx, this_val, response_class_id);
    if (!rd) return JS_EXCEPTION;
    return JS_DupValue(ctx, rd->headers);
}

static JSValue response_get_body(JSContext *ctx, JSValueConst this_val)
{
    ResponseData *rd = JS_GetOpaque2(ctx, this_val, response_class_id);
    if (!rd) return JS_EXCEPTION;
    return JS_DupValue(ctx, rd->body);
}

static const JSCFunctionListEntry response_proto_funcs[] = {
    JS_CGETSET_DEF("status", response_get_status, NULL),
    JS_CGETSET_DEF("headers", response_get_headers, NULL),
    JS_CGETSET_DEF("body", response_get_body, NULL),
};

/* ---- Class definitions ---- */

static JSClassDef request_class_def = {
    "Request",
    .finalizer = request_finalizer,
    .gc_mark = request_gc_mark,
};

static JSClassDef response_class_def = {
    "Response",
    .finalizer = response_finalizer,
    .gc_mark = response_gc_mark,
};

/* ---- Public API ---- */

void http_init(JSContext *ctx)
{
    JSRuntime *rt = JS_GetRuntime(ctx);

    JS_NewClassID(&request_class_id);
    JS_NewClassID(&response_class_id);

    JS_NewClass(rt, request_class_id, &request_class_def);
    JS_NewClass(rt, response_class_id, &response_class_def);

    JSValue global = JS_GetGlobalObject(ctx);

    /* Request — not constructible from JS */
    JSValue req_proto = JS_NewObject(ctx);
    JS_SetPropertyFunctionList(ctx, req_proto, request_proto_funcs,
                               sizeof(request_proto_funcs) / sizeof(request_proto_funcs[0]));
    JS_SetClassProto(ctx, request_class_id, req_proto);

    /* Response — constructible from JS */
    JSValue resp_proto = JS_NewObject(ctx);
    JS_SetPropertyFunctionList(ctx, resp_proto, response_proto_funcs,
                               sizeof(response_proto_funcs) / sizeof(response_proto_funcs[0]));
    JSValue resp_ctor = JS_NewCFunction2(ctx, response_constructor,
                                         "Response", 2,
                                         JS_CFUNC_constructor, 0);
    JS_SetConstructor(ctx, resp_ctor, resp_proto);
    JS_SetClassProto(ctx, response_class_id, resp_proto);
    JS_SetPropertyStr(ctx, global, "Response", resp_ctor);

    JS_FreeValue(ctx, global);
}

JSValue http_request_new(JSContext *ctx, const char *method, const char *url,
                         HttpRequest *parsed, JSValue body_stream)
{
    RequestData *rd = js_malloc(ctx, sizeof(RequestData));
    if (!rd) return JS_EXCEPTION;

    rd->method = strdup(method);
    rd->url = strdup(url);
    rd->body = JS_DupValue(ctx, body_stream);

    /* Build headers object */
    rd->headers = JS_NewObject(ctx);
    if (parsed) {
        for (int i = 0; i < parsed->header_count; i++) {
            JS_SetPropertyStr(ctx, rd->headers, parsed->headers[i].name,
                              JS_NewString(ctx, parsed->headers[i].value));
        }
    }

    JSValue obj = JS_NewObjectClass(ctx, request_class_id);
    if (JS_IsException(obj)) {
        free(rd->method);
        free(rd->url);
        JS_FreeValue(ctx, rd->headers);
        JS_FreeValue(ctx, rd->body);
        js_free(ctx, rd);
        return JS_EXCEPTION;
    }
    JS_SetOpaque(obj, rd);
    return obj;
}

int http_response_get_status(JSContext *ctx, JSValue response)
{
    ResponseData *rd = JS_GetOpaque2(ctx, response, response_class_id);
    if (!rd) return 500;
    return rd->status;
}

JSValue http_response_get_headers(JSContext *ctx, JSValue response)
{
    ResponseData *rd = JS_GetOpaque2(ctx, response, response_class_id);
    if (!rd) return JS_NewObject(ctx);
    return JS_DupValue(ctx, rd->headers);
}

JSValue http_response_get_body(JSContext *ctx, JSValue response)
{
    ResponseData *rd = JS_GetOpaque2(ctx, response, response_class_id);
    if (!rd) return JS_NULL;
    return JS_DupValue(ctx, rd->body);
}
