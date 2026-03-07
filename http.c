#include "http.h"
#include "stream.h"
#include <string.h>
#include <stdlib.h>
#include <ctype.h>

/* ---- HTTP Parser ---- */

int http_parse_headers(const char *buf, int len, HttpRequest *req)
{
    /* Find \r\n\r\n */
    const char *end = NULL;
    for (int i = 0; i + 3 < len; i++) {
        if (buf[i] == '\r' && buf[i+1] == '\n' &&
            buf[i+2] == '\r' && buf[i+3] == '\n') {
            end = buf + i;
            break;
        }
    }
    if (!end) return -1; /* incomplete */

    memset(req, 0, sizeof(*req));
    req->content_length = -1;
    req->header_end = (int)(end - buf) + 4;

    const char *p = buf;

    /* Request line: METHOD SP URL SP VERSION\r\n */
    req->method = p;
    while (p < end && *p != ' ') p++;
    if (p >= end) return -2;
    req->method_len = (int)(p - req->method);
    p++; /* skip space */

    req->url = p;
    while (p < end && *p != ' ') p++;
    if (p >= end) return -2;
    req->url_len = (int)(p - req->url);

    /* skip to end of request line */
    while (p < end && *p != '\n') p++;
    if (p >= end) return -2;
    p++; /* skip \n */

    /* Headers */
    req->header_count = 0;
    while (p < end && req->header_count < HTTP_MAX_HEADERS) {
        if (*p == '\r') break; /* empty line = end */

        /* Name */
        req->headers[req->header_count].name = p;
        while (p < end && *p != ':') p++;
        if (p >= end) return -2;
        req->headers[req->header_count].name_len =
            (int)(p - req->headers[req->header_count].name);
        p++; /* skip : */

        /* Skip optional whitespace */
        while (p < end && (*p == ' ' || *p == '\t')) p++;

        /* Value */
        req->headers[req->header_count].value = p;
        while (p < end && *p != '\r') p++;
        req->headers[req->header_count].value_len =
            (int)(p - req->headers[req->header_count].value);

        /* Check for Content-Length */
        int nlen = req->headers[req->header_count].name_len;
        const char *nname = req->headers[req->header_count].name;
        if (nlen == 14) {
            /* case-insensitive compare */
            int match = 1;
            const char *cl = "content-length";
            for (int i = 0; i < 14; i++) {
                if (tolower((unsigned char)nname[i]) != cl[i]) {
                    match = 0;
                    break;
                }
            }
            if (match) {
                req->content_length = 0;
                const char *v = req->headers[req->header_count].value;
                int vlen = req->headers[req->header_count].value_len;
                for (int i = 0; i < vlen; i++) {
                    if (v[i] >= '0' && v[i] <= '9')
                        req->content_length = req->content_length * 10 + (v[i] - '0');
                }
            }
        }

        req->header_count++;

        /* skip \r\n */
        if (p < end && *p == '\r') p++;
        if (p <= end && *p == '\n') p++;
    }

    return 0;
}

const char *http_reason(int status)
{
    switch (status) {
    case 200: return "OK";
    case 201: return "Created";
    case 204: return "No Content";
    case 301: return "Moved Permanently";
    case 302: return "Found";
    case 304: return "Not Modified";
    case 400: return "Bad Request";
    case 401: return "Unauthorized";
    case 403: return "Forbidden";
    case 404: return "Not Found";
    case 405: return "Method Not Allowed";
    case 500: return "Internal Server Error";
    default:  return "Unknown";
    }
}

/* ---- Response JS Class ---- */

static JSClassID response_class_id;

typedef struct {
    int status;
    JSValue headers; /* plain object */
    JSValue body;    /* ReadableStream */
} ResponseData;

static void response_finalizer(JSRuntime *rt, JSValue val)
{
    ResponseData *rd = JS_GetOpaque(val, response_class_id);
    if (!rd) return;
    JS_FreeValueRT(rt, rd->headers);
    JS_FreeValueRT(rt, rd->body);
    js_free_rt(rt, rd);
}

static void response_gc_mark(JSRuntime *rt, JSValueConst val,
                              JS_MarkFunc *mark_func)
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
    rd->body = JS_UNDEFINED;

    JSValue proto = JS_GetPropertyStr(ctx, new_target, "prototype");
    JSValue obj = JS_NewObjectProtoClass(ctx, proto, response_class_id);
    JS_FreeValue(ctx, proto);
    if (JS_IsException(obj)) {
        JS_FreeValue(ctx, rd->headers);
        js_free(ctx, rd);
        return JS_EXCEPTION;
    }
    JS_SetOpaque(obj, rd);

    /* Process body argument */
    if (argc > 0 && !JS_IsUndefined(argv[0]) && !JS_IsNull(argv[0])) {
        /* Check if it's a string */
        const char *str = JS_ToCString(ctx, argv[0]);
        if (str) {
            /* String body — wrap in a C-controlled ReadableStream */
            StreamData *sd;
            rd->body = stream_new_c_controlled(ctx, &sd);
            JSValue chunk = JS_NewString(ctx, str);
            stream_c_enqueue(ctx, sd, chunk);
            JS_FreeValue(ctx, chunk);
            stream_c_close(ctx, sd);
            JS_FreeCString(ctx, str);
        } else {
            /* Clear the pending exception from failed ToCString */
            JS_FreeValue(ctx, JS_GetException(ctx));
            /* Assume it's a ReadableStream */
            rd->body = JS_DupValue(ctx, argv[0]);
        }
    } else {
        /* No body — empty ReadableStream */
        StreamData *sd;
        rd->body = stream_new_c_controlled(ctx, &sd);
        stream_c_close(ctx, sd);
    }

    /* Process init argument */
    if (argc > 1 && !JS_IsUndefined(argv[1])) {
        JSValue status_val = JS_GetPropertyStr(ctx, argv[1], "status");
        if (!JS_IsUndefined(status_val)) {
            JS_ToInt32(ctx, &rd->status, status_val);
        }
        JS_FreeValue(ctx, status_val);

        JSValue hdrs = JS_GetPropertyStr(ctx, argv[1], "headers");
        if (!JS_IsUndefined(hdrs) && !JS_IsNull(hdrs)) {
            JS_FreeValue(ctx, rd->headers);
            rd->headers = JS_DupValue(ctx, hdrs);
        }
        JS_FreeValue(ctx, hdrs);
    }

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

int response_get(JSContext *ctx, JSValueConst resp, int *status,
                 JSValue *headers, JSValue *body)
{
    ResponseData *rd = JS_GetOpaque2(ctx, resp, response_class_id);
    if (!rd) return -1;
    *status = rd->status;
    *headers = JS_DupValue(ctx, rd->headers);
    *body = JS_DupValue(ctx, rd->body);
    return 0;
}

/* ---- Init ---- */

static JSClassDef response_class_def = {
    "Response",
    .finalizer = response_finalizer,
    .gc_mark = response_gc_mark,
};

void response_init(JSContext *ctx)
{
    JSRuntime *rt = JS_GetRuntime(ctx);

    JS_NewClassID(&response_class_id);
    JS_NewClass(rt, response_class_id, &response_class_def);

    JSValue global = JS_GetGlobalObject(ctx);

    JSValue proto = JS_NewObject(ctx);
    JS_SetPropertyFunctionList(ctx, proto, response_proto_funcs,
                               sizeof(response_proto_funcs) / sizeof(response_proto_funcs[0]));

    JSValue ctor = JS_NewCFunction2(ctx, response_constructor,
                                    "Response", 2,
                                    JS_CFUNC_constructor, 0);
    JS_SetConstructor(ctx, ctor, proto);
    JS_SetClassProto(ctx, response_class_id, proto);
    JS_SetPropertyStr(ctx, global, "Response", ctor);

    JS_FreeValue(ctx, global);
}
