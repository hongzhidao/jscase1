#include "stream.h"
#include <stdlib.h>
#include <string.h>

static JSClassID stream_class_id;
static JSClassID reader_class_id;
static JSClassID controller_class_id;

/* ---- StreamData helpers ---- */

static StreamData *stream_data_new(JSContext *ctx)
{
    StreamData *sd = js_malloc(ctx, sizeof(StreamData));
    if (!sd) return NULL;
    memset(sd, 0, sizeof(*sd));
    sd->queue = NULL;
    sd->queue_len = 0;
    sd->queue_cap = 0;
    sd->pending_resolve = JS_UNDEFINED;
    sd->pending_reject = JS_UNDEFINED;
    sd->pull_fn = JS_UNDEFINED;
    sd->underlying_source = JS_UNDEFINED;
    sd->controller = JS_UNDEFINED;
    sd->state = STREAM_READABLE;
    sd->locked = 0;
    return sd;
}

static void queue_push(JSContext *ctx, StreamData *sd, JSValue val)
{
    if (sd->queue_len >= sd->queue_cap) {
        int new_cap = sd->queue_cap ? sd->queue_cap * 2 : 4;
        JSValue *nq = js_realloc(ctx, sd->queue, new_cap * sizeof(JSValue));
        if (!nq) return;
        sd->queue = nq;
        sd->queue_cap = new_cap;
    }
    sd->queue[sd->queue_len++] = JS_DupValue(ctx, val);
}

static JSValue queue_shift(JSContext *ctx, StreamData *sd)
{
    if (sd->queue_len == 0) return JS_UNDEFINED;
    JSValue val = sd->queue[0];
    memmove(sd->queue, sd->queue + 1, (sd->queue_len - 1) * sizeof(JSValue));
    sd->queue_len--;
    /* val already has a ref from when it was pushed */
    return val;
}

/* Make a {value, done} result object */
static JSValue make_read_result(JSContext *ctx, JSValue value, int done)
{
    JSValue obj = JS_NewObject(ctx);
    JS_SetPropertyStr(ctx, obj, "value", value); /* transfers ownership */
    JS_SetPropertyStr(ctx, obj, "done", JS_NewBool(ctx, done));
    return obj;
}

/* ---- Controller ---- */

static void controller_finalizer(JSRuntime *rt, JSValue val)
{
    (void)rt; (void)val;
    /* StreamData is owned by the ReadableStream, not the controller */
}

static JSValue controller_enqueue(JSContext *ctx, JSValueConst this_val,
                                  int argc, JSValueConst *argv)
{
    StreamData *sd = JS_GetOpaque(this_val, controller_class_id);
    if (!sd) return JS_ThrowTypeError(ctx, "not a controller");
    if (sd->state != STREAM_READABLE)
        return JS_ThrowTypeError(ctx, "stream is closed");

    JSValue chunk = argc > 0 ? argv[0] : JS_UNDEFINED;

    /* If there's a pending read, resolve it directly */
    if (!JS_IsUndefined(sd->pending_resolve)) {
        JSValue resolve = sd->pending_resolve;
        sd->pending_resolve = JS_UNDEFINED;
        JSValue reject = sd->pending_reject;
        sd->pending_reject = JS_UNDEFINED;

        JSValue result = make_read_result(ctx, JS_DupValue(ctx, chunk), 0);
        JSValue ret = JS_Call(ctx, resolve, JS_UNDEFINED, 1, &result);
        JS_FreeValue(ctx, ret);
        JS_FreeValue(ctx, result);
        JS_FreeValue(ctx, resolve);
        JS_FreeValue(ctx, reject);
        return JS_UNDEFINED;
    }

    queue_push(ctx, sd, chunk);
    return JS_UNDEFINED;
}

static JSValue controller_close(JSContext *ctx, JSValueConst this_val,
                                int argc, JSValueConst *argv)
{
    (void)argc; (void)argv;
    StreamData *sd = JS_GetOpaque(this_val, controller_class_id);
    if (!sd) return JS_ThrowTypeError(ctx, "not a controller");
    if (sd->state != STREAM_READABLE)
        return JS_ThrowTypeError(ctx, "stream already closed");

    sd->state = STREAM_CLOSED;

    /* If there's a pending read, resolve with done */
    if (!JS_IsUndefined(sd->pending_resolve)) {
        JSValue resolve = sd->pending_resolve;
        sd->pending_resolve = JS_UNDEFINED;
        JSValue reject = sd->pending_reject;
        sd->pending_reject = JS_UNDEFINED;

        JSValue result = make_read_result(ctx, JS_UNDEFINED, 1);
        JSValue ret = JS_Call(ctx, resolve, JS_UNDEFINED, 1, &result);
        JS_FreeValue(ctx, ret);
        JS_FreeValue(ctx, result);
        JS_FreeValue(ctx, resolve);
        JS_FreeValue(ctx, reject);
    }
    return JS_UNDEFINED;
}

static const JSCFunctionListEntry controller_proto_funcs[] = {
    JS_CFUNC_DEF("enqueue", 1, controller_enqueue),
    JS_CFUNC_DEF("close", 0, controller_close),
};

/* ---- Reader ---- */

static void reader_finalizer(JSRuntime *rt, JSValue val)
{
    (void)rt; (void)val;
}

static JSValue reader_read(JSContext *ctx, JSValueConst this_val,
                           int argc, JSValueConst *argv)
{
    (void)argc; (void)argv;
    StreamData *sd = JS_GetOpaque(this_val, reader_class_id);
    if (!sd) return JS_ThrowTypeError(ctx, "not a reader");

    /* Queue has data → immediate resolve */
    if (sd->queue_len > 0) {
        JSValue chunk = queue_shift(ctx, sd);
        JSValue result = make_read_result(ctx, chunk, 0);
        JSValue resolving[2];
        JSValue promise = JS_NewPromiseCapability(ctx, resolving);
        JSValue ret = JS_Call(ctx, resolving[0], JS_UNDEFINED, 1, &result);
        JS_FreeValue(ctx, ret);
        JS_FreeValue(ctx, result);
        JS_FreeValue(ctx, resolving[0]);
        JS_FreeValue(ctx, resolving[1]);
        return promise;
    }

    /* Closed and empty → done */
    if (sd->state == STREAM_CLOSED) {
        JSValue result = make_read_result(ctx, JS_UNDEFINED, 1);
        JSValue resolving[2];
        JSValue promise = JS_NewPromiseCapability(ctx, resolving);
        JSValue ret = JS_Call(ctx, resolving[0], JS_UNDEFINED, 1, &result);
        JS_FreeValue(ctx, ret);
        JS_FreeValue(ctx, result);
        JS_FreeValue(ctx, resolving[0]);
        JS_FreeValue(ctx, resolving[1]);
        return promise;
    }

    /* Queue empty, not closed → create pending promise */
    JSValue resolving[2];
    JSValue promise = JS_NewPromiseCapability(ctx, resolving);
    sd->pending_resolve = resolving[0];
    sd->pending_reject = resolving[1];

    /* Call pull if available */
    if (!JS_IsUndefined(sd->pull_fn)) {
        JSValue ret = JS_Call(ctx, sd->pull_fn, sd->underlying_source, 1, &sd->controller);
        if (JS_IsException(ret)) {
            /* Reject the pending promise */
            JSValue exc = JS_GetException(ctx);
            if (!JS_IsUndefined(sd->pending_reject)) {
                JSValue rr = JS_Call(ctx, sd->pending_reject, JS_UNDEFINED, 1, &exc);
                JS_FreeValue(ctx, rr);
                JS_FreeValue(ctx, sd->pending_resolve);
                JS_FreeValue(ctx, sd->pending_reject);
                sd->pending_resolve = JS_UNDEFINED;
                sd->pending_reject = JS_UNDEFINED;
            }
            JS_FreeValue(ctx, exc);
        }
        JS_FreeValue(ctx, ret);
    }

    return promise;
}

static const JSCFunctionListEntry reader_proto_funcs[] = {
    JS_CFUNC_DEF("read", 0, reader_read),
};

/* ---- ReadableStream ---- */

static void stream_finalizer(JSRuntime *rt, JSValue val)
{
    StreamData *sd = JS_GetOpaque(val, stream_class_id);
    if (!sd) return;
    for (int i = 0; i < sd->queue_len; i++)
        JS_FreeValueRT(rt, sd->queue[i]);
    js_free_rt(rt, sd->queue);
    JS_FreeValueRT(rt, sd->pending_resolve);
    JS_FreeValueRT(rt, sd->pending_reject);
    JS_FreeValueRT(rt, sd->pull_fn);
    JS_FreeValueRT(rt, sd->underlying_source);
    JS_FreeValueRT(rt, sd->controller);
    js_free_rt(rt, sd);
}

static void stream_gc_mark(JSRuntime *rt, JSValueConst val, JS_MarkFunc *mark_func)
{
    StreamData *sd = JS_GetOpaque(val, stream_class_id);
    if (!sd) return;
    for (int i = 0; i < sd->queue_len; i++)
        JS_MarkValue(rt, sd->queue[i], mark_func);
    JS_MarkValue(rt, sd->pending_resolve, mark_func);
    JS_MarkValue(rt, sd->pending_reject, mark_func);
    JS_MarkValue(rt, sd->pull_fn, mark_func);
    JS_MarkValue(rt, sd->underlying_source, mark_func);
    JS_MarkValue(rt, sd->controller, mark_func);
}

static JSValue stream_constructor(JSContext *ctx, JSValueConst new_target,
                                  int argc, JSValueConst *argv)
{
    StreamData *sd = stream_data_new(ctx);
    if (!sd) return JS_EXCEPTION;

    JSValue proto = JS_GetPropertyStr(ctx, new_target, "prototype");
    JSValue obj = JS_NewObjectProtoClass(ctx, proto, stream_class_id);
    JS_FreeValue(ctx, proto);
    if (JS_IsException(obj)) {
        js_free(ctx, sd);
        return JS_EXCEPTION;
    }
    JS_SetOpaque(obj, sd);

    /* Create controller */
    JSValue ctrl = JS_NewObjectClass(ctx, controller_class_id);
    JS_SetOpaque(ctrl, sd);
    sd->controller = JS_DupValue(ctx, ctrl);

    /* Process underlyingSource if provided */
    if (argc > 0 && !JS_IsUndefined(argv[0])) {
        sd->underlying_source = JS_DupValue(ctx, argv[0]);

        /* Extract pull */
        JSValue pull = JS_GetPropertyStr(ctx, argv[0], "pull");
        if (!JS_IsUndefined(pull) && !JS_IsNull(pull))
            sd->pull_fn = pull;
        else
            JS_FreeValue(ctx, pull);

        /* Call start(controller) */
        JSValue start = JS_GetPropertyStr(ctx, argv[0], "start");
        if (!JS_IsUndefined(start) && !JS_IsNull(start)) {
            JSValue ret = JS_Call(ctx, start, argv[0], 1, &ctrl);
            JS_FreeValue(ctx, ret);
        }
        JS_FreeValue(ctx, start);
    }

    JS_FreeValue(ctx, ctrl);
    return obj;
}

static JSValue stream_getReader(JSContext *ctx, JSValueConst this_val,
                                int argc, JSValueConst *argv)
{
    (void)argc; (void)argv;
    StreamData *sd = JS_GetOpaque2(ctx, this_val, stream_class_id);
    if (!sd) return JS_EXCEPTION;
    if (sd->locked)
        return JS_ThrowTypeError(ctx, "ReadableStream is locked");

    sd->locked = 1;
    JSValue reader = JS_NewObjectClass(ctx, reader_class_id);
    JS_SetOpaque(reader, sd);
    return reader;
}

static const JSCFunctionListEntry stream_proto_funcs[] = {
    JS_CFUNC_DEF("getReader", 0, stream_getReader),
};

/* ---- C-side API ---- */

void stream_c_enqueue(JSContext *ctx, StreamData *sd, JSValue chunk)
{
    if (sd->state != STREAM_READABLE) return;

    if (!JS_IsUndefined(sd->pending_resolve)) {
        JSValue resolve = sd->pending_resolve;
        sd->pending_resolve = JS_UNDEFINED;
        JSValue reject = sd->pending_reject;
        sd->pending_reject = JS_UNDEFINED;

        JSValue result = make_read_result(ctx, JS_DupValue(ctx, chunk), 0);
        JSValue ret = JS_Call(ctx, resolve, JS_UNDEFINED, 1, &result);
        JS_FreeValue(ctx, ret);
        JS_FreeValue(ctx, result);
        JS_FreeValue(ctx, resolve);
        JS_FreeValue(ctx, reject);
        return;
    }

    queue_push(ctx, sd, chunk);
}

void stream_c_close(JSContext *ctx, StreamData *sd)
{
    if (sd->state != STREAM_READABLE) return;
    sd->state = STREAM_CLOSED;

    if (!JS_IsUndefined(sd->pending_resolve)) {
        JSValue resolve = sd->pending_resolve;
        sd->pending_resolve = JS_UNDEFINED;
        JSValue reject = sd->pending_reject;
        sd->pending_reject = JS_UNDEFINED;

        JSValue result = make_read_result(ctx, JS_UNDEFINED, 1);
        JSValue ret = JS_Call(ctx, resolve, JS_UNDEFINED, 1, &result);
        JS_FreeValue(ctx, ret);
        JS_FreeValue(ctx, result);
        JS_FreeValue(ctx, resolve);
        JS_FreeValue(ctx, reject);
    }
}

StreamData *stream_get_data(JSContext *ctx, JSValueConst obj)
{
    return JS_GetOpaque2(ctx, obj, stream_class_id);
}

JSValue stream_new_c_controlled(JSContext *ctx, StreamData **out)
{
    StreamData *sd = stream_data_new(ctx);
    if (!sd) return JS_EXCEPTION;

    JSValue obj = JS_NewObjectClass(ctx, stream_class_id);
    if (JS_IsException(obj)) {
        js_free(ctx, sd);
        return JS_EXCEPTION;
    }
    JS_SetOpaque(obj, sd);

    JSValue ctrl = JS_NewObjectClass(ctx, controller_class_id);
    JS_SetOpaque(ctrl, sd);
    sd->controller = JS_DupValue(ctx, ctrl);
    JS_FreeValue(ctx, ctrl);

    if (out) *out = sd;
    return obj;
}

/* ---- Init ---- */

static JSClassDef stream_class_def = {
    "ReadableStream",
    .finalizer = stream_finalizer,
    .gc_mark = stream_gc_mark,
};

static JSClassDef reader_class_def = {
    "ReadableStreamDefaultReader",
    .finalizer = reader_finalizer,
};

static JSClassDef controller_class_def = {
    "ReadableStreamDefaultController",
    .finalizer = controller_finalizer,
};

void stream_init(JSContext *ctx)
{
    JSRuntime *rt = JS_GetRuntime(ctx);

    JS_NewClassID(&stream_class_id);
    JS_NewClassID(&reader_class_id);
    JS_NewClassID(&controller_class_id);

    JS_NewClass(rt, stream_class_id, &stream_class_def);
    JS_NewClass(rt, reader_class_id, &reader_class_def);
    JS_NewClass(rt, controller_class_id, &controller_class_def);

    JSValue global = JS_GetGlobalObject(ctx);

    /* ReadableStream */
    JSValue stream_proto = JS_NewObject(ctx);
    JS_SetPropertyFunctionList(ctx, stream_proto, stream_proto_funcs,
                               sizeof(stream_proto_funcs) / sizeof(stream_proto_funcs[0]));
    JSValue stream_ctor = JS_NewCFunction2(ctx, stream_constructor,
                                           "ReadableStream", 1,
                                           JS_CFUNC_constructor, 0);
    JS_SetConstructor(ctx, stream_ctor, stream_proto);
    JS_SetClassProto(ctx, stream_class_id, stream_proto);
    JS_SetPropertyStr(ctx, global, "ReadableStream", stream_ctor);

    /* ReadableStreamDefaultReader (not directly constructible from JS) */
    JSValue reader_proto = JS_NewObject(ctx);
    JS_SetPropertyFunctionList(ctx, reader_proto, reader_proto_funcs,
                               sizeof(reader_proto_funcs) / sizeof(reader_proto_funcs[0]));
    JS_SetClassProto(ctx, reader_class_id, reader_proto);

    /* ReadableStreamDefaultController (not directly constructible from JS) */
    JSValue ctrl_proto = JS_NewObject(ctx);
    JS_SetPropertyFunctionList(ctx, ctrl_proto, controller_proto_funcs,
                               sizeof(controller_proto_funcs) / sizeof(controller_proto_funcs[0]));
    JS_SetClassProto(ctx, controller_class_id, ctrl_proto);

    JS_FreeValue(ctx, global);
}
