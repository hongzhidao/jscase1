#ifndef STREAM_H
#define STREAM_H

#include "quickjs.h"

typedef enum {
    STREAM_READABLE,
    STREAM_CLOSED,
} StreamState;

typedef struct StreamData {
    JSValue *queue;
    int queue_len;
    int queue_cap;
    JSValue pending_resolve;
    JSValue pending_reject;
    JSValue pull_fn;
    JSValue underlying_source;
    JSValue controller;
    StreamState state;
    int locked;
} StreamData;

/* Register ReadableStream / Reader / Controller classes in the runtime */
void stream_init(JSContext *ctx);

/* C-side API for pushing data / closing a stream */
void stream_c_enqueue(JSContext *ctx, StreamData *sd, JSValue chunk);
void stream_c_close(JSContext *ctx, StreamData *sd);

/* Get StreamData pointer from a ReadableStream JSValue */
StreamData *stream_get_data(JSContext *ctx, JSValueConst obj);

/* Create a ReadableStream with no underlying source (C-controlled) */
JSValue stream_new_c_controlled(JSContext *ctx, StreamData **out);

#endif
