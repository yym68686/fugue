/* SPDX-License-Identifier: GPL-2.0-or-later */
/* Body accounting for the pinned HAProxy binary. */
#include <stdint.h>
#include <stdio.h>
#include <inttypes.h>
#include <sys/un.h>
#include <sys/socket.h>
#include <unistd.h>
#include <stdlib.h>
#include <string.h>
#include <haproxy/api.h>
#include <haproxy/filters.h>
#include <haproxy/http_ana-t.h>
#include <haproxy/htx.h>
#include <haproxy/sample.h>
#include <haproxy/stream.h>
#include <haproxy/vars.h>
#include <haproxy/time.h>

struct edge_body {
    int64_t bytes;
    int complete;
    unsigned int checkpoint;
};

static int meter_start(struct stream *s, struct filter *f, struct channel *channel)
{
    if (!f->ctx)
        f->ctx = calloc(2, sizeof(struct edge_body));
    if (!f->ctx)
        return -1;
    ((struct edge_body *)f->ctx)[CHN_IDX(channel)].checkpoint = now_ms;
    register_data_filter(s, channel, f);
    return 1;
}

static void meter_free(struct stream *s, struct filter *f)
{
    free(f->ctx);
}

/* Progress is cumulative. Never invoke an interpreter or block on disk,
 * a receipt, or a full socket in the DATA callback. A busy receiver leaves
 * the snapshot due on the next payload. Upload and terminal acknowledgements
 * still use the ordered reliable channel. This build runs one event thread. */
static int snapshot(struct stream *s, struct edge_body *body)
{
    static int fd = -1;
    struct sample token = {0};
    const char *path = getenv("FUGUE_PROGRESS_SOCKET");
    char data[96];
    int n;

    if (!path)
        return 1;
    smp_set_owner(&token, s->be, s->sess, s, SMP_OPT_DIR_RES | SMP_OPT_FINAL);
    if (!vars_get_by_name("txn.token", 9, &token, NULL) ||
        token.data.type != SMP_T_STR || token.data.u.str.data != 32)
        return 1;
    n = snprintf(data, sizeof(data), "%.32s progress %" PRId64 " %" PRId64,
                 token.data.u.str.area, body[0].bytes, body[1].bytes);
    if (n < 0 || (size_t)n >= sizeof(data))
        return 0;

    if (fd == -1) {
        struct sockaddr_un addr = { .sun_family = AF_UNIX };
        if (strlen(path) >= sizeof(addr.sun_path))
            return 0;
        memcpy(addr.sun_path, path, strlen(path) + 1);
        fd = socket(AF_UNIX, SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
        if (fd == -1)
            return 0;
        if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) == -1) {
            close(fd);
            fd = -1;
            return 0;
        }
    }
    return send(fd, data, n, MSG_DONTWAIT | MSG_NOSIGNAL) == n;
}

/* Offset and length include internal HTX blocks. Exclude headers and trailers. */
static int meter_payload(struct stream *s, struct filter *f, struct http_msg *msg,
                         unsigned int offset, unsigned int len)
{
    struct edge_body *state = (struct edge_body *)f->ctx + CHN_IDX(msg->chn);
    struct htx *htx = htxbuf(&msg->chn->buf);
    struct htx_ret start = htx_find_offset(htx, offset);
    struct htx_blk *blk = start.blk;
    uint32_t skip = start.ret, left = len;

    while (left && blk) {
        uint32_t n = htx_get_blksz(blk);
        if (skip > n)
            return -1;
        n -= skip;
        if (n > left)
            n = left;
        if (htx_get_blk_type(blk) == HTX_BLK_DATA) {
            if (state->bytes > INT64_MAX - n)
                return -1;
            state->bytes += n;
        }
        left -= n;
        skip = 0;
        blk = htx_get_next_blk(htx, blk);
    }
    if (!left && (unsigned int)(now_ms - state->checkpoint) >= 60000 &&
        snapshot(s, f->ctx))
        state->checkpoint = now_ms;
    return left ? -1 : (int)len;
}

/* Publish each direction once. Canceled bodies retain their actual length.
 * Byte counts include only forwarded DATA, even for a message with trailers.
 * A matching content length alone never proves that a transfer completed. */
static int publish(struct stream *s, struct filter *f, struct channel *channel, int complete)
{
    int response = channel == &s->res;
    struct edge_body *state;
    struct sample value = {0};
    const char *bytes = response ? "txn.fugue_down" : "txn.fugue_up";
    const char *eom = response ? "txn.fugue_down_eom" : "txn.fugue_up_eom";
    int dir = response ? SMP_OPT_DIR_RES : SMP_OPT_DIR_REQ;

    if (!f->ctx)
        return -1;
    state = (struct edge_body *)f->ctx + CHN_IDX(channel);
    if (state->complete)
        return 1;
    smp_set_owner(&value, s->be, s->sess, s, dir | SMP_OPT_FINAL);
    value.data.type = SMP_T_SINT;
    value.data.u.sint = state->bytes;
    if (!vars_set_by_name(bytes, strlen(bytes), &value))
        return -1;
    value.data.u.sint = complete;
    if (!vars_set_by_name(eom, strlen(eom), &value))
        return -1;
    state->complete = complete;
    return 1;
}

/* The request analyzer can stay attached until the response ends. Publish
 * upload completion at EOM so a long SSE stream cannot pin both buffers. */
static int meter_eom(struct stream *s, struct filter *f, struct http_msg *msg)
{
    return publish(s, f, msg->chn, 1);
}

static int meter_end(struct stream *s, struct filter *f, struct channel *channel)
{
    return publish(s, f, channel, 0);
}

static struct flt_ops meter_ops = {
    .channel_start_analyze = meter_start,
    .http_payload = meter_payload,
    .http_end = meter_eom,
    .channel_end_analyze = meter_end,
    .detach = meter_free,
};

static int meter_parse(char **args, int *pos, struct proxy *px, struct flt_conf *cfg,
                       char **err, void *priv)
{
    cfg->id = "fugue-body";
    cfg->ops = &meter_ops;
    cfg->flags |= FLT_CFG_FL_HTX;
    (*pos)++;
    return 0;
}
static struct flt_kw_list meter_keywords = { "FUGUE", {}, {
    { "fugue-body", meter_parse, NULL },
    { NULL, NULL, NULL },
}};
INITCALL1(STG_REGISTER, flt_register_keywords, &meter_keywords);
