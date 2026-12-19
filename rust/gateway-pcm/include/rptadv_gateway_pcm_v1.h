/* SPDX-License-Identifier: GPL-2.0-or-later */
#ifndef RPTADV_GATEWAY_PCM_V1_H
#define RPTADV_GATEWAY_PCM_V1_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Each handle is owned by one caller and used by one thread at a time. The
 * pump and audio handles may be used on different threads. Stop both users
 * and destroy all handles before unloading the library. */
struct rptadv_pcm_offer;
struct rptadv_pcm_pump;
struct rptadv_pcm_audio;
struct rptadv_pcm_events;
struct rptadv_pcm_lease;
struct rptadv_pcm_scheduled_send;
struct rptadv_pcm_scheduled_receive;

enum { RPTADV_PCM_MAX_FRAMES = 960 };

struct rptadv_pcm_grant_v1 {
    uint8_t station[16], worker[16], endpoint[16];
    uint64_t generation, downlink, uplink, expires;
    uint32_t rate;
};

struct rptadv_pcm_ends_v1 {
    struct rptadv_pcm_pump *pump;
    struct rptadv_pcm_audio *audio;
};

struct rptadv_pcm_block_v1 {
    uint64_t position, expires;
    uint32_t count;
    float samples[RPTADV_PCM_MAX_FRAMES];
};

/* Tags: 0 audio receipt; 1 ASCII DTMF; 2 DTMF receipt; 3 remote key.
 * Receipts and key take values 0 or 1. A remote key is not local PTT. */
struct rptadv_pcm_event_v1 {
    uint64_t token, expires;
    uint8_t tag, value;
};

/* A zero-length block ends the burst. The output token is not input. */
struct rptadv_pcm_scheduled_v1 {
    uint64_t token, position, expires;
    uint32_t timestamp_ms, count;
    uint8_t reset;
    float samples[RPTADV_PCM_MAX_FRAMES];
};

struct rptadv_pcm_sdk_v1 {
    size_t size;
    uint64_t (*clock_ns)(void);
    /* Borrows fd for the call; returns NULL on failure. */
    struct rptadv_pcm_offer *(*offer)(int32_t fd, const struct rptadv_pcm_grant_v1 *grant);
    /* Consumes offer even on failure; writes out only on success (0). */
    int32_t (*confirm)(struct rptadv_pcm_offer *offer, struct rptadv_pcm_ends_v1 *out);
    void (*drop_offer)(struct rptadv_pcm_offer *offer);
    /* Runs one transport turn; returns 0 on success, -1 on failure. */
    int32_t (*pump)(struct rptadv_pcm_pump *pump, uint64_t now);
    void (*drop_pump)(struct rptadv_pcm_pump *pump);
    /* Returns 1 for an accepted block, 0 when not accepted, or -1 on an
     * invalid argument. count is in frames and samples holds count floats. */
    int32_t (*publish)(struct rptadv_pcm_audio *audio, uint64_t now,
                       uint64_t position, uint64_t expires,
                       const float *samples, uint32_t count);
    /* Returns 1 and writes out on success, 0 when empty, -1 for invalid args. */
    int32_t (*receive)(struct rptadv_pcm_audio *audio, uint64_t now,
                       struct rptadv_pcm_block_v1 *out);
    void (*drop_audio)(struct rptadv_pcm_audio *audio);
    int32_t (*audio_active)(const struct rptadv_pcm_audio *audio, uint64_t now);
    /* Call these only after negotiating matching capabilities. */
    struct rptadv_pcm_events *(*open_events)(struct rptadv_pcm_pump *pump);
    int32_t (*send_event)(struct rptadv_pcm_events *events, uint64_t now,
                          const struct rptadv_pcm_event_v1 *event);
    int32_t (*receive_event)(struct rptadv_pcm_events *events, uint64_t now,
                             struct rptadv_pcm_event_v1 *out);
    void (*drop_events)(struct rptadv_pcm_events *events);
    struct rptadv_pcm_lease *(*claim_lease)(struct rptadv_pcm_pump *pump,
                                          struct rptadv_pcm_audio *audio);
    /* Only call after the same new deadline has been authenticated. */
    int32_t (*renew)(const struct rptadv_pcm_lease *lease, uint64_t now,
                     const struct rptadv_pcm_grant_v1 *grant);
    void (*drop_lease)(struct rptadv_pcm_lease *lease);
    struct rptadv_pcm_scheduled_send *(*open_scheduled_send)(struct rptadv_pcm_pump *pump);
    /* 1 writes token; 0 requests retry without advancing; -1 rejects. */
    int32_t (*submit_scheduled)(struct rptadv_pcm_scheduled_send *send, uint64_t now,
                                const struct rptadv_pcm_scheduled_v1 *span, uint64_t *token);
    void (*drop_scheduled_send)(struct rptadv_pcm_scheduled_send *send);
    struct rptadv_pcm_scheduled_receive *(*open_scheduled_receive)(struct rptadv_pcm_pump *pump);
    /* 1 writes out; 0 is empty; -1 means invalid arguments. */
    int32_t (*receive_scheduled)(struct rptadv_pcm_scheduled_receive *recv, uint64_t now,
                                 struct rptadv_pcm_scheduled_v1 *out);
    void (*drop_scheduled_receive)(struct rptadv_pcm_scheduled_receive *recv);
    /* Appended worker capability. Call only with an authenticated borrowed
     * control fd and its exact grant. 1 writes out; 0 means no marker was
     * consumed (retry only on control readiness); -2 refuses an authenticated
     * grant after complete exact Attach framing; -3 is an invalid argument;
     * -1 is terminal descriptor, credential,
     * framing, or other I/O failure. */
    int32_t (*accept_offer)(int32_t control_fd, const struct rptadv_pcm_grant_v1 *grant,
                            struct rptadv_pcm_ends_v1 *out);
    /* Current exclusive monotonic deadline; 0 after retirement. */
    uint64_t (*lease_expires)(const struct rptadv_pcm_lease *lease);
    /* Optional timed worker PCM; use only after matching route capability.
     * original_rx_ns is the immutable original CLOCK_MONOTONIC receive reading. */
    int32_t (*publish_received)(struct rptadv_pcm_audio *audio, uint64_t now,
                                uint64_t position, uint64_t expires, uint64_t original_rx_ns,
                                const float *samples, uint32_t count);
    /* On status 1, writes a block and origin (0 for legacy PCM); otherwise
     * neither output is written. The two output ranges must not overlap. */
    int32_t (*receive_with_origin)(struct rptadv_pcm_audio *audio, uint64_t now,
                                   struct rptadv_pcm_block_v1 *out, uint64_t *original_rx_ns);
};

/* Immutable for the life of the library. Check size before using a slot. */
const struct rptadv_pcm_sdk_v1 *rptadv_gateway_pcm_v1(void);

/* Optional ordered hard-release descriptor capability. This separate size-gated
 * table does not change the PCM SDK table, record or older signed profiles. */
struct rptadv_pcm_sideband_v1 {
    size_t size;
    /* Fixed 'R' ancillary marker. The caller supplies an already connected
     * Unix stream endpoint as child. Both descriptors are borrowed. */
    int32_t (*offer_release)(int32_t control_fd, int32_t child_fd);
    /* On success returns an owned Unix stream descriptor. Checks ancillary
     * framing and socket family/type, not whether the socket is connected.
     * -2 is would-block without consuming a marker; -1 is terminal. */
    int32_t (*take_release)(int32_t control_fd, int32_t *child_fd);
};
const struct rptadv_pcm_sideband_v1 *rptadv_gateway_pcm_sideband_v1(void);

#ifdef __cplusplus
}
#endif

#endif
