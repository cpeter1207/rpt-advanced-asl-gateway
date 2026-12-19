/* Test-only deliberately invalid SDK outputs. No transport or production path. */
#include "rptadv_gateway_pcm_v1.h"

struct rptadv_pcm_offer { unsigned dummy; };
struct rptadv_pcm_pump { unsigned dummy; };
struct rptadv_pcm_audio { unsigned dummy; };
struct rptadv_pcm_events { unsigned dummy; };
struct rptadv_pcm_scheduled_receive { unsigned dummy; };
static struct rptadv_pcm_offer offered;
static struct rptadv_pcm_pump pump_handle;
static struct rptadv_pcm_audio audio_handle;
static struct rptadv_pcm_events event_handle;
static struct rptadv_pcm_scheduled_receive receive_handle;

static uint64_t clock_ns(void) { return 10; }
static struct rptadv_pcm_offer *offer(int32_t fd, const struct rptadv_pcm_grant_v1 *grant)
{ (void)fd; (void)grant; return &offered; }
static int32_t confirm(struct rptadv_pcm_offer *offerp, struct rptadv_pcm_ends_v1 *out)
{ (void)offerp; *out = (struct rptadv_pcm_ends_v1){&pump_handle, &audio_handle}; return 0; }
static int32_t pump(struct rptadv_pcm_pump *h, uint64_t now)
{ (void)h; (void)now; return 0; }
static int32_t publish(struct rptadv_pcm_audio *h, uint64_t now, uint64_t p, uint64_t end,
                       const float *pcm, uint32_t n)
{ (void)h; (void)now; (void)p; (void)end; (void)pcm; (void)n; return 0; }
static int32_t receive(struct rptadv_pcm_audio *h, uint64_t now, struct rptadv_pcm_block_v1 *out)
{
    (void)h;
    if (now == 2) return -1;
    *out = (struct rptadv_pcm_block_v1){0};
    if (now == 1) out->count = RPTADV_PCM_MAX_FRAMES + 1;
    return 1;
}
static int32_t active(const struct rptadv_pcm_audio *h, uint64_t now)
{ (void)h; (void)now; return 0; }
static struct rptadv_pcm_events *open_events(struct rptadv_pcm_pump *p)
{ (void)p; return &event_handle; }
static int32_t send_event(struct rptadv_pcm_events *h, uint64_t now, const struct rptadv_pcm_event_v1 *e)
{ (void)h; (void)now; (void)e; return -1; }
static int32_t receive_event(struct rptadv_pcm_events *h, uint64_t now, struct rptadv_pcm_event_v1 *out)
{ (void)h; (void)now; (void)out; return -1; }
static struct rptadv_pcm_scheduled_receive *open_scheduled_receive(struct rptadv_pcm_pump *p)
{ (void)p; return &receive_handle; }
static int32_t receive_scheduled(struct rptadv_pcm_scheduled_receive *h, uint64_t now,
                                 struct rptadv_pcm_scheduled_v1 *out)
{ (void)h; (void)now; (void)out; return -1; }
static int32_t invalid_offer(int32_t fd, const struct rptadv_pcm_grant_v1 *grant,
                             struct rptadv_pcm_ends_v1 *out)
{ (void)fd; (void)grant; (void)out; return -3; }
static void drop_offer(struct rptadv_pcm_offer *h) { (void)h; }
static void drop_pump(struct rptadv_pcm_pump *h) { (void)h; }
static void drop_audio(struct rptadv_pcm_audio *h) { (void)h; }
static void drop_events(struct rptadv_pcm_events *h) { (void)h; }
static void drop_scheduled_receive(struct rptadv_pcm_scheduled_receive *h) { (void)h; }

static int32_t reject_timed_publish(struct rptadv_pcm_audio *h, uint64_t now,
                                    uint64_t position, uint64_t deadline, uint64_t origin,
                                    const float *pcm, uint32_t count)
{
    (void)h; (void)now; (void)position; (void)deadline; (void)origin; (void)pcm; (void)count;
    return -1;
}
const struct rptadv_pcm_sdk_v1 *rptadv_gateway_pcm_v1(void)
{
    static struct rptadv_pcm_sdk_v1 table = {
        .size=sizeof table, .clock_ns=clock_ns, .offer=offer, .confirm=confirm,
        .drop_offer=drop_offer, .pump=pump, .drop_pump=drop_pump,
        .publish=publish, .receive=receive, .drop_audio=drop_audio,
        .audio_active=active, .open_events=open_events, .send_event=send_event,
        .receive_event=receive_event, .drop_events=drop_events,
        .open_scheduled_receive=open_scheduled_receive, .receive_scheduled=receive_scheduled,
        .drop_scheduled_receive=drop_scheduled_receive,
        .accept_offer=invalid_offer,
        .publish_received=reject_timed_publish,
    };
#ifdef LEGACY
    table.size = offsetof(struct rptadv_pcm_sdk_v1, accept_offer);
#endif
#ifdef INCOMPLETE
    table.receive = NULL;
#endif
    return &table;
}

#if defined(RELEASE_NULL) || defined(RELEASE_SHORT) || defined(RELEASE_NO_OFFER) || defined(RELEASE_NO_TAKE)
#if defined(RELEASE_NO_TAKE)
static int32_t unused_offer(int32_t control, int32_t child)
{ (void)control; (void)child; return -1; }
#endif
const struct rptadv_pcm_sideband_v1 *rptadv_gateway_pcm_sideband_v1(void)
{
#if defined(RELEASE_NULL)
    return NULL;
#else
    static const struct rptadv_pcm_sideband_v1 table = {
#if defined(RELEASE_SHORT)
        .size = offsetof(struct rptadv_pcm_sideband_v1, offer_release),
#else
        .size = sizeof table,
#endif
#if defined(RELEASE_NO_TAKE)
        .offer_release = unused_offer,
#endif
    };
    return &table;
#endif
}

#endif
