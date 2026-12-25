/* A correction a peer refuses because it has not sampled its rows for the end
 * of the span: the real NACK case, reconcile and admission gate, with the
 * peer's tip, the snapshots and the clock under the test's control. */
#define rnet_session_remote_tip test_remote_tip
#include "../src/rollback/rnet_rb_driver.c"

static rnet_u32 peer_tip;
int test_remote_tip(const RNetSession *s, int slot, rnet_u32 *tip)
{ (void)s; if (slot != 1) return 0; *tip = peer_tip; return 1; }

#define TICK 21u  /* the owed tick */
#define SIM 34u
static uint32_t clock_ms;
static uint32_t now_ms(void *ctx) { (void)ctx; return clock_ms; }
static void quiet(void *ctx, const char *line) { (void)ctx; (void)line; }
static int snapshot_has(void *ctx, uint32_t t) { (void)ctx; return t <= SIM; }
static uint32_t oldest_snap;
static int snapshot_oldest(void *ctx, uint32_t *t) { (void)ctx; *t = oldest_snap; return 1; }
static int inert_tick(void *ctx, uint32_t t) { (void)ctx; (void)t; return 1; }
static uint8_t real_row(void *ctx, int32_t slot, uint32_t tick, RNetRbFrame *out)
{
    (void)ctx; (void)slot; memset(out, 0, sizeof(*out));
    out->tick = tick; out->is_valid = 1; return 1;
}
static void sample(uint32_t tick, RNetInputSample *out, void *ctx)
{ (void)tick; (void)ctx; memset(out, 0, sizeof(*out)); out->size = out->valid = 1; }
static void unused_publish(uint32_t tick, const RNetInputSample *rows, int slots, void *ctx)
{ (void)tick; (void)rows; (void)slots; (void)ctx; }

static int failures;
static void expect(int cond, const char *what)
{ if (!cond) { fprintf(stderr, "FAIL: %s\n", what); failures++; } }

static RNetSession *session;

/* Our episode for TICK is open and sealing; the peer refuses it. */
static RNetRbDriver *refused(int retry_hold, uint32_t tip)
{
    RNetRbDriver *d = calloc(1, sizeof(*d));
    RNetRbConfig rc = {0};
    RNetRollbackVTable vt = {0};
    if (!d) exit(1);
    rc.slot_count = 2; vt.load_state = inert_tick; vt.advance_sim = inert_tick;
    vt.get_input_row = real_row;
    d->rb = rnet_rb_create(&rc, &vt);
    if (!d->rb) exit(1);
    d->cfg.session = &session; d->host.now_ms = now_ms; d->host.log = quiet;
    d->host.snap_has = snapshot_has; d->host.snap_oldest = snapshot_oldest;
    d->snap_interval = 1; d->sim = SIM; d->retry_hold = retry_hold;
    rb_owed_reset(d); rnet_ih_reset(&d->ih, 2);
    clock_ms = 1000u; peer_tip = tip;
    rb_owed_mark(d, TICK, 1);
    rb_reconcile_wire(d);
    expect(d->stage == kRbSealing && d->corr.initiator, "the first episode opens");
    rb_retry_hold_note(d, 1);
    rb_on_nack(d, d->corr.epoch_id, 0u, 0u);
    expect(d->stage == kRbIdle && rb_cooldown_active(d), "the refusal ends it, with the back-off");
    return d;
}
static void done(RNetRbDriver *d) { rnet_rb_destroy(d->rb); free(d); }

int main(void)
{
    RNetConfig nc; RNetHostVTable nh = {0};
    RNetRbDriver *d;
    uint32_t i, need;
    rnet_config_init_defaults(&nc); nh.sample_local = sample; nh.publish = unused_publish;
    session = rnet_session_create(&nc, &nh);
    if (!session) return 1;
    need = rnet_sched_wire_for_sim(SIM - 1u);

    /* The rows are short: hold, however often polled, until they reach our tip;
     * then the episode opens at once although the back-off has not passed. */
    d = refused(1, need - 3u);
    rb_reconcile_wire(d);
    expect(rb_retry_hold(d) == 1 && d->episode_count == 1u, "holds while the rows are short");
    peer_tip = need - 1u; clock_ms += 400u;
    rb_reconcile_wire(d);
    expect(rb_retry_hold(d) == 1 && d->episode_count == 1u, "one row short still holds");
    peer_tip = need;
    rb_reconcile_wire(d);
    expect(d->episode_count == 2u && d->stage == kRbSealing && d->corr.mismatch_tick == TICK,
           "opens when the rows reach the tip");
    expect(!d->retry_hold_active, "the hold is over");
    done(d);

    /* The control: switched off, the back-off is all there is. */
    d = refused(0, need - 3u);
    peer_tip = need;
    rb_reconcile_wire(d);
    expect(!rb_retry_hold(d) && d->episode_count == 1u, "off: the ordinary back-off");
    done(d);

    /* Refused although the peer has the rows: another reason, no hold. */
    d = refused(1, need);
    expect(!d->retry_hold_active, "a refusal for another reason does not hold");
    done(d);

    /* A peer whose rows never come: given up after the bound, tick after tick a
     * bounded number of times. */
    d = refused(1, need - 3u);
    clock_ms += RB_RETRY_HOLD_MS - 1u;
    expect(rb_retry_hold(d) == 1, "holds up to the bound");
    clock_ms += 1u;
    expect(rb_retry_hold(d) == 0 && !d->retry_hold_active, "gives up at the bound");
    for (i = 0; i < 8u; ++i) {
        d->cooldown_until_tick = 0u; d->owed_retry_after = 0u;
        rb_reconcile_wire(d);
        rb_retry_hold_note(d, 1);
        rb_on_nack(d, d->corr.epoch_id, 0u, 0u);
        d->retry_hold_active = 0;
    }
    expect(d->retry_hold_tries == RB_RETRY_HOLD_TRIES, "holds of one tick are bounded");
    done(d);

    /* A peer's episode corrected the tick meanwhile: nothing left to hold for. */
    d = refused(1, need - 3u);
    rb_owed_clear_span(d, TICK, TICK);
    expect(rb_retry_hold(d) == 0 && !d->retry_hold_active, "released once the tick is not owed");
    done(d);

    /* The back-off does not outlast the peers' snapshots: 64 of them here, a
     * peer up to 16 ticks past us, so a load 48 ticks back is the last call. */
    d = refused(1, need);
    d->urgent_retry = 1; d->cfg.snap_depth = 64; d->prediction_cap = 9;
    {
        uint32_t lim = 64u - (9u + (uint32_t)rb_input_delay(d) + 2u);
        d->sim = TICK + lim - 1u; d->cooldown_until_tick = d->sim + 30u;
        peer_tip = rnet_sched_wire_for_sim(d->sim);
        expect(!rb_owed_urgent(d) && rb_cooldown_active(d), "not urgent while the peers reach it");
        d->prefix_load_cap = TICK - 1u; d->prefix_load_cap_valid = 1u;
        expect(rb_owed_urgent(d) && !rb_cooldown_active(d), "urgent by the load tick, not the mismatch");
        d->cooldown_until_tick = d->sim + 30u;
        expect(!rb_owed_urgent(d), "not twice within the spacing");
        for (i = 1u; i < RB_URGENT_TRIES; ++i) {
            d->sim += RB_URGENT_SPACING; d->cooldown_until_tick = d->sim + 30u;
            expect(rb_owed_urgent(d), "again after the spacing");
        }
        d->sim += RB_URGENT_SPACING; d->cooldown_until_tick = d->sim + 30u;
        expect(!rb_owed_urgent(d), "a bounded number of times");
        d->urgent_tries = 0u; d->urgent_retry = 0;
        expect(!rb_owed_urgent(d) && rb_cooldown_active(d), "off: the ordinary back-off");
    }
    done(d);

    /* A peer's prefix cap that aged out of our snapshots is dropped: it would
     * refuse this and every later episode of ours. */
    d = refused(0, need);
    d->cooldown_until_tick = d->owed_retry_after = 0u;
    d->prefix_load_cap = 5u; d->prefix_load_cap_valid = 1u; oldest_snap = 10u;
    rb_reconcile_wire(d);
    expect(d->stage == kRbSealing && d->corr.load_tick == TICK && !d->prefix_load_cap_valid,
           "an aged prefix cap does not refuse the episode");
    /* ... and none is taken from a refusal that names a tick that old, */
    rb_on_nack(d, d->corr.epoch_id, 6u, RNET_RB_SYNC_FLAG_PREFIX);
    expect(!d->prefix_load_cap_valid && rb_cooldown_active(d), "no cap we cannot load, and the back-off");
    /* while one we can load is, and the retry is not put off. */
    d->cooldown_until_tick = d->owed_retry_after = 0u;
    rb_reconcile_wire(d);
    expect(d->stage == kRbSealing, "it opens again");
    rb_on_nack(d, d->corr.epoch_id, 12u, RNET_RB_SYNC_FLAG_PREFIX);
    expect(d->prefix_load_cap_valid && d->prefix_load_cap == 12u && !rb_cooldown_active(d), "a cap within reach");
    rb_reconcile_wire(d);
    expect(d->stage == kRbSealing && d->corr.load_tick == 12u, "and the episode loads there");
    /* An episode agreed past the cap lifts it, though it loaded after it. */
    d->corr.load_tick = 15u; d->corr.target_tick = 20u;
    rb_commit_episode(d);
    expect(!d->prefix_load_cap_valid, "a later agreed episode lifts the cap");
    oldest_snap = 0u;
    done(d);

    /* A stop drains: nothing holds it up. */
    d = refused(1, need - 3u);
    d->quiesce = RNET_RB_QUIESCE_DRAINING;
    expect(rb_retry_hold(d) == 0, "a drain is not held");
    done(d);

    /* Confirmed is final: not past a tick on a guess, a correction owed or an
     * open episode's first tick, though every digest up to 30 agrees. */
    d = refused(1, need);
    rb_owed_reset(d);
    rnet_rb_set_peer_convergence(d->rb, 30u);
    expect(rnet_rb_driver_confirmed_through(d) == 30u, "the agreed frontier when nothing is open");
    {
        RNetRbFrame row = {0};
        row.is_valid = row.is_predicted = 1; row.tick = 28u;
        rnet_ih_put(&d->ih, 1, &row);
        expect(rnet_rb_driver_confirmed_through(d) == 27u, "stops before a guessed tick");
        row.tick = 32u;   /* past the frontier: no matter */
        rnet_ih_put(&d->ih, 1, &row);
        row.tick = 28u; row.is_predicted = 0;
        rnet_ih_put(&d->ih, 1, &row);
        expect(rnet_rb_driver_confirmed_through(d) == 30u, "and passes it once the row is real");
    }
    rb_owed_mark(d, 25u, 1);
    expect(rnet_rb_driver_confirmed_through(d) == 24u, "stops before a correction owed");
    rb_owed_reset(d);
    d->stage = kRbSealing; d->corr.load_tick = 23u;
    expect(rnet_rb_driver_confirmed_through(d) == 22u, "stops before an open episode");
    d->stage = kRbIdle;
    done(d);

    rnet_session_destroy(session);
    if (!failures) puts("rb_retry_hold_test: hold, release, bounds, urgent retry, prefix caps, the controls and confirmed_through pass");
    return failures ? 1 : 0;
}
