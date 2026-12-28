/**
 * Simulation engine.
 *
 * Models, in one process, the parts of an "exactly-once" pipeline that matter
 * when things fail:
 *
 *   producer -> Kafka topic   -> consumer group order-svc      (writes Order DB)
 *                             -> consumer group analytics-svc  (increments a counter)
 *            -> Redis Stream  -> consumer group notification-svc (sends a notification)
 *
 * Delivery is at-least-once: a Kafka consumer group commits its offset, and a
 * Redis consumer XACKs, only after the side effect is done. Anything that dies
 * between "side effect" and "commit/ack" gets redelivered.
 */

const { EventEmitter } = require('events');
const crypto = require('crypto');

const SERVICES = ['order', 'notification', 'analytics'];

// Which broker feeds which service. Each service has exactly one subscription,
// so every duplicate on screen comes from a failure or a replay, never from wiring.
const ROUTES = { order: 'kafka', analytics: 'kafka', notification: 'redis' };

const FAILURE_MODES = ['none', 'crash_after_write', 'network_delay', 'drop', 'retry_after_timeout'];

const MAX_EVENTS = 200;

function uid(prefix) {
    return `${prefix}_${crypto.randomBytes(4).toString('hex')}`;
}

class Simulation extends EventEmitter {
    constructor({ timeScale = 1 } = {}) {
        super();
        this.timeScale = timeScale;
        this.idempotency = false;
        this.injection = Object.fromEntries(SERVICES.map((s) => [s, 'none']));
        this.inflight = 0;
        this._clear();
    }

    _clear() {
        this.events = new Map();
        this.order = [];
        this.kafkaOffset = 0;
        // Side-effect storage, keyed by eventId. Order DB counts rows because an
        // INSERT without a dedupe key really does create a second row.
        this.orderRows = new Map();
        this.notificationsSent = new Map();
        this.analyticsCounter = new Map();
        // Dedupe keys are written in the same step as the side effect (as a real
        // idempotent consumer would do in one transaction). The idempotency toggle
        // only decides whether consumers check them.
        this.processed = Object.fromEntries(SERVICES.map((s) => [s, new Set()]));
    }

    /* ---------------- configuration ---------------- */

    setIdempotency(on) {
        this.idempotency = !!on;
        this.emit('state', this.snapshot());
    }

    setInjection(service, mode) {
        if (!SERVICES.includes(service) || !FAILURE_MODES.includes(mode)) return;
        this.injection[service] = mode;
        this.emit('state', this.snapshot());
    }

    /** Replace the whole configuration at once. Services not listed go back to 'none'. */
    configure({ idempotency = false, injection = {} } = {}) {
        this.idempotency = !!idempotency;
        for (const s of SERVICES) {
            const mode = injection[s] || 'none';
            this.injection[s] = FAILURE_MODES.includes(mode) ? mode : 'none';
        }
        this.emit('state', this.snapshot());
    }

    /** Drop all events and storage. Work still in flight for old events is ignored. */
    reset() {
        this._clear();
        this.emit('reset', this.snapshot());
    }

    /** Resolves once no delivery is in flight anywhere. */
    idle() {
        if (this.inflight === 0) return Promise.resolve();
        return new Promise((resolve) => this.once('idle', resolve));
    }

    /* ---------------- producing ---------------- */

    async createOrder(payload = {}) {
        const ev = {
            eventId: uid('evt'),
            orderId: uid('ord'),
            type: 'CreateOrder',
            payload: { item: payload.item || 'Widget', qty: payload.qty || 1 },
            createdAt: Date.now(),
            timeline: [],
            inflight: 0,
            replays: 0,
            services: Object.fromEntries(
                SERVICES.map((s) => [s, { state: 'pending', attempts: 0, duplicates: 0, lastError: null }])
            ),
            brokers: {
                kafka: { offset: null, groups: { order: 'pending', analytics: 'pending' } },
                redis: { id: null, status: 'pending' },
            },
        };
        this.events.set(ev.eventId, ev);
        this.order.push(ev.eventId);
        this._evictOldest();
        this._log(ev, 'producer', `produced ${ev.eventId}`);
        this.emit('event:new', ev);

        // The two brokers are independent from here on. Divergence starts here.
        this._track(ev, this._produceKafka(ev, false));
        this._track(ev, this._produceRedis(ev, false));
        return ev;
    }

    /**
     * Replay the event through both brokers: Kafka consumers seek back to the
     * offset, the Redis entry is claimed again. Every consumer sees it once more,
     * under whatever failure settings are active now.
     */
    async replay(eventId) {
        const ev = this.events.get(eventId);
        if (!ev) return null;
        ev.replays += 1;
        this._log(ev, 'observer', `replay requested (#${ev.replays})`);
        this._update(ev);
        this._track(ev, this._produceKafka(ev, true));
        this._track(ev, this._produceRedis(ev, true));
        return ev;
    }

    async _produceKafka(ev, replay) {
        await this._sleep(40 + Math.random() * 60);
        if (ev.brokers.kafka.offset === null) ev.brokers.kafka.offset = this.kafkaOffset++;
        for (const g of Object.keys(ev.brokers.kafka.groups)) {
            ev.brokers.kafka.groups[g] = replay ? 'redelivering' : 'pending';
        }
        this._log(ev, 'kafka', replay
            ? `seek back to offset ${ev.brokers.kafka.offset} for order-svc and analytics-svc`
            : `appended at offset ${ev.brokers.kafka.offset}`);
        this._update(ev);
        await Promise.all([this._deliver(ev, 'kafka', 'order'), this._deliver(ev, 'kafka', 'analytics')]);
    }

    async _produceRedis(ev, replay) {
        await this._sleep(40 + Math.random() * 60);
        if (ev.brokers.redis.id === null) ev.brokers.redis.id = `${Date.now()}-0`;
        ev.brokers.redis.status = 'pending';
        this._log(ev, 'redis', replay
            ? `XCLAIM ${ev.brokers.redis.id} for notification-svc (back in PEL)`
            : `XADD ${ev.brokers.redis.id}, delivered to notification-svc (in PEL)`);
        this._update(ev);
        await this._deliver(ev, 'redis', 'notification');
    }

    /* ---------------- consuming ---------------- */

    /**
     * Deliver one message to one consumer. modeOverride is used for the redelivery
     * after a crash, so the shared failure settings are never modified here.
     */
    async _deliver(ev, broker, service, modeOverride) {
        const mode = modeOverride || this.injection[service];
        const svc = ev.services[service];
        svc.attempts += 1;
        svc.state = 'processing';
        this._log(ev, service, `received via ${broker} (attempt ${svc.attempts}, failure=${mode})`);
        this._update(ev);

        switch (mode) {
            case 'crash_after_write': {
                this._applySideEffect(ev, service);
                svc.state = 'crashed';
                svc.lastError = 'crashed after write, before commit';
                this._log(ev, service, 'crashed after the write, before committing');
                this._update(ev);
                await this._sleep(900);
                this._log(ev, broker, `no commit from ${service}-svc, redelivering`);
                return this._deliver(ev, broker, service, 'none');
            }
            case 'network_delay': {
                svc.state = 'delayed';
                this._log(ev, service, 'network stall, 4s before the write lands');
                this._update(ev);
                await this._sleep(4000);
                this._applySideEffect(ev, service);
                break;
            }
            case 'drop': {
                svc.state = 'lost';
                svc.lastError = 'message dropped';
                this._log(ev, service, 'message dropped: no write, no commit');
                this._update(ev);
                return;
            }
            case 'retry_after_timeout': {
                await this._sleep(60);
                this._applySideEffect(ev, service);
                this._log(ev, service, 'write succeeded but the reply timed out, retrying');
                await this._sleep(120);
                this._applySideEffect(ev, service);
                break;
            }
            default: {
                await this._sleep(80 + Math.random() * 120);
                this._applySideEffect(ev, service);
            }
        }

        svc.state = 'done';
        this._commit(ev, broker, service);
    }

    /** Returns true when the side effect was applied, false when deduplicated. */
    _applySideEffect(ev, service) {
        if (!this._alive(ev)) return false;
        const keys = this.processed[service];
        if (this.idempotency && keys.has(ev.eventId)) {
            this._log(ev, service, 'idempotency key seen, skipped');
            return false;
        }
        keys.add(ev.eventId);

        let count;
        if (service === 'order') {
            count = this._bump(this.orderRows, ev.eventId);
            this._log(ev, service, `INSERT INTO orders (${ev.orderId}), rows for this event: ${count}`);
        } else if (service === 'notification') {
            count = this._bump(this.notificationsSent, ev.eventId);
            this._log(ev, service, `notification sent (total ${count})`);
        } else {
            count = this._bump(this.analyticsCounter, ev.eventId);
            this._log(ev, service, `orders counter incremented (total ${count})`);
        }
        ev.services[service].duplicates = Math.max(0, count - 1);
        this._update(ev);
        return true;
    }

    _commit(ev, broker, service) {
        if (broker === 'kafka') {
            ev.brokers.kafka.groups[service] = 'committed';
            this._log(ev, 'kafka', `${service}-svc committed offset ${ev.brokers.kafka.offset}`);
        } else {
            ev.brokers.redis.status = 'acked';
            this._log(ev, 'redis', `XACK ${ev.brokers.redis.id}, removed from PEL`);
        }
        this._update(ev);
    }

    /* ---------------- views ---------------- */

    snapshot() {
        const sum = (m) => [...m.values()].reduce((a, b) => a + b, 0);
        return {
            idempotency: this.idempotency,
            injection: { ...this.injection },
            counts: {
                events: this.events.size,
                orders: sum(this.orderRows),
                notifications: sum(this.notificationsSent),
                analytics: sum(this.analyticsCounter),
            },
        };
    }

    listEvents() {
        return this.order.map((id) => this.events.get(id));
    }

    getEvent(id) {
        return this.events.get(id) || null;
    }

    /** What each system believes about one event, plus an overall verdict. */
    truth(eventId) {
        const ev = this.events.get(eventId);
        if (!ev) return null;
        const rows = this.orderRows.get(eventId) || 0;
        const sent = this.notificationsSent.get(eventId) || 0;
        const counted = this.analyticsCounter.get(eventId) || 0;
        const groups = { ...ev.brokers.kafka.groups };
        const committed = Object.values(groups).filter((g) => g === 'committed').length;
        const kafka = committed === 2 ? 'committed' : committed === 0 ? 'pending' : 'partial';
        const redis = ev.brokers.redis.status;

        const issues = [];
        if (rows === 0) issues.push('Order DB has no row');
        if (rows > 1) issues.push(`Order DB has ${rows} rows`);
        if (sent === 0) issues.push('notification never sent');
        if (sent > 1) issues.push(`notification sent ${sent} times`);
        if (counted === 0) issues.push('analytics never counted it');
        if (counted > 1) issues.push(`analytics counted it ${counted} times`);
        for (const [g, s] of Object.entries(groups)) {
            if (s !== 'committed') issues.push(`${g}-svc has not committed its offset`);
        }
        if (redis !== 'acked') issues.push('Redis entry still in PEL');

        const status = ev.inflight > 0 ? 'in_flight' : issues.length === 0 ? 'consistent' : 'contradictory';

        return {
            eventId,
            orderDB: rows === 0 ? 'missing' : rows === 1 ? 'created' : `created_${rows}x`,
            notification: sent === 0 ? 'not_sent' : sent === 1 ? 'sent' : `sent_${sent}x`,
            analytics: counted === 0 ? 'missing' : counted === 1 ? 'counted' : `counted_${counted}x`,
            kafka,
            kafkaGroups: groups,
            redis,
            status,
            issues,
            replays: ev.replays,
        };
    }

    /* ---------------- helpers ---------------- */

    _sleep(ms) {
        return new Promise((r) => setTimeout(r, ms * this.timeScale));
    }

    _bump(map, key) {
        const n = (map.get(key) || 0) + 1;
        map.set(key, n);
        return n;
    }

    _alive(ev) {
        return this.events.get(ev.eventId) === ev;
    }

    _track(ev, promise) {
        this.inflight += 1;
        ev.inflight += 1;
        const done = () => {
            ev.inflight -= 1;
            this.inflight -= 1;
            this._update(ev);
            if (this.inflight === 0) this.emit('idle');
        };
        promise.then(done, done);
    }

    _evictOldest() {
        while (this.order.length > MAX_EVENTS) {
            const id = this.order.shift();
            this.events.delete(id);
            this.orderRows.delete(id);
            this.notificationsSent.delete(id);
            this.analyticsCounter.delete(id);
            for (const s of SERVICES) this.processed[s].delete(id);
        }
    }

    _update(ev) {
        if (this._alive(ev)) this.emit('event:update', ev);
    }

    _log(ev, source, message) {
        const entry = { ts: Date.now(), source, message };
        ev.timeline.push(entry);
        if (ev.timeline.length > 200) ev.timeline.shift();
        if (this._alive(ev)) this.emit('event:log', { eventId: ev.eventId, entry });
    }
}

module.exports = { Simulation, SERVICES, ROUTES, FAILURE_MODES };
