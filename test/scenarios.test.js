const test = require('node:test');
const assert = require('node:assert/strict');
const { Simulation } = require('../server/simulation');
const { SCENARIOS, runScenario } = require('../server/scenarios');
const { createServer } = require('../server/index');

const FAST = 0.02;

test('guided tour scenarios', async (t) => {
    for (const scenario of SCENARIOS) {
        await t.test(scenario.title, async () => {
            const result = await runScenario(new Simulation({ timeScale: FAST }), scenario);
            for (const check of result.checks) {
                assert.deepEqual(check.actual, check.expect, `${scenario.id}: ${check.label}`);
            }
            assert.ok(result.pass);
        });
    }
});

test('each service has one subscription, so no failures means no duplicates', async () => {
    const sim = new Simulation({ timeScale: FAST });
    const events = await Promise.all([1, 2, 3, 4, 5].map(() => sim.createOrder()));
    await sim.idle();
    for (const ev of events) {
        assert.equal(sim.truth(ev.eventId).status, 'consistent');
    }
    assert.deepEqual(sim.snapshot().counts, { events: 5, orders: 5, notifications: 5, analytics: 5 });
});

test('crash redelivery never overwrites the failure setting', async () => {
    const sim = new Simulation({ timeScale: FAST });
    sim.configure({ injection: { order: 'crash_after_write' } });
    await Promise.all([1, 2, 3, 4, 5].map(() => sim.createOrder()));
    await sim.idle();
    assert.equal(sim.injection.order, 'crash_after_write');
    assert.equal(sim.snapshot().counts.orders, 10);
});

test('idempotency absorbs crash redeliveries and timeout retries', async () => {
    const sim = new Simulation({ timeScale: FAST });
    sim.configure({ idempotency: true, injection: { order: 'crash_after_write', analytics: 'retry_after_timeout' } });
    const ev = await sim.createOrder();
    await sim.idle();
    const truth = sim.truth(ev.eventId);
    assert.equal(truth.orderDB, 'created');
    assert.equal(truth.analytics, 'counted');
    assert.equal(truth.status, 'consistent');
    assert.equal(ev.services.order.duplicates, 0);
});

test('idempotency does not recover a dropped message, only redelivery does', async () => {
    const sim = new Simulation({ timeScale: FAST });
    sim.configure({ idempotency: true, injection: { notification: 'drop' } });
    const ev = await sim.createOrder();
    await sim.idle();
    assert.equal(sim.truth(ev.eventId).notification, 'not_sent');
    sim.configure({ idempotency: true });
    await sim.replay(ev.eventId);
    await sim.idle();
    assert.equal(sim.truth(ev.eventId).status, 'consistent');
});

test('reset ignores work still in flight for old events', async () => {
    const sim = new Simulation({ timeScale: FAST });
    sim.configure({ injection: { notification: 'network_delay' } });
    await sim.createOrder();
    await new Promise((r) => setTimeout(r, 20));
    sim.reset();
    await sim.idle();
    assert.deepEqual(sim.snapshot().counts, { events: 0, orders: 0, notifications: 0, analytics: 0 });
});

test('HTTP API runs a scenario end to end', async (t) => {
    const { server } = createServer({ timeScale: FAST });
    await new Promise((r) => server.listen(0, '127.0.0.1', r));
    t.after(() => new Promise((r) => server.close(r)));
    const base = `http://127.0.0.1:${server.address().port}`;

    const list = await (await fetch(`${base}/api/scenarios`)).json();
    assert.equal(list.length, SCENARIOS.length);

    const res = await fetch(`${base}/api/scenarios/three-answers/run`, { method: 'POST' });
    const result = await res.json();
    assert.equal(res.status, 200);
    assert.ok(result.pass, JSON.stringify(result.checks));

    const detail = await (await fetch(`${base}/api/events/${result.eventId}`)).json();
    assert.equal(detail.truth.analytics, 'counted_2x');

    const bad = await fetch(`${base}/api/scenarios/nope/run`, { method: 'POST' });
    assert.equal(bad.status, 404);
});
