/**
 * Guided tour scenarios. The dashboard, `npm run demo` and the test suite all run
 * these same definitions, so what the README promises is what gets checked.
 */

const SPLIT = { notification: 'drop', analytics: 'retry_after_timeout' };

const SCENARIOS = [
    {
        id: 'happy-path',
        title: 'Happy path',
        summary: 'No failures. Each consumer gets the event once, writes once and commits.',
        lookFor: 'Every cell is green and the verdict is consistent. This is the baseline.',
        steps: [
            { do: 'configure', config: {} },
            { do: 'create' },
            { do: 'settle' },
            {
                do: 'check', label: 'after it settles',
                expect: { orderDB: 'created', notification: 'sent', analytics: 'counted', kafka: 'committed', redis: 'acked', status: 'consistent' },
            },
        ],
    },
    {
        id: 'crash-after-write',
        title: 'Crash after write',
        summary: 'The order service writes the row, then crashes before committing its Kafka offset. Kafka redelivers, as it should.',
        lookFor: 'Order DB has 2 rows while Kafka reports the offset as committed. Each system is right from where it stands.',
        steps: [
            { do: 'configure', config: { injection: { order: 'crash_after_write' } } },
            { do: 'create' },
            { do: 'settle' },
            {
                do: 'check', label: 'after it settles',
                expect: { orderDB: 'created_2x', notification: 'sent', analytics: 'counted', kafka: 'committed', redis: 'acked', status: 'contradictory' },
            },
        ],
    },
    {
        id: 'three-answers',
        title: 'One event, three answers',
        summary: 'The notification message is dropped, and the analytics write succeeds but times out, so it is retried.',
        lookFor: 'Order DB says created, Notification says never sent, Analytics says counted twice, and the Redis entry is still pending.',
        steps: [
            { do: 'configure', config: { injection: SPLIT } },
            { do: 'create' },
            { do: 'settle' },
            {
                do: 'check', label: 'after it settles',
                expect: { orderDB: 'created', notification: 'not_sent', analytics: 'counted_2x', kafka: 'committed', redis: 'pending', status: 'contradictory' },
            },
        ],
    },
    {
        id: 'slow-consumer',
        title: 'Slow consumer',
        summary: 'The notification service stalls for 4 seconds. Nothing is lost, it is only late.',
        lookFor: 'For 4 seconds the event is in flight and the systems disagree, then everything converges. Not every disagreement is a bug.',
        steps: [
            { do: 'configure', config: { injection: { notification: 'network_delay' } } },
            { do: 'create' },
            { do: 'waitFor', until: { orderDB: 'created', analytics: 'counted', kafka: 'committed' } },
            {
                do: 'check', label: 'while the notification is stalled',
                expect: { orderDB: 'created', notification: 'not_sent', analytics: 'counted', kafka: 'committed', redis: 'pending', status: 'in_flight' },
            },
            { do: 'settle' },
            {
                do: 'check', label: 'after it settles',
                expect: { orderDB: 'created', notification: 'sent', analytics: 'counted', kafka: 'committed', redis: 'acked', status: 'consistent' },
            },
        ],
    },
    {
        id: 'observer-effect',
        title: 'Observer effect',
        summary: 'Start from "one event, three answers", fix the failures, then replay the event to repair the missing notification.',
        lookFor: 'The notification goes out, but the replay reaches the order and analytics consumers again. Fixing one system broke two others.',
        steps: [
            { do: 'configure', config: { injection: SPLIT } },
            { do: 'create' },
            { do: 'settle' },
            {
                do: 'check', label: 'before the replay',
                expect: { orderDB: 'created', notification: 'not_sent', analytics: 'counted_2x', kafka: 'committed', redis: 'pending', status: 'contradictory' },
            },
            { do: 'configure', config: {} },
            { do: 'replay' },
            { do: 'settle' },
            {
                do: 'check', label: 'after fixing the failures and replaying',
                expect: { orderDB: 'created_2x', notification: 'sent', analytics: 'counted_3x', kafka: 'committed', redis: 'acked', status: 'contradictory' },
            },
        ],
    },
    {
        id: 'idempotent-consumers',
        title: 'Idempotent consumers',
        summary: 'A crash, a drop and a timeout retry with idempotency on, followed by the same replay.',
        lookFor: 'Redeliveries and retries are absorbed by idempotency keys, and the replay recovers the dropped notification. At-least-once delivery plus idempotent consumers ends consistent.',
        steps: [
            { do: 'configure', config: { idempotency: true, injection: { order: 'crash_after_write', ...SPLIT } } },
            { do: 'create' },
            { do: 'settle' },
            {
                do: 'check', label: 'after the failures',
                expect: { orderDB: 'created', notification: 'not_sent', analytics: 'counted', kafka: 'committed', redis: 'pending', status: 'contradictory' },
            },
            { do: 'configure', config: { idempotency: true } },
            { do: 'replay' },
            { do: 'settle' },
            {
                do: 'check', label: 'after a replay',
                expect: { orderDB: 'created', notification: 'sent', analytics: 'counted', kafka: 'committed', redis: 'acked', status: 'consistent' },
            },
        ],
    },
];

function pick(obj, keys) {
    return Object.fromEntries(keys.map((k) => [k, obj[k]]));
}

function matches(truth, want) {
    return Object.entries(want).every(([k, v]) => truth[k] === v);
}

async function waitFor(fn, timeoutMs) {
    const deadline = Date.now() + timeoutMs;
    while (!fn()) {
        if (Date.now() > deadline) throw new Error(`condition not met within ${timeoutMs}ms`);
        await new Promise((r) => setTimeout(r, 10));
    }
}

/**
 * Run one scenario against a Simulation. `hooks.onEvent(ev)` is called as soon as
 * the scenario's event exists, so a UI can follow it live.
 */
async function runScenario(sim, scenario, hooks = {}) {
    await sim.idle();
    let ev = null;
    const checks = [];
    for (const step of scenario.steps) {
        switch (step.do) {
            case 'configure':
                sim.configure(step.config);
                break;
            case 'create':
                ev = await sim.createOrder({ item: scenario.title });
                if (hooks.onEvent) hooks.onEvent(ev);
                break;
            case 'replay':
                await sim.replay(ev.eventId);
                break;
            case 'settle':
                await sim.idle();
                break;
            case 'waitFor':
                await waitFor(() => matches(sim.truth(ev.eventId), step.until), 10000 * Math.max(sim.timeScale, 0.1));
                break;
            case 'check': {
                const actual = pick(sim.truth(ev.eventId), Object.keys(step.expect));
                checks.push({ label: step.label, expect: step.expect, actual, pass: matches(actual, step.expect) });
                break;
            }
            default:
                throw new Error(`unknown step ${step.do}`);
        }
    }
    return {
        id: scenario.id,
        title: scenario.title,
        eventId: ev && ev.eventId,
        pass: checks.every((c) => c.pass),
        checks,
    };
}

/** Scenario metadata without the steps, for the UI. */
function describeScenarios() {
    return SCENARIOS.map(({ id, title, summary, lookFor }) => ({ id, title, summary, lookFor }));
}

module.exports = { SCENARIOS, runScenario, describeScenarios };
