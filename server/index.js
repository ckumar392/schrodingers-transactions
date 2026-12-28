const path = require('path');
const http = require('http');
const express = require('express');
const { WebSocketServer } = require('ws');
const { Simulation, SERVICES, ROUTES, FAILURE_MODES } = require('./simulation');
const { SCENARIOS, runScenario, describeScenarios } = require('./scenarios');

function createServer({ timeScale = 1 } = {}) {
    const sim = new Simulation({ timeScale });
    const app = express();
    app.use(express.json({ limit: '4kb' }));
    app.use(express.static(path.join(__dirname, '..', 'public')));

    // Results of scenario runs, keyed by eventId, so a reloaded page can still show them.
    const results = new Map();
    let running = null;

    const hello = () => ({
        type: 'hello',
        snapshot: sim.snapshot(),
        services: SERVICES,
        routes: ROUTES,
        failureModes: FAILURE_MODES,
        scenarios: describeScenarios(),
        results: [...results.values()],
        running,
        events: sim.listEvents().map((ev) => ({ event: ev, truth: sim.truth(ev.eventId) })),
    });

    /* ------------ REST ------------ */
    app.get('/api/state', (_req, res) => res.json(hello()));

    app.get('/api/events/:id', (req, res) => {
        const ev = sim.getEvent(req.params.id);
        if (!ev) return res.status(404).json({ error: 'not found' });
        res.json({ event: ev, truth: sim.truth(ev.eventId) });
    });

    app.post('/api/events', async (req, res) => {
        const body = req.body || {};
        const item = typeof body.item === 'string' ? body.item.slice(0, 40) : undefined;
        const qty = Number.isInteger(body.qty) && body.qty > 0 && body.qty < 100 ? body.qty : undefined;
        const ev = await sim.createOrder({ item, qty });
        res.json({ ok: true, eventId: ev.eventId });
    });

    app.post('/api/events/:id/replay', async (req, res) => {
        const ev = await sim.replay(req.params.id);
        if (!ev) return res.status(404).json({ error: 'not found' });
        res.json({ ok: true });
    });

    app.post('/api/config', (req, res) => {
        const { idempotency, injection } = req.body || {};
        if (typeof idempotency === 'boolean') sim.setIdempotency(idempotency);
        if (injection && typeof injection === 'object') {
            for (const [svc, mode] of Object.entries(injection)) sim.setInjection(svc, mode);
        }
        res.json({ ok: true, snapshot: sim.snapshot() });
    });

    app.post('/api/reset', (_req, res) => {
        if (running) return res.status(409).json({ error: `scenario ${running} is running` });
        results.clear();
        sim.reset();
        sim.configure({});
        res.json({ ok: true });
    });

    // Resolves when nothing is in flight. Handy for scripts.
    app.get('/api/idle', async (_req, res) => {
        await sim.idle();
        res.json({ ok: true });
    });

    app.get('/api/scenarios', (_req, res) => res.json(describeScenarios()));

    app.post('/api/scenarios/:id/run', async (req, res) => {
        const scenario = SCENARIOS.find((s) => s.id === req.params.id);
        if (!scenario) return res.status(404).json({ error: 'unknown scenario' });
        if (running) return res.status(409).json({ error: `scenario ${running} is running` });
        running = scenario.id;
        broadcast({ type: 'scenario:started', id: scenario.id });
        try {
            const result = await runScenario(sim, scenario, {
                onEvent: (ev) => broadcast({ type: 'scenario:event', id: scenario.id, eventId: ev.eventId }),
            });
            results.set(result.eventId, result);
            broadcast({ type: 'scenario:finished', result });
            res.json(result);
        } catch (err) {
            broadcast({ type: 'scenario:failed', id: scenario.id, error: String(err.message || err) });
            res.status(500).json({ error: String(err.message || err) });
        } finally {
            running = null;
        }
    });

    /* ------------ WebSocket broadcast ------------ */
    const server = http.createServer(app);
    const wss = new WebSocketServer({ server, path: '/ws' });

    function broadcast(msg) {
        const data = JSON.stringify(msg);
        for (const client of wss.clients) {
            if (client.readyState === 1) client.send(data);
        }
    }

    sim.on('event:new', (ev) => broadcast({ type: 'event:new', event: ev, truth: sim.truth(ev.eventId) }));
    sim.on('event:update', (ev) => broadcast({ type: 'event:update', event: ev, truth: sim.truth(ev.eventId) }));
    sim.on('state', (s) => broadcast({ type: 'state', snapshot: s }));
    sim.on('reset', () => broadcast(hello()));

    wss.on('connection', (ws) => ws.send(JSON.stringify(hello())));

    return { server, sim, app };
}

module.exports = { createServer };

if (require.main === module) {
    const port = Number(process.env.PORT) || 4000;
    const host = process.env.HOST || '127.0.0.1';
    const timeScale = Number(process.env.SIM_TIME_SCALE) || 1;
    const { server } = createServer({ timeScale });
    server.listen(port, host, () => {
        console.log(`Schrodinger's Transactions running at http://${host === '0.0.0.0' ? 'localhost' : host}:${port}`);
    });
}
