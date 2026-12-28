/* Schrödinger's Transactions: dashboard client */
(() => {
    const $ = (sel) => document.querySelector(sel);

    const state = {
        events: new Map(),
        truths: new Map(),
        order: [],
        selected: null,
        follow: true, // auto-select the newest event until the user picks one
        services: [],
        routes: {},
        failureModes: [],
        snapshot: null,
        scenarios: [],
        scenarioByEvent: new Map(), // eventId -> { id, result }
        running: null,
        playing: false,
    };

    const params = new URLSearchParams(location.search);
    if (params.get('event')) {
        state.selected = params.get('event');
        state.follow = false;
    }

    /* ---------- WebSocket ---------- */
    function connect() {
        const proto = location.protocol === 'https:' ? 'wss' : 'ws';
        const ws = new WebSocket(`${proto}://${location.host}/ws`);
        ws.onopen = () => $('#conn-dot').classList.add('on');
        ws.onclose = () => {
            $('#conn-dot').classList.remove('on');
            setTimeout(connect, 1000);
        };
        ws.onmessage = (m) => handle(JSON.parse(m.data));
    }

    function handle(msg) {
        switch (msg.type) {
            case 'hello':
                state.services = msg.services;
                state.routes = msg.routes;
                state.failureModes = msg.failureModes;
                state.snapshot = msg.snapshot;
                state.scenarios = msg.scenarios;
                state.running = msg.running;
                state.events.clear();
                state.truths.clear();
                state.order = [];
                state.scenarioByEvent.clear();
                for (const { event, truth } of msg.events) {
                    upsert(event, truth);
                }
                for (const r of msg.results) {
                    const i = state.scenarios.findIndex((s) => s.id === r.id);
                    state.scenarioByEvent.set(r.eventId, { id: r.id, index: i, result: r });
                }
                if (state.selected && !state.events.has(state.selected) && !params.get('event')) state.selected = null;
                renderInjectors();
                renderTour();
                renderAll();
                break;
            case 'event:new':
                upsert(msg.event, msg.truth);
                if (state.follow) state.selected = msg.event.eventId;
                renderAll();
                flash(msg.event.eventId);
                break;
            case 'event:update':
                upsert(msg.event, msg.truth);
                renderPills(msg.event.eventId);
                if (state.selected === msg.event.eventId) renderDetail();
                break;
            case 'state':
                state.snapshot = msg.snapshot;
                syncControls();
                renderMetrics();
                break;
            case 'scenario:started':
                state.running = msg.id;
                renderTour();
                break;
            case 'scenario:event': {
                const i = state.scenarios.findIndex((s) => s.id === msg.id);
                state.scenarioByEvent.set(msg.eventId, { id: msg.id, index: i, result: null });
                if (state.follow) state.selected = msg.eventId;
                renderAll();
                break;
            }
            case 'scenario:finished': {
                const entry = state.scenarioByEvent.get(msg.result.eventId);
                if (entry) entry.result = msg.result;
                state.running = null;
                renderTour();
                renderEventList();
                if (state.selected === msg.result.eventId) renderDetail();
                break;
            }
            case 'scenario:failed':
                state.running = null;
                renderTour();
                break;
        }
    }

    function upsert(ev, truth) {
        if (!state.events.has(ev.eventId)) state.order.unshift(ev.eventId);
        state.events.set(ev.eventId, ev);
        if (truth) state.truths.set(ev.eventId, truth);
    }

    /* ---------- API ---------- */
    const post = (url, body) =>
        fetch(url, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body || {}) });
    const api = {
        create: () => post('/api/events'),
        replay: (id) => post(`/api/events/${id}/replay`),
        config: (body) => post('/api/config', body),
        run: (id) => post(`/api/scenarios/${id}/run`),
        reset: () => post('/api/reset'),
    };

    /* ---------- rendering helpers ---------- */
    function esc(s) {
        return String(s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
    }

    const GOOD = new Set(['created', 'sent', 'counted', 'committed', 'acked', 'done', 'consistent']);
    const BAD = new Set(['missing', 'not_sent', 'lost', 'crashed', 'error', 'contradictory']);
    const INFO = new Set(['processing', 'redelivering', 'delayed', 'in_flight', 'partial']);

    function tone(v) {
        if (GOOD.has(v)) return 'good';
        if (BAD.has(v)) return 'bad';
        if (INFO.has(v)) return 'info';
        if (typeof v === 'string' && /_\d+x$/.test(v)) return 'warn';
        if (v === 'pending') return 'warn';
        return 'muted';
    }

    const label = (v) => String(v).replace(/_/g, ' ');

    function renderAll() {
        renderMetrics();
        renderEventList();
        renderDetail();
    }

    function renderMetrics() {
        if (!state.snapshot) return;
        const c = state.snapshot.counts;
        $('#m-events').textContent = c.events;
        $('#m-orders').textContent = c.orders;
        $('#m-notifs').textContent = c.notifications;
        $('#m-analytics').textContent = c.analytics;
    }

    function renderInjectors() {
        const root = $('#injectors');
        root.innerHTML = '';
        for (const svc of state.services) {
            const wrap = document.createElement('div');
            wrap.className = 'injector';
            wrap.innerHTML = `
        <label>${esc(svc)}-svc failure <span class="via">via ${esc(state.routes[svc])}</span></label>
        <select data-svc="${esc(svc)}">
          ${state.failureModes.map((m) => `<option value="${esc(m)}">${esc(label(m))}</option>`).join('')}
        </select>`;
            const sel = wrap.querySelector('select');
            sel.addEventListener('change', () => api.config({ injection: { [svc]: sel.value } }));
            root.appendChild(wrap);
        }
        syncControls();
    }

    function syncControls() {
        if (!state.snapshot) return;
        $('#toggle-idem').checked = !!state.snapshot.idempotency;
        document.querySelectorAll('#injectors select').forEach((sel) => {
            sel.value = state.snapshot.injection[sel.dataset.svc];
        });
    }

    function renderTour() {
        const root = $('#tour-steps');
        root.innerHTML = '';
        const busy = !!state.running || state.playing;
        state.scenarios.forEach((s, i) => {
            const b = document.createElement('button');
            b.className = 'step' + (state.running === s.id ? ' running' : '');
            b.title = s.summary;
            b.innerHTML = `<span class="num">${i + 1}</span>${esc(s.title)}`;
            b.disabled = busy;
            b.addEventListener('click', () => runOne(s.id));
            root.appendChild(b);
        });
        $('#btn-play').disabled = busy;
        $('#btn-reset').disabled = busy;
        $('#btn-play').textContent = state.playing ? 'Playing...' : 'Play all';
    }

    async function runOne(id) {
        state.follow = true;
        await api.run(id);
    }

    async function playAll() {
        state.playing = true;
        renderTour();
        try {
            for (const s of state.scenarios) {
                await runOne(s.id);
                await new Promise((r) => setTimeout(r, 1500));
            }
        } finally {
            state.playing = false;
            renderTour();
        }
    }

    function renderEventList() {
        const ul = $('#events');
        ul.innerHTML = '';
        for (const id of state.order) {
            const ev = state.events.get(id);
            const sc = state.scenarioByEvent.get(id);
            const li = document.createElement('li');
            li.dataset.id = id;
            if (state.selected === id) li.classList.add('active');
            li.innerHTML = `
        <div class="row">
          <span class="id">${esc(id)}</span>
          <span class="ts">${new Date(ev.createdAt).toLocaleTimeString()}</span>
        </div>
        ${sc ? `<div class="scenario-tag">${sc.index + 1}. ${esc(state.scenarios[sc.index].title)}</div>` : ''}
        <div class="pills" data-pills>${pillsFor(id)}</div>`;
            li.addEventListener('click', () => {
                state.selected = id;
                state.follow = false;
                renderEventList();
                renderDetail();
            });
            ul.appendChild(li);
        }
    }

    function pillsFor(id) {
        const t = state.truths.get(id);
        if (!t) return '';
        return [
            `<span class="pill ${tone(t.orderDB)}">db:${esc(label(t.orderDB))}</span>`,
            `<span class="pill ${tone(t.notification)}">notif:${esc(label(t.notification))}</span>`,
            `<span class="pill ${tone(t.analytics)}">an:${esc(label(t.analytics))}</span>`,
            `<span class="pill strong ${tone(t.status)}">${esc(label(t.status))}</span>`,
        ].join('');
    }

    function renderPills(id) {
        const el = document.querySelector(`#events li[data-id="${id}"] [data-pills]`);
        if (el) el.innerHTML = pillsFor(id);
    }

    function flash(id) {
        requestAnimationFrame(() => {
            const li = document.querySelector(`#events li[data-id="${id}"]`);
            if (li) li.classList.add('flash');
        });
    }

    /* ---------- detail ---------- */
    function renderDetail() {
        const root = $('#detail');
        const ev = state.events.get(state.selected);
        if (!ev) {
            root.innerHTML = emptyState();
            return;
        }
        const t = state.truths.get(ev.eventId) || {};
        const sc = state.scenarioByEvent.get(ev.eventId);

        root.innerHTML = `
      ${sc ? scenarioCard(sc) : ''}
      <h2>${esc(ev.eventId)} <span class="muted">order ${esc(ev.orderId)}</span></h2>
      <div class="sub">created ${new Date(ev.createdAt).toLocaleTimeString()}, payload ${esc(JSON.stringify(ev.payload))}, replays ${ev.replays}</div>

      ${verdict(t)}

      <div class="truth-grid">
        ${cell('Order DB', t.orderDB)}
        ${cell('Notification', t.notification)}
        ${cell('Analytics', t.analytics)}
        ${cell('Kafka offsets', t.kafka, t.kafkaGroups && Object.entries(t.kafkaGroups).map(([g, s]) => `${g}-svc: ${label(s)}`).join('<br>'))}
        ${cell('Redis Stream', t.redis, t.redis === 'acked' ? 'XACKed' : 'in PEL, not acked')}
      </div>

      <div class="section-title">CONSUMERS
        <div class="actions">
          <button id="btn-replay" class="ghost">Replay event</button>
        </div>
      </div>
      <div class="svc-grid">
        ${state.services.map((s) => svcCard(s, ev.services[s])).join('')}
      </div>

      <div class="section-title">TIMELINE (${ev.timeline.length})</div>
      <div class="timeline" id="timeline">${ev.timeline.map(row).join('')}</div>
    `;

        $('#btn-replay').onclick = () => api.replay(ev.eventId);
        const tl = $('#timeline');
        tl.scrollTop = tl.scrollHeight;
    }

    function emptyState() {
        return `
      <div class="empty">
        <h2>Start with the guided tour</h2>
        <p>Each scenario sets up failures, sends one "Create order" event and checks what every system ends up believing. Run them one by one, or press <b>Play all</b>.</p>
        <p>Kafka feeds <b>order-svc</b> (writes Order DB) and <b>analytics-svc</b> (counts orders). Redis Streams feeds <b>notification-svc</b>. Offsets are committed and entries acked only after the write, so delivery is at-least-once.</p>
        <ul class="legend">
          <li><b>crash after write</b>: the write lands, the consumer dies before committing, the broker redelivers</li>
          <li><b>network delay</b>: the write lands 4 seconds late</li>
          <li><b>drop</b>: the message is lost, no write and no commit</li>
          <li><b>retry after timeout</b>: the write succeeds but the reply times out, so it is retried</li>
        </ul>
        <p>Or drive it yourself: pick failures above, create orders, flip idempotency and replay events.</p>
      </div>`;
    }

    function scenarioCard(sc) {
        const s = state.scenarios[sc.index];
        const r = sc.result;
        const badge = r ? `<span class="badge ${r.pass ? 'good' : 'bad'}">${r.pass ? 'PASS' : 'FAIL'}</span>`
            : '<span class="badge info">RUNNING</span>';
        const checks = r ? r.checks.map((c) => `
        <div class="check">
          <div class="check-label">${esc(c.label)} <span class="badge small ${c.pass ? 'good' : 'bad'}">${c.pass ? 'as expected' : 'mismatch'}</span></div>
          <div class="pills">${Object.entries(c.expect).map(([k, v]) => {
            const ok = c.actual[k] === v;
            return `<span class="pill ${ok ? 'good' : 'bad'}" title="${esc(k)}">${esc(k)}: ${esc(label(c.actual[k]))}${ok ? '' : ` (expected ${esc(label(v))})`}</span>`;
        }).join('')}</div>
        </div>`).join('') : '';
        return `
      <div class="scenario-card">
        <div class="scenario-head"><span>Scenario ${sc.index + 1}: ${esc(s.title)}</span>${badge}</div>
        <p>${esc(s.summary)}</p>
        <p class="look"><b>Look for:</b> ${esc(s.lookFor)}</p>
        ${checks}
      </div>`;
    }

    function verdict(t) {
        if (!t.status) return '';
        const text = {
            consistent: 'Consistent: every system agrees the order happened exactly once.',
            contradictory: `Contradictory: ${(t.issues || []).join(', ')}.`,
            in_flight: `Still in flight: ${(t.issues || []).join(', ') || 'deliveries pending'}.`,
        }[t.status];
        return `<div class="verdict ${tone(t.status)}">${esc(text)}</div>`;
    }

    function cell(name, value, sub) {
        const v = value || 'unknown';
        return `<div class="truth-cell"><span class="label">${esc(name)}</span><span class="value ${tone(v)}">${esc(label(v))}</span>${sub ? `<span class="cell-sub">${sub}</span>` : ''}</div>`;
    }

    function svcCard(name, s) {
        return `<div class="svc-card">
      <h4>${esc(name)}-svc <span class="pill ${tone(s.state)}">${esc(label(s.state))}</span></h4>
      <div class="stat"><span>deliveries</span><b>${s.attempts}</b></div>
      <div class="stat"><span>duplicate writes</span><b>${s.duplicates}</b></div>
      <div class="stat"><span>last error</span><b>${esc(s.lastError || 'none')}</b></div>
    </div>`;
    }

    function row(e) {
        const t = new Date(e.ts);
        const p = (n, w = 2) => String(n).padStart(w, '0');
        const ts = `${p(t.getHours())}:${p(t.getMinutes())}:${p(t.getSeconds())}.${p(t.getMilliseconds(), 3)}`;
        return `<div class="row"><span class="ts">${ts}</span><span class="src ${esc(e.source)}">${esc(e.source)}</span><span class="msg">${esc(e.message)}</span></div>`;
    }

    /* ---------- wiring ---------- */
    $('#btn-create').addEventListener('click', () => {
        state.follow = true;
        api.create();
    });
    $('#btn-burst').addEventListener('click', async () => {
        state.follow = true;
        for (let i = 0; i < 5; i++) {
            api.create();
            await new Promise((r) => setTimeout(r, 120));
        }
    });
    $('#toggle-idem').addEventListener('change', (e) => api.config({ idempotency: e.target.checked }));
    $('#btn-play').addEventListener('click', playAll);
    $('#btn-reset').addEventListener('click', () => {
        state.selected = null;
        state.follow = true;
        api.reset();
    });

    renderDetail();
    connect();
})();
