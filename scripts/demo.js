#!/usr/bin/env node
/**
 * Plays the guided tour against a running server and prints what every system
 * believes after each step, next to what the scenario expects.
 *
 *   npm start          # terminal 1, then open the dashboard
 *   npm run demo       # terminal 2
 *
 * BASE_URL (default http://localhost:4000) and DEMO_PAUSE_MS (default 2000) can be set.
 */

const BASE = (process.env.BASE_URL || 'http://localhost:4000').replace(/\/$/, '');
const PAUSE = Number(process.env.DEMO_PAUSE_MS ?? 2000);
const FIELDS = ['orderDB', 'notification', 'analytics', 'kafka', 'redis', 'status'];

const color = process.stdout.isTTY
    ? { green: (s) => `\x1b[32m${s}\x1b[0m`, red: (s) => `\x1b[31m${s}\x1b[0m`, dim: (s) => `\x1b[2m${s}\x1b[0m`, bold: (s) => `\x1b[1m${s}\x1b[0m` }
    : { green: (s) => s, red: (s) => s, dim: (s) => s, bold: (s) => s };

function wrap(text, width = 78, indent = '  ') {
    const lines = [];
    let line = '';
    for (const word of text.split(' ')) {
        if ((line + ' ' + word).trim().length > width) {
            lines.push(line);
            line = word;
        } else {
            line = (line + ' ' + word).trim();
        }
    }
    if (line) lines.push(line);
    return lines.map((l) => indent + l).join('\n');
}

function table(check) {
    const rows = FIELDS.filter((f) => f in check.expect).map((f) => {
        const ok = check.actual[f] === check.expect[f];
        return [f, String(check.actual[f]), String(check.expect[f]), ok];
    });
    const w = [14, 16, 16];
    const head = `    ${'system'.padEnd(w[0])}${'actual'.padEnd(w[1])}${'expected'.padEnd(w[2])}`;
    const body = rows.map(([f, a, e, ok]) =>
        `    ${f.padEnd(w[0])}${(ok ? a : color.red(a)).padEnd(w[1] + (ok ? 0 : 9))}${e.padEnd(w[2])}${ok ? color.green('ok') : color.red('MISMATCH')}`);
    return [color.dim(head), ...body].join('\n');
}

async function main() {
    let scenarios;
    try {
        scenarios = await (await fetch(`${BASE}/api/scenarios`)).json();
    } catch {
        console.error(`Cannot reach ${BASE}. Start the server first with: npm start`);
        process.exit(2);
    }

    console.log(color.bold("\nSchrodinger's Transactions: guided tour"));
    console.log(color.dim(`Watch it live at ${BASE}\n`));
    await fetch(`${BASE}/api/reset`, { method: 'POST' });

    let passed = 0;
    for (const [i, s] of scenarios.entries()) {
        console.log(color.bold(`${i + 1}/${scenarios.length}  ${s.title}`));
        console.log(wrap(s.summary));
        const res = await fetch(`${BASE}/api/scenarios/${s.id}/run`, { method: 'POST' });
        const result = await res.json();
        if (!res.ok) {
            console.log(color.red(`  failed to run: ${result.error}`));
            continue;
        }
        for (const check of result.checks) {
            console.log(`\n  ${check.label}`);
            console.log(table(check));
        }
        console.log('\n' + wrap(`Look for: ${s.lookFor}`));
        console.log(`  ${result.pass ? color.green('PASS') : color.red('FAIL')}  ${color.dim(`event ${result.eventId}`)}\n`);
        if (result.pass) passed += 1;
        if (i < scenarios.length - 1) await new Promise((r) => setTimeout(r, PAUSE));
    }

    const all = passed === scenarios.length;
    console.log((all ? color.green : color.red)(`${passed}/${scenarios.length} scenarios behaved as described.`));
    process.exit(all ? 0 : 1);
}

main();
