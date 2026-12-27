import { GH, HOME, projects, seed } from './data.js';

const $ = (id) => document.getElementById(id);
const num = (n) => Number(n).toLocaleString('en-US');
const time = (ms) => (ms < 0.1 ? 'under 0.1 ms' : ms < 10 ? `${ms.toFixed(1)} ms` : ms < 1000 ? `${ms.toFixed(0)} ms` : `${(ms / 1000).toFixed(2)} s`);
const size = (n) => (n < 1024 ? `${n} bytes` : n < 1048576 ? `${(n / 1024).toFixed(1)} KB` : `${(n / 1048576).toFixed(1)} MB`);

const el = (tag, cls, ...kids) => { const n = document.createElement(tag); if (cls) n.className = cls; n.append(...kids); return n; };
const out = $('out');
function print(...nodes) {
    const stick = out.scrollHeight - out.scrollTop - out.clientHeight < 80;
    out.append(...nodes);
    while (out.children.length > 300) out.firstChild.remove();
    if (stick) out.scrollTop = out.scrollHeight;
}
const topOf = (node) => { if (out.scrollHeight - node.offsetTop > out.clientHeight) out.scrollTop = node.offsetTop - 14; };
const say = (text, cls = 'dim') => { const n = el('div', cls, text); print(n); return n; };
const echo = (text, prompt = dead ? '$' : 'flexql>') => { const n = el('div', 'cmd', el('b', '', prompt), ` ${text.length > 400 ? `${text.slice(0, 400)}...` : text}`); print(n); out.scrollTop = out.scrollHeight; return n; };

// ---- the process, and the disk that outlives it
let worker, module, waiting, dead = true, busy = false, nextId = 0, hasAccounts = false, tryId = 0;
const disk = { parts: [], size: 0, last: [] };

function write(part) {
    disk.parts.push(part);
    disk.size += part.length;
    const view = new DataView(part.buffer, part.byteOffset, part.length);
    for (let at = 0; at + 4 <= part.length;) { // each record is a 4-byte length, then the statement
        const n = view.getUint32(at, true);
        disk.last.unshift({ head: part.slice(at, at + 4), text: new TextDecoder().decode(part.subarray(at + 4, at + 4 + Math.min(n, 130))), more: n > 130 });
        at += 4 + n;
    }
    disk.last.length = Math.min(disk.last.length, 6);
    showDisk();
}
let drawing = false;
function showDisk() {
    if (drawing) return;
    drawing = true;
    requestAnimationFrame(() => {
        drawing = false;
        $('size').textContent = size(disk.size);
        $('hex').replaceChildren(...disk.last.map((r) => el('div', '', el('i', '', [...r.head].map((b) => b.toString(16).padStart(2, '0')).join(' ')), ` ${r.text}${r.more ? '...' : ''}`)));
    });
}
function showMemory(tables) {
    $('mem').className = dead ? 'dead' : 'live';
    $('state').textContent = dead ? 'process killed' : 'running';
    if (dead) $('tables').replaceChildren(el('div', '', 'Empty. The tables are gone.'));
    else if (tables) {
        const accounts = tables.find((t) => t.name === 'ACCOUNTS');
        hasAccounts = Boolean(accounts);
        tryId = accounts?.rows > 777777 ? 777777 : Math.ceil((accounts?.rows ?? 0) / 2);
        $('tables').replaceChildren(...tables.map((t) => el('div', '', el('b', '', t.name), `${num(t.rows)} ${t.rows === 1 ? 'row' : 'rows'}`)));
    }
}
const ask = (message, onProgress) => new Promise((done) => {
    const id = ++nextId;
    waiting = { done, onProgress, id };
    worker.postMessage({ id, ...message });
});
async function start() {
    worker = new Worker(new URL('./worker.js', import.meta.url), { type: 'module' });
    worker.onmessage = ({ data }) => {
        if (data.id !== waiting?.id) return;
        if (data.log) write(data.log);
        if (data.progress) return waiting.onProgress(data);
        if (data.crashed) kill();
        if (data.tables) showMemory(data.tables);
        waiting?.done(data);
    };
    worker.onerror = (e) => { const w = waiting; kill(); w?.done({ crashed: e.message ?? 'the database process could not start' }); };
    const log = new Uint8Array(disk.size);
    let at = 0;
    for (const p of disk.parts) { log.set(p, at); at += p.length; }
    dead = false; chips();
    $('mem').className = ''; $('state').textContent = 'reading the log';
    const r = await ask({ type: 'start', module, log });
    if (r.crashed) throw new Error(r.crashed);
    return r;
}
function kill() {
    worker?.terminate();
    const w = waiting;
    dead = true; waiting = null; worker = null;
    showMemory();
    w?.done({ killed: true });
}

// ---- commands
const link = (text, href) => { const a = el('a', '', text); a.href = href; a.target = '_blank'; a.rel = 'noopener'; return a; };
const card = (name, text = name) => { const b = el('button', 'name', text); b.type = 'button'; b.onclick = () => run(`open ${name}`); return b; };
const named = new RegExp(`(${projects.map((p) => p.name).join('|')})`);
const cell = (value) => value.split(named).map((part) => (projects.some((p) => p.name === part) ? card(part) : part)); // project names open their card
function table(r) {
    if (r.rows.length === 1 && r.columns.length > 3) {
        return el('dl', '', ...r.columns.flatMap((c, i) => (c === 'ID' ? [] : [el('dt', '', c), el('dd', '', r.rows[0][i])])));
    }
    const body = el('tbody', '', ...r.rows.slice(0, 15).map((row) => el('tr', '', ...row.map((v) => el('td', '', ...cell(v))))));
    return el('div', 'scroll', el('table', '', el('thead', '', el('tr', '', ...r.columns.map((c) => el('th', '', c)))), body));
}
async function sql(text) {
    const r = await ask({ type: 'sql', sql: text });
    if (r.killed) return;
    if (r.crashed) return say(`The process crashed: ${r.crashed}. Type flexql to bring it back from its log.`, 'err');
    if (r.error) return say(r.error === 'parse error' ? 'FlexQL could not read that. It knows SELECT, INSERT, CREATE TABLE and DELETE. Type help for examples.' : r.error, 'err');
    if (!r.columns.length) return say(r.count === 0 && /^\s*(select|show|desc)/i.test(text) ? `0 rows in ${time(r.ms)}` : `Done in ${time(r.ms)}. Written to the log.`);
    print(table(r));
    say(`${r.count > 15 ? `First 15 of ${num(r.count)} rows` : `${num(r.count)} ${r.count === 1 ? 'row' : 'rows'}`} in ${time(r.ms)}`);
}
async function load(text) {
    const n = Number((text.split(/\s+/)[1] ?? '1000000').replace(/[,_]/g, ''));
    if (!Number.isInteger(n) || n < 1 || n > 1000000) return say('Pick a number from 1 to 1,000,000, like: load 1000000', 'err');
    if (hasAccounts) return say('ACCOUNTS is already loaded. Try: SELECT * FROM ACCOUNTS LIMIT 5;');
    const made = await ask({ type: 'sql', sql: 'CREATE TABLE ACCOUNTS (ID INT PRIMARY KEY, NAME VARCHAR(64), BALANCE INT);' });
    if (made.killed) return;
    if (made.error) return say(made.error, 'err');
    const line = say('Loading. You can kill it halfway if you like.');
    const r = await ask({ type: 'load', rows: n }, (p) => { line.textContent = `${num(p.progress)} rows stored and logged`; });
    if (r.killed) return;
    if (r.crashed) return say(`The process crashed: ${r.crashed}. Type flexql to bring it back from its log.`, 'err');
    line.className = 'ok';
    line.textContent = `${num(n)} rows stored and logged in ${time(r.ms)} of engine time${n >= 100000 ? `. That is ${(n / r.ms / 1000).toFixed(2)} million rows a second, in your browser.` : '.'}`;
    say('Now kill it: kill -9 flexql');
}
async function boot() {
    let r;
    try { r = await start(); } catch (e) { kill(); return say(`Could not start: ${e.message}`, 'err'); }
    if (r.killed) return;
    const rows = r.tables.reduce((a, t) => a + t.rows, 0);
    say(`Read ${size(disk.size)} of log. ${num(rows)} rows are back, in ${time(r.ms)}.`, 'ok');
    const a = r.tables.find((t) => t.name === 'ACCOUNTS');
    if (a?.rows) { const q = `SELECT * FROM ACCOUNTS WHERE ID = ${a.rows};`; say('The last row that reached the log before it died:'); echo(q); await sql(q); if (!dead) say('That lookup also had to rebuild the index. Run another one now and compare the time.'); }
}
async function open(text) {
    const want = text.replace(/^open\s*/i, '').toLowerCase().replace(/[^a-z0-9]/g, '');
    const p = want && projects.find(({ name }) => name.toLowerCase().replace(' ', '').startsWith(want));
    if (!p) return say(`Which one? ${projects.map(({ name }) => name).join(', ')}`);
    const links = el('div', 'links', link('Read the full story', `${HOME}/work/${p.slug}/`), link('See the code', `${GH}/${p.repo}`));
    if (p.live) links.append(link('Try it live', p.live));
    const next = projects[(projects.indexOf(p) + 1) % projects.length].name;
    links.append(card(next, `Next: ${next}`));
    if (!dead) { const q = `SELECT * FROM PROJECTS WHERE NAME = '${p.name}';`; echo(q); await sql(q); }
    print(links);
}
function help() {
    print(el('div', 'scroll', el('table', '', el('tbody', '', ...[
        ['SELECT, INSERT, CREATE TABLE, DELETE', 'SQL, with WHERE, INNER JOIN, ORDER BY and LIMIT'],
        ['SHOW TABLES;  DESCRIBE PROJECTS;', 'what is in here'],
        ['load 1000000', 'store a million rows'],
        ['kill -9 flexql', 'kill the database, even in the middle of something'],
        ['flexql', 'start it again from its log'],
        ['about, projects, history, skills', 'learn about me'],
        ['open linkvault', 'one project: its story, code and demo'],
        ['demo', 'load a million rows, kill it, bring it back'],
        ['clear', 'clear the screen'],
    ].map(([a, b]) => el('tr', '', el('td', '', a), el('td', 'dim', b)))))));
}

const views = {
    about: 'SELECT * FROM ME;',
    projects: 'SELECT NAME, RESULT FROM PROJECTS;',
    history: 'SELECT YEARS, WHAT FROM HISTORY;',
    skills: 'SELECT * FROM SKILLS;',
};
const pause = (ms) => new Promise((r) => { setTimeout(r, ms); });
let demoing = 0, visits = 0, visited = false;
async function demo() {
    const mine = ++demoing;
    for (const [step, wait] of [...(hasAccounts ? [] : [['load 1000000', 1200]]), ['kill -9 flexql', 1600], ['flexql', 0]]) {
        await run(step, mine);
        await pause(wait);
        if (demoing !== mine) return;
    }
}
async function visit(name) {
    const mine = ++visits;
    if (busy) { // let the current step finish, then the last click wins
        demoing++;
        for (let i = 0; busy && i < 100; i++) await pause(50);
        if (visits !== mine) return;
        if (busy) { say('It is still busy. kill -9 flexql stops it.', 'warn'); return; }
    }
    if (dead) await run('flexql');
    mark(name);
    if (name === 'demo') return demo();
    if (visited) out.replaceChildren(); // each view starts on a clean screen
    visited = true;
    await run(views[name]);
    if (name === 'about') { await run('SELECT I_CAN, PROOF FROM ABHINAV;'); out.scrollTop = 0; }
    if (name !== 'skills') say('Click a project to open it.');
}
const mark = (name) => { for (const b of document.querySelectorAll('#views button')) b.setAttribute('aria-pressed', String(b.dataset.view === name)); };

async function run(raw, step) {
    if (!step) demoing++; // typing or clicking anything stops the guided demo
    const text = raw.trim();
    if (!text) return;
    const word = text.toLowerCase().replace(/;$/, '').replace(/\s+/g, ' ');
    const isKill = /^(kill|pkill)\b/.test(word);
    if (!busy && !isKill && (views[word] || word === 'demo')) return visit(word);
    if (busy && !isKill) { say('It is still busy. kill -9 flexql stops it.', 'warn'); return; }
    const asked = echo(text, isKill ? '$' : undefined);
    if (isKill) {
        if (dead) return say('No such process. It is already dead.');
        kill();
        say(`Killed. No clean shutdown, nothing saved on the way out. Memory is empty, and ${size(disk.size)} of log is on disk.`, 'err');
        return chips();
    }
    busy = true; chips();
    try {
        if (word === 'clear' || word === 'cls') out.replaceChildren();
        else if (word === 'help' || word === '?') help();
        else if (/^open\b/.test(word)) await open(text);
        else if (/^(flexql|\.\/flexql|start|restart)$/.test(word)) { if (dead) await boot(); else say('Already running.'); }
        else if (dead) say('Connection refused: the database is dead. Type flexql to start it again.', 'err');
        else if (/^load\b/.test(word)) await load(word);
        else if (/^(exit|quit)$/.test(word)) say('There is no clean exit here. Try kill -9 flexql.');
        else if (/^(select|insert|create|delete|show|describe|desc|update|drop|alter|--)\b/.test(word)) await sql(text);
        else if (word === 'ls') { echo('SHOW TABLES;'); await sql('SHOW TABLES;'); }
        else if (word === 'whoami') { echo(views.about); await sql(views.about); }
        else say(`I don't know "${text.slice(0, 40)}". Type help, or any SQL.`, 'err');
    } catch (e) { say(`Something broke: ${e.message}`, 'err'); }
    busy = false; chips();
    topOf(asked);
}
function chips() {
    const list = !module ? [] : dead ? ['flexql'] : busy ? ['kill -9 flexql'] : [
        ...(hasAccounts ? [`SELECT * FROM ACCOUNTS WHERE ID = ${tryId};`, 'kill -9 flexql'] : ['load 1000000', 'kill -9 flexql']),
        'SELECT PROJECTS.NAME, TOOLS.TOOL FROM PROJECTS INNER JOIN TOOLS ON PROJECTS.ID = TOOLS.PROJECT_ID ORDER BY TOOLS.TOOL;', 'help'];
    $('chips').replaceChildren(...list.map((c, i) => {
        const b = el('button', i === 0 ? 'hot' : '', c.length > 60 ? 'JOIN projects with their tools' : c === 'flexql' ? 'flexql (start it again)' : c);
        b.type = 'button'; b.onclick = () => run(c); return b;
    }));
    $('prompt').textContent = dead ? '$' : 'flexql>';
}

const past = []; let back = 0;
for (const b of document.querySelectorAll('#views button')) b.onclick = () => visit(b.dataset.view);
$('form').onsubmit = (e) => { e.preventDefault(); const v = $('in').value; $('in').value = ''; if (v.trim()) past.push(v); back = past.length; run(v); };
$('in').onkeydown = (e) => {
    if (e.key === 'ArrowUp' || e.key === 'ArrowDown') { e.preventDefault(); back = Math.max(0, Math.min(past.length, back + (e.key === 'ArrowUp' ? -1 : 1))); $('in').value = past[back] ?? ''; }
    if (e.key === 'c' && e.ctrlKey && busy && $('in').selectionStart === $('in').selectionEnd) { e.preventDefault(); run('kill -9 flexql'); }
};
out.onclick = () => { if (!String(getSelection()) && matchMedia('(pointer:fine)').matches) $('in').focus(); };

(async () => {
    const hello = say('Starting the engine');
    try {
        const file = await fetch(new URL('./flexql.wasm', import.meta.url));
        if (!file.ok) throw new Error(`the engine file did not load (${file.status})`);
        const bytes = await file.arrayBuffer();
        module = await WebAssembly.compile(bytes);
        await start();
        for (const s of seed) { const r = await ask({ type: 'sql', sql: s }); if (r.error || r.crashed) throw new Error(r.error ?? r.crashed); }
        hello.textContent = `My projects, history and skills are tables in a database I wrote in C++17. It is ${size(bytes.byteLength)} and it runs in this tab, not on a server. Use the buttons above, or type your own SQL.`;
        for (const b of document.querySelectorAll('#views button')) b.disabled = false;
        const want = location.hash.slice(1).toLowerCase();
        if (views[want] || want === 'demo') await visit(want);
        else if (projects.some((p) => p.slug === want)) { mark('projects'); await run(`open ${want}`); }
        else await visit('projects');
        if (matchMedia('(pointer:fine)').matches) $('in').focus();
    } catch (e) {
        kill(); $('chips').replaceChildren();
        hello.className = 'err';
        hello.textContent = `This browser could not run the engine: ${e.message}. The code is at ${GH}/FlexQL`;
    }
})();
