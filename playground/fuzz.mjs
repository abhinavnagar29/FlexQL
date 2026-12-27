// node fuzz.mjs [rounds] [seed]   random tables and queries, every answer compared with SQLite
import { DatabaseSync } from 'node:sqlite';
import fs from 'node:fs';
import { startEngine } from './site/engine.js';
const [rounds = 300, seed = 1] = process.argv.slice(2).map(Number);
const module = new WebAssembly.Module(fs.readFileSync(new URL('./site/flexql.wasm', import.meta.url)));
let s = seed * 7919; const rnd = (n) => { s = (s + 0x6d2b79f5) | 0; let t = Math.imul(s ^ (s >>> 15), 1 | s); t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t; return ((t ^ (t >>> 14)) >>> 0) % n; }; const pick = (a) => a[rnd(a.length)];
const words = ['ant', 'Bee', 'cat', 'dog', '', 'a b', 'zed', 'नमस्ते', '10', '9', "x;y", '--no', 'WHERE'];
const numbers = () => pick([rnd(6), rnd(6), -rnd(5), rnd(9) + 0.5, 1e6 + rnd(9), -0.25, 0]);
const sp = () => pick(['', ' ', '  ', '\n']);
const failures = new Map(); let checked = 0;
const norm = (v) => (v === null ? '' : typeof v === 'number' && Number.isInteger(v) ? String(v) : String(v));
for (let r = 0; r < rounds; r++) {
    let files = new Map(), fx = await startEngine(module, files); const lite = new DatabaseSync(':memory:');
    const both = (q) => { lite.exec(q); const e = fx.exec(q).error; if (e) note('refused', q, e); };
    const note = (kind, q, got, want) => { if (!failures.has(kind)) failures.set(kind, []); failures.get(kind).push({ r, q, got, want }); };
    both(`CREATE TABLE A(ID INT PRIMARY KEY, N DECIMAL, S VARCHAR(20));`); both('CREATE TABLE B(AID INT, T VARCHAR(20), M DECIMAL);');
    let id = 0; const rowA = () => `(${++id},${sp()}${numbers()},'${pick(words)}'${sp()})`, rowB = () => `(${rnd(id + 3)}, '${pick(words)}', ${numbers()})`;
    for (let i = rnd(4) + 1; i--;) { both(`INSERT INTO A VALUES ${Array.from({ length: rnd(5) + 1 }, rowA).join(`${sp()},${sp()}`)};`); both(`INSERT INTO B VALUES${sp()}${Array.from({ length: rnd(5) + 1 }, rowB).join(',')};`); }
    if (rnd(8) === 0) { both(`DELETE FROM ${pick(['A', 'B'])};`); both(`INSERT INTO A VALUES ${rowA()};`); }
    for (let k = 0; k < 40; k++) {
        if (k === 20) fx = await startEngine(module, files); // killed and recovered halfway
        const op = () => `${sp()}${pick(['=', '>', '<', '>=', '<='])}${sp()}`;
        const join = rnd(3) === 0; let q, order = null, desc = false;
        const cond = (t) => { const c = t === 'A' ? pick(['ID', 'N', 'S']) : pick(['AID', 'T', 'M']); return `${join ? `${t}.` : ''}${c}${op()}${c === 'S' || c === 'T' ? `'${pick(words)}'` : numbers()}`; };
        const t = pick(['A', 'B']), cols = t === 'A' ? ['ID', 'N', 'S'] : ['AID', 'T', 'M'];
        if (join) q = `SELECT ${pick(['*', 'A.ID, B.T', 'B.M, A.S, A.N', 'A.S'])} FROM A ${pick(['INNER JOIN', 'JOIN'])} B ON ${pick([`A.ID${op()}B.AID`, `A.S${op()}B.T`, `B.AID = A.ID`, 'B.T = A.S', `B.AID${op()}A.ID`, 'A.N = B.M'])}`;
        else q = `${pick(['SELECT', 'select'])} ${pick(['*', cols[0], `${cols[2]}, ${cols[1]}`])} FROM ${pick([t, t.toLowerCase()])}`;
        if (rnd(3)) q += ` WHERE ${cond(join ? pick(['A', 'B']) : t)}`;
        if (rnd(3) === 0) { order = join ? pick(['A.ID', 'B.T', 'A.S', 'B.M']) : pick(cols); desc = rnd(2) === 0; q += ` ORDER BY ${order}${desc ? ' DESC' : pick(['', ' ASC'])}`; }
        const full = q, limit = rnd(4) === 0 ? rnd(12) : null; if (limit !== null) q += ` LIMIT ${limit}`;
        q += pick([';', '', ' ;']);
        const got = fx.exec(q); checked++;
        if (got.error) { note('refused', q, got.error); continue; }
        const st = lite.prepare(full); st.setReturnArrays(true);
        const want = st.all().map((x) => x.map(norm).join('|')), have = got.rows.map((x) => x.join('|'));
        if (limit !== null) { // without a unique order, any rows may be the first ones
            if (have.length !== Math.min(limit, want.length) || !have.every((x) => want.includes(x)) || (!join && !order && JSON.stringify(have) !== JSON.stringify(want.slice(0, limit)))) { note('limit differs', q, have, want); continue; }
        } else if (want.length > 200) { // the page is sent the first 200 rows and the full count
            if (got.count !== want.length || have.length !== 200 || !have.every((x) => want.includes(x))) note('long result differs', q, [got.count, have.length], want.length);
            continue;
        }
        if (limit === null && JSON.stringify([...want].sort()) !== JSON.stringify([...have].sort())) note(`${join ? 'join' : 'single'} rows differ`, q, have, want);
        else if (order) { const c = order.split('.').pop(); const keyQ = q.replace(/(select)\s+[\s\S]*?\s+from/i, `$1 ${order} FROM`); const g = fx.exec(keyQ).rows.map((x) => x.join('|')); const l = lite.prepare(keyQ).all().map((x) => norm(Object.values(x)[0])); if (JSON.stringify(g) !== JSON.stringify(l)) note('order differs', keyQ, g, l); }
    }
}
console.log(`${checked} queries, ${[...failures.values()].reduce((a, f) => a + f.length, 0)} differences`);
for (const [k, f] of failures) { console.log(k, f.length); for (const x of f.sort((a, b) => a.q.length - b.q.length).slice(0, 4)) console.log('  ', JSON.stringify(x).slice(0, 420)); }
process.exitCode = failures.size ? 1 : 0;
