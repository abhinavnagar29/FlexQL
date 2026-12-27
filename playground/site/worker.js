// The database process. The page can terminate it at any moment; only the log it has sent out survives.
import { startEngine } from './engine.js';
let db, files, sent = 0;

const newLog = () => {
    const f = files.get('flexql.wal');
    if (!f || f.size <= sent) return null;
    const part = f.data.slice(sent, f.size);
    sent = f.size;
    return part;
};
const describe = (table) => db.exec(`DESCRIBE ${table};`).rows.map((r) => r[0].split('|'));
const tables = () => db.exec('SHOW TABLES;').rows.map(([name]) => ({ name, rows: db.exec(`SELECT ${describe(name)[0][0]} FROM ${name};`).count })).reverse();

// SHOW, DESCRIBE and joins answer with one "a|b|c" string per row. Turn it back into columns.
function split(sql, r) {
    if (r.error || r.columns[0] !== 'row') return r;
    let heads;
    if (/^\s*show/i.test(sql)) heads = ['TABLE_NAME'];
    else if (/^\s*desc/i.test(sql)) heads = ['COLUMN_NAME', 'TYPE', 'KEY'];
    else {
        const [, list, a, b] = /select\s+([\s\S]+?)\s+from\s+"?(\w+)"?\s+(?:inner\s+)?join\s+"?(\w+)/i.exec(sql) ?? [];
        if (!list) return r;
        heads = list.trim() === '*' ? [a, b].flatMap((t) => describe(t).map(([c]) => `${t}.${c}`)) : list.split(',').map((c) => c.trim().split('.').pop());
        heads = heads.map((h) => h.toUpperCase());
    }
    const rows = r.rows.map(([line]) => line.split('|'));
    return rows.every((row) => row.length === heads.length) ? { ...r, columns: heads, rows } : r;
}

onmessage = async ({ data: { id, type, sql, module, log, rows } }) => {
    try {
        if (type === 'start') {
            files = new Map(log.length ? [['flexql.wal', { data: log, size: log.length }]] : []);
            sent = log.length;
            db = await startEngine(module, files);
            postMessage({ id, ms: db.openMs, tables: tables() });
        } else if (type === 'sql') {
            const r = split(sql, db.exec(sql));
            const part = newLog();
            postMessage({ id, ...r, log: part, tables: part ? tables() : null });
        } else {
            let ms = 0;
            for (let i = 0; i < rows; i += 5000) {
                let values = '';
                for (let k = i + 1; k <= Math.min(rows, i + 5000); k++) values += `${values ? ',' : ''}(${k},'user${k}',${k * 7919 % 100000})`;
                const r = db.exec(`INSERT INTO ACCOUNTS VALUES ${values};`);
                if (r.error) throw new Error(r.error);
                ms += r.ms;
                postMessage({ id, progress: Math.min(rows, i + 5000), ms, log: newLog() });
            }
            postMessage({ id, ms, tables: tables() });
        }
    } catch (e) {
        postMessage({ id, crashed: String(e?.message ?? e) });
    }
};
