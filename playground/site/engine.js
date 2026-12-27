// Runs FlexQL (C++17, compiled to WebAssembly) with its files in memory.
// `files` outlives an engine: drop one without closing it and the next one recovers from the log.
const enc = new TextEncoder();
const dec = new TextDecoder();
const OK = 0, BADF = 8, EXIST = 20, NOENT = 44, NOSYS = 52;

function wasi(files, env, log) {
    const fds = new Map([[3, { dir: true }]]);
    let memory, next = 4;
    const view = () => new DataView(memory.buffer);
    const bytes = (p, n) => new Uint8Array(memory.buffer, p, n);
    const str = (p, n) => dec.decode(bytes(p, n)).replace(/^\/+/, '');
    const vars = Object.entries(env).map(([k, v]) => enc.encode(`${k}=${v}\0`));
    const stat = (p, size, type) => { bytes(p, 64).fill(0); view().setUint8(p + 16, type); view().setBigUint64(p + 32, BigInt(size), true); return OK; };
    const grow = (f, need) => {
        if (need <= f.data.length) return;
        const d = new Uint8Array(Math.max(need, f.data.length * 2, 4096));
        d.set(f.data.subarray(0, f.size)); f.data = d;
    };
    const vectors = (p, n, each) => {
        let total = 0;
        for (let i = 0; i < n; i++) {
            const at = view().getUint32(p + i * 8, true), len = view().getUint32(p + i * 8 + 4, true);
            const done = each(at, len); total += done;
            if (done < len) break;
        }
        return total;
    };
    const calls = {
        args_sizes_get: (c, s) => { view().setUint32(c, 0, true); view().setUint32(s, 0, true); return OK; },
        args_get: () => OK,
        environ_sizes_get: (c, s) => { view().setUint32(c, vars.length, true); view().setUint32(s, vars.reduce((a, v) => a + v.length, 0), true); return OK; },
        environ_get: (list, buf) => { for (const v of vars) { view().setUint32(list, buf, true); bytes(buf, v.length).set(v); list += 4; buf += v.length; } return OK; },
        clock_time_get: (id, _, out) => { view().setBigUint64(out, BigInt(Math.round((id === 0 ? Date.now() : performance.now()) * 1e6)), true); return OK; },
        random_get: (p, n) => { crypto.getRandomValues(bytes(p, n)); return OK; },
        fd_prestat_get: (fd, p) => { if (fd !== 3) return BADF; view().setUint8(p, 0); view().setUint32(p + 4, 1, true); return OK; },
        fd_prestat_dir_name: (fd, p, n) => { bytes(p, n).set(enc.encode('/')); return OK; },
        fd_fdstat_get: (fd, p) => { bytes(p, 24).fill(0); view().setUint8(p, fd < 3 ? 2 : fds.get(fd)?.dir ? 3 : 4); view().setBigUint64(p + 8, ~0n & 0xffffffffffffffffn, true); view().setBigUint64(p + 16, 0xffffffffffffffffn, true); return fd < 3 || fds.has(fd) ? OK : BADF; },
        fd_fdstat_set_flags: () => OK,
        path_open: (_d, _l, p, n, oflags, _b, _i, flags, out) => {
            const name = str(p, n);
            let file = files.get(name);
            if (!file && !(oflags & 1)) return NOENT;
            if (file && oflags & 4) return EXIST;
            if (!file) files.set(name, file = { data: new Uint8Array(0), size: 0 });
            if (oflags & 8) file.size = 0;
            fds.set(next, { file, at: 0, append: Boolean(flags & 1) });
            view().setUint32(out, next++, true);
            return OK;
        },
        fd_read: (fd, p, n, out) => {
            const f = fds.get(fd); if (!f?.file) return BADF;
            view().setUint32(out, vectors(p, n, (at, len) => { const k = Math.max(0, Math.min(len, f.file.size - f.at)); bytes(at, k).set(f.file.data.subarray(f.at, f.at + k)); f.at += k; return k; }), true);
            return OK;
        },
        fd_write: (fd, p, n, out) => {
            const f = fds.get(fd);
            if (fd > 2 && !f?.file) return BADF;
            view().setUint32(out, vectors(p, n, (at, len) => {
                if (fd < 3) { log(dec.decode(bytes(at, len).slice())); return len; }
                if (f.append) f.at = f.file.size;
                grow(f.file, f.at + len); f.file.data.set(bytes(at, len), f.at); f.at += len; f.file.size = Math.max(f.file.size, f.at);
                return len;
            }), true);
            return OK;
        },
        fd_seek: (fd, off, whence, out) => {
            const f = fds.get(fd); if (!f?.file) return BADF;
            f.at = Number(off) + (whence === 1 ? f.at : whence === 2 ? f.file.size : 0);
            view().setBigUint64(out, BigInt(f.at), true); return OK;
        },
        fd_close: (fd) => (fds.delete(fd) ? OK : BADF),
        fd_sync: () => OK,
        fd_datasync: () => OK,
        fd_filestat_get: (fd, p) => { const f = fds.get(fd); return f ? stat(p, f.file?.size ?? 0, f.dir ? 3 : 4) : BADF; },
        path_filestat_get: (_d, _f, p, n, out) => { const f = files.get(str(p, n)); return f ? stat(out, f.size, 4) : NOENT; },
        path_unlink_file: (_d, p, n) => (files.delete(str(p, n)) ? OK : NOENT),
        path_rename: (_d, p, n, _e, q, m) => { const f = files.get(str(p, n)); if (!f) return NOENT; files.delete(str(p, n)); files.set(str(q, m), f); return OK; },
        proc_exit: (code) => { throw new Error(`engine stopped (${code})`); },
    };
    return { imports: new Proxy(calls, { get: (t, k) => t[k] ?? (() => NOSYS) }), use: (m) => { memory = m; } };
}

export async function startEngine(module, files, log = () => {}) {
    const w = wasi(files, { FLEXQL_NET: '0', FLEXQL_WAL_PATH: '/flexql.wal', FLEXQL_SNAPSHOT_PATH: '/flexql.snap', FLEXQL_WAL_IMMEDIATE: '1', FLEXQL_QUERY_CACHE: '0' }, log);
    const imports = {};
    for (const { module: m, name } of WebAssembly.Module.imports(module)) (imports[m] ??= {})[name] = w.imports[name];
    const { exports: x } = await WebAssembly.instantiate(module, imports);
    w.use(x.memory);
    x._initialize();
    const t = performance.now();
    if (x.fx_open() !== 0) throw new Error('FlexQL could not open its files');
    const openMs = performance.now() - t;
    return {
        openMs,
        exec(sql) {
            const raw = enc.encode(`${sql}\0`);
            const p = x.fx_alloc(raw.length);
            new Uint8Array(x.memory.buffer, p, raw.length).set(raw);
            const start = performance.now();
            const out = x.fx_exec(p);
            const ms = performance.now() - start;
            x.fx_free(p);
            const mem = new Uint8Array(x.memory.buffer);
            const text = dec.decode(mem.subarray(out, mem.indexOf(0, out)));
            if (text[0] === '\x15') return { error: text.slice(1), ms };
            const lines = text ? text.slice(0, -1).split('\n').map((l) => l.split('\x1f')) : [];
            return { columns: lines[0] ?? [], rows: lines.slice(1), count: x.fx_rows(), ms };
        },
        close: () => x.fx_close(),
        memory: () => x.memory.buffer.byteLength,
    };
}
