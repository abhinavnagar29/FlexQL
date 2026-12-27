// node test.mjs            answers, bad input and crash recovery
// node test.mjs million    a million rows, killed and recovered
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { startEngine } from './site/engine.js';
const module = new WebAssembly.Module(fs.readFileSync(new URL('./site/flexql.wasm', import.meta.url)));
let files = new Map(), db = await startEngine(module, files);
const ok = (sql) => { const r = db.exec(sql); assert.ok(!r.error, `${sql}: ${r.error}`); return r.rows; };
const bad = (sql, why) => assert.match(db.exec(sql).error ?? 'no error', why, sql);
const J = 'SELECT P.NAME, T.TOOL FROM P INNER JOIN T ON P.ID = T.PID';

if (process.argv[2] !== 'million') {
    ok('CREATE TABLE P(ID INT PRIMARY KEY, NAME VARCHAR(32), SCORE DECIMAL);');
    ok("INSERT INTO P VALUES (1, 'FlexQL', 10.5), (2, 'SimNet', 20), (3, 'Link|Vault', 5);");
    ok('CREATE TABLE T(PID INT, TOOL VARCHAR(32));');
    ok("INSERT INTO T VALUES (1,'C++17'),(2,'Python'),(3,'Redis'),(3,'Postgres');");
    assert.equal(ok('SELECT * FROM P;').length, 3);
    for (const q of ["SELECT ID FROM P WHERE NAME = 'SimNet';", "SELECT ID FROM P WHERE NAME='SimNet';", "select id from p where name =   'SimNet'", "SELECT ID FROM P WHERE NAME > 'M';"]) assert.deepEqual(ok(q), [['2']], q);
    assert.deepEqual(ok('SELECT NAME FROM P WHERE SCORE > 6 ORDER BY SCORE DESC;'), [['SimNet'], ['FlexQL']]);
    assert.deepEqual(ok("SELECT * FROM P WHERE NAME = 'नमस्ते';"), []);
    assert.equal(ok(`${J};`).length, 4);
    assert.deepEqual(ok(`${J} WHERE T.TOOL = 'Redis';`), [['Link|Vault|Redis']]);
    assert.deepEqual(ok(`${J} WHERE P.NAME = 'FlexQL';`), [['FlexQL|C++17']]);
    assert.deepEqual(ok(`${J} ORDER BY T.TOOL;`).map((r) => r[0].split('|').at(-1)), ['C++17', 'Postgres', 'Python', 'Redis']);
    assert.deepEqual(ok(`${J} WHERE P.ID = 3 ORDER BY T.TOOL DESC;`).map((r) => r[0].split('|').at(-1)), ['Redis', 'Postgres']);
    ok('CREATE TABLE L(N VARCHAR(32), V INT);'); ok("INSERT INTO L VALUES ('SimNet', 7);");
    assert.deepEqual(ok('SELECT P.ID, L.V FROM P INNER JOIN L ON P.NAME = L.N;'), [['2|7']]);
    bad("SELECT * FROM P WHERE ID = 1 AND NAME = 'x';", /unsupported/); assert.deepEqual(ok('SELECT ID FROM P ORDER BY ID DESC LIMIT 2;'), [['3'], ['2']]); assert.equal(ok('SELECT * FROM P LIMIT 0;').length, 0); assert.equal(ok(`${J} LIMIT 1`).length, 1);
    bad('SELECT * FROM P LIMIT;', /bad number/); bad('SELECT * FROM P LIMIT -1;', /bad number/); bad('SELECT * FROM P LIMIT 1.5;', /bad number/); bad('SELECT * FROM P LIMIT 1 ORDER BY ID;', /unsupported/);
    bad(`${J} WHERE P.ID = 1 OR P.ID = 2;`, /unsupported/);
    bad('DELETE FROM P WHERE ID = 1;', /unsupported/); assert.equal(ok('SELECT * FROM P;').length, 3);
    for (const q of ['SELEC * FROM P;', '', ';', 'SELECT * FROM P WHERE', 'SELECT COUNT(*) FROM P;', 'DROP TABLE P;', 'CREATE TABLE Z(', 'CREATE TABLE Z();', "INSERT INTO P VALUES (1", 'INSERT INTO P VALUES (1);', "x'\u0000y", 'A'.repeat(200000), `INSERT INTO P VALUES (${'('.repeat(9999)}`, "SELECT '"]) bad(q, /error|missing|bad/);
    bad('SELECT * FROM NOPE;', /missing table/); bad('CREATE TABLE P(ID INT);', /exists/); bad('SELECT NOPE FROM P;', /unknown column/); bad('SELECT * FROM P WHERE NOPE = 1;', /unknown column/);
    assert.equal(ok('SELECT * FROM P;').length, 3);
    ok("INSERT INTO P VALUES (4, 'after', 1);");
    db = await startEngine(module, files); // killed: never closed
    assert.equal(ok('SELECT * FROM P;').length, 4); assert.equal(ok(`${J};`).length, 4);
    ok('DELETE FROM P;'); db = await startEngine(module, files); assert.equal(ok('SELECT * FROM P;').length, 0);
    ok("INSERT INTO P VALUES (9, 'x', 1);"); const log = files.get('flexql.wal'); log.size -= 5; // died halfway through a write
    db = await startEngine(module, files); assert.equal(ok('SELECT * FROM P;').length, 0); assert.equal(ok('SELECT * FROM T;').length, 4);
    console.log('answers, bad input and recovery: pass');
} else {
    ok('CREATE TABLE A(ID INT PRIMARY KEY, NAME VARCHAR(32), BALANCE INT);');
    let ms = 0;
    for (let i = 0; i < 1e6; i += 5000) { const r = db.exec(`INSERT INTO A VALUES ${Array.from({ length: 5000 }, (_, k) => `(${i + k + 1},'user${i + k + 1}',${(i + k) * 7919 % 100000})`).join(',')};`); assert.ok(!r.error); ms += r.ms; }
    db = await startEngine(module, files);
    assert.deepEqual(ok('SELECT NAME FROM A WHERE ID = 1000000;'), [['user1000000']]);
    assert.equal(db.exec('SELECT NAME FROM A;').count, 1e6);
    console.log(`million rows: pass (stored in ${ms.toFixed(0)} ms, recovered in ${db.openMs.toFixed(0)} ms)`);
}
