'use strict';
const path = require('path');
const WorkerPool = require('../src/index.js');

const ECHO_WORKER = path.join(__dirname, 'echo-worker.js');
const ERR_WORKER  = path.join(__dirname, 'err-worker.js');

let passed = 0, failed = 0;

async function test(name, fn) {
  try { await fn(); console.log('  PASS', name); passed++; }
  catch (err) { console.error('  FAIL', name); console.error('      ', err.message); failed++; }
}
function assert(cond, msg) { if (!cond) throw new Error(msg || 'Assertion failed'); }
function eq(a, b, msg) { if (a !== b) throw new Error(msg || 'Expected ' + JSON.stringify(b) + ' got ' + JSON.stringify(a)); }

(async function main() {
  console.log('worker-pool test suite');

  await test('creates pool with default size', async () => {
    const p = new WorkerPool(ECHO_WORKER); assert(p.stats.size >= 1); await p.shutdown();
  });

  await test('respects custom pool size', async () => {
    const p = new WorkerPool(ECHO_WORKER, { size: 2 }); eq(p.stats.size, 2); await p.shutdown();
  });

  await test('throws on invalid pool size', async () => {
    let threw = false; try { new WorkerPool(ECHO_WORKER, { size: 0 }); } catch { threw = true; } assert(threw);
  });

  await test('throws if no workerScript provided', async () => {
    let threw = false; try { new WorkerPool(); } catch { threw = true; } assert(threw);
  });

  await test('runs a single task and resolves', async () => {
    const p = new WorkerPool(ECHO_WORKER, { size: 2 }); const r = await p.run(42); eq(r.echo, 42); await p.shutdown();
  });

  await test('handles 8 concurrent tasks', async () => {
    const p = new WorkerPool(ECHO_WORKER, { size: 4 });
    const rs = await Promise.all([1,2,3,4,5,6,7,8].map(n => p.run(n)));
    rs.forEach((r,i) => eq(r.echo, i+1, 'mismatch at ' + i));
    await p.shutdown();
  });

  await test('queues tasks when workers are busy', async () => {
    const p = new WorkerPool(ECHO_WORKER, { size: 2 });
    const t = Date.now();
    const rs = await Promise.all([1,2,3,4].map(n => p.run({ __slow: 60, value: n })));
    assert(Date.now() - t >= 100, 'should take 2 rounds'); eq(rs.length, 4);
    await p.shutdown();
  });

  await test('stats: idle + busy = size', async () => {
    const p = new WorkerPool(ECHO_WORKER, { size: 3 }); const s = p.stats;
    eq(s.idle + s.busy, s.size); await p.shutdown();
  });

  await test('propagates worker-reported errors', async () => {
    const p = new WorkerPool(ERR_WORKER, { size: 1 });
    let threw = false;
    try { await p.run({}); } catch(e) { threw = true; assert(e.message.includes('worker reported error')); }
    assert(threw); await p.shutdown();
  });

  await test('run() rejects after shutdown', async () => {
    const p = new WorkerPool(ECHO_WORKER, { size: 1 }); await p.shutdown();
    let threw = false; try { await p.run(1); } catch { threw = true; } assert(threw);
  });

  await test('rejects when queue is full', async () => {
    const p = new WorkerPool(ECHO_WORKER, { size: 1, maxQueue: 1 });
    p.run({ __slow: 300, value: 'busy' }).catch(() => {});
    p.run({ __slow: 300, value: 'q1' }).catch(() => {});
    let threw = false;
    try { await p.run(99); } catch(e) { threw = true; assert(e.message.includes('queue is full')); }
    assert(threw); await p.shutdown(700);
  });

  await test('task timeout rejects and pool recovers', async () => {
    const p = new WorkerPool(ECHO_WORKER, { size: 1, taskTimeout: 50 });
    let threw = false;
    try { await p.run({ __slow: 300, value: 'slow' }); } catch(e) { threw = true; assert(e.message.includes('timed out')); }
    assert(threw);
    await new Promise(r => setTimeout(r, 200));
    const r = await p.run('recover'); eq(r.echo, 'recover');
    await p.shutdown();
  });

  await test('shutdown waits for in-flight tasks', async () => {
    const p = new WorkerPool(ECHO_WORKER, { size: 1 });
    const t = p.run({ __slow: 100, value: 'fly' }); const s = p.shutdown();
    const [r] = await Promise.all([t, s]); eq(r.echo, 'fly');
  });

  await test('tracks totalTasksRun', async () => {
    const p = new WorkerPool(ECHO_WORKER, { size: 2 });
    await Promise.all([p.run(1), p.run(2), p.run(3)]); eq(p.stats.totalTasksRun, 3); await p.shutdown();
  });

  await test('emits taskComplete event', async () => {
    const p = new WorkerPool(ECHO_WORKER, { size: 1 }); let fired = false;
    p.on('taskComplete', () => { fired = true; }); await p.run('x');
    assert(fired); await p.shutdown();
  });

  await test('emits taskStart event', async () => {
    const p = new WorkerPool(ECHO_WORKER, { size: 1 }); let fired = false;
    p.on('taskStart', () => { fired = true; }); await p.run('x');
    assert(fired); await p.shutdown();
  });

  await test('handles string payloads', async () => {
    const p = new WorkerPool(ECHO_WORKER, { size: 1 }); const r = await p.run('hello'); eq(r.echo, 'hello'); await p.shutdown();
  });

  await test('handles object payloads', async () => {
    const p = new WorkerPool(ECHO_WORKER, { size: 1 }); const r = await p.run({ k: 'v', n: 7 });
    eq(r.echo.k, 'v'); eq(r.echo.n, 7); await p.shutdown();
  });

  await test('handles array payloads', async () => {
    const p = new WorkerPool(ECHO_WORKER, { size: 1 }); const r = await p.run([1,2,3]);
    eq(r.echo[0], 1); eq(r.echo[2], 3); await p.shutdown();
  });

  await test('double shutdown is safe', async () => {
    const p = new WorkerPool(ECHO_WORKER, { size: 1 }); await p.shutdown(); await p.shutdown();
  });

  console.log('');
  console.log('Results: ' + passed + ' passed, ' + failed + ' failed');
  if (failed > 0) { console.error('SOME TESTS FAILED'); process.exit(1); }
  else { console.log('All tests passed.'); }
})();