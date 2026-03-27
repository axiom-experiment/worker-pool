'use strict';

const { Worker, isMainThread, parentPort, workerData } = require('worker_threads');
const { EventEmitter } = require('events');
const path = require('path');
const os = require('os');

/**
 * WorkerPool — Zero-dependency worker thread pool for Node.js
 *
 * @example
 * const pool = new WorkerPool('./my-worker.js', { size: 4 });
 * const result = await pool.run({ data: 'payload' });
 * await pool.shutdown();
 */
class WorkerPool extends EventEmitter {
  /**
   * @param {string} workerScript  Path to the worker script
   * @param {object} [options]
   * @param {number} [options.size]        Pool size (default: CPU count)
   * @param {number} [options.maxQueue]    Max queued tasks (default: Infinity)
   * @param {number} [options.taskTimeout] Task timeout in ms (default: 0 = no timeout)
   * @param {object} [options.workerData]  Static data passed to every worker on init
   */
  constructor(workerScript, options = {}) {
    super();

    if (!workerScript) throw new Error('WorkerPool: workerScript is required');

    this.workerScript = path.resolve(workerScript);
    this.size = options.size ?? (os.availableParallelism?.() ?? os.cpus().length);
    this.maxQueue = options.maxQueue ?? Infinity;
    this.taskTimeout = options.taskTimeout ?? 0;
    this.workerData = options.workerData ?? {};

    if (this.size < 1) throw new RangeError('WorkerPool: size must be >= 1');

    /** @type {Array<{worker: Worker, busy: boolean, taskCount: number}>} */
    this._workers = [];
    /** @type {Array<{data: any, resolve: Function, reject: Function, timer?: any}>} */
    this._queue = [];

    this._terminated = false;
    this._pendingShutdown = null;

    this._init();
  }

  // ─── Internal ──────────────────────────────────────────────────────────────

  _init() {
    for (let i = 0; i < this.size; i++) {
      this._spawnWorker();
    }
  }

  _spawnWorker() {
    const entry = {
      worker: null,
      busy: false,
      taskCount: 0,
      _task: null,
    };

    const w = new Worker(this.workerScript, {
      workerData: this.workerData,
    });

    w.on('message', (result) => {
      const task = entry._task;
      entry.busy = false;
      entry._task = null;

      if (task) {
        if (task.timer) clearTimeout(task.timer);

        if (result && result.__error) {
          task.reject(new Error(result.__error));
        } else {
          task.resolve(result);
        }
      }

      this._dispatch();
      this.emit('taskComplete', { workerIndex: this._workers.indexOf(entry) });
    });

    w.on('error', (err) => {
      const task = entry._task;
      entry.busy = false;
      entry._task = null;

      if (task) {
        if (task.timer) clearTimeout(task.timer);
        task.reject(err);
      }

      this.emit('workerError', err);

      // Replace crashed worker
      this._workers.splice(this._workers.indexOf(entry), 1);
      if (!this._terminated) {
        this._spawnWorker();
        this._dispatch();
      }
    });

    w.on('exit', (code) => {
      const idx = this._workers.indexOf(entry);
      if (idx !== -1) this._workers.splice(idx, 1);

      if (code !== 0 && !this._terminated) {
        this.emit('workerExit', code);
      }
    });

    entry.worker = w;
    this._workers.push(entry);
  }

  _dispatch() {
    if (this._queue.length === 0) {
      if (this._pendingShutdown && this._activeTasks === 0) {
        this._completeShutdown();
      }
      return;
    }

    const idle = this._workers.find(e => !e.busy);
    if (!idle) return;

    const task = this._queue.shift();
    idle.busy = true;
    idle.taskCount++;
    idle._task = task;

    if (this.taskTimeout > 0) {
      task.timer = setTimeout(() => {
        idle._task = null;
        idle.busy = false;
        task.reject(new Error('WorkerPool: task timed out after ' + this.taskTimeout + 'ms'));
        idle.worker.terminate().then(() => {
          if (!this._terminated) this._spawnWorker();
        });
        this._dispatch();
      }, this.taskTimeout);
    }

    idle.worker.postMessage(task.data);
    this.emit('taskStart', { queueDepth: this._queue.length });
  }

  get _activeTasks() {
    return this._workers.filter(e => e.busy).length;
  }

  async _completeShutdown() {
    await Promise.all(this._workers.map(e => e.worker.terminate()));
    this._workers = [];
    this._terminated = true;
    this._pendingShutdown();
    this._pendingShutdown = null;
  }

  // ─── Public API ────────────────────────────────────────────────────────────

  /**
   * Run a task in the pool.
   *
   * @param {any} data  Serializable data sent to the worker
   * @returns {Promise<any>}  Resolves with the worker's response
   */
  run(data) {
    if (this._terminated) {
      return Promise.reject(new Error('WorkerPool: pool has been shut down'));
    }

    if (this._queue.length >= this.maxQueue) {
      return Promise.reject(new Error('WorkerPool: task queue is full (maxQueue=' + this.maxQueue + ')'));
    }

    return new Promise((resolve, reject) => {
      const task = { data, resolve, reject, timer: null };
      this._queue.push(task);
      this._dispatch();
    });
  }

  /**
   * Gracefully shut down the pool.
   * Waits for all in-flight tasks to complete before terminating workers.
   *
   * @param {number} [force=0]  If > 0, force-terminate after this many ms
   * @returns {Promise<void>}
   */
  shutdown(force = 0) {
    if (this._terminated) return Promise.resolve();

    return new Promise((resolve, reject) => {
      // Reject any queued tasks that haven't started
      while (this._queue.length) {
        const task = this._queue.shift();
        task.reject(new Error('WorkerPool: shut down while task was queued'));
      }

      if (this._activeTasks === 0) {
        this._terminated = true;
        Promise.all(this._workers.map(e => e.worker.terminate())).then(() => {
          this._workers = [];
          resolve();
        });
        return;
      }

      // Wait for in-flight tasks
      this._pendingShutdown = resolve;

      if (force > 0) {
        setTimeout(() => {
          if (!this._terminated) {
            this._terminated = true;
            Promise.all(this._workers.map(e => e.worker.terminate())).then(() => {
              this._workers = [];
              resolve();
            });
          }
        }, force);
      }
    });
  }

  /**
   * Pool statistics.
   * @returns {{ size: number, idle: number, busy: number, queued: number, totalTasksRun: number }}
   */
  get stats() {
    const busy = this._workers.filter(e => e.busy).length;
    return {
      size: this._workers.length,
      idle: this._workers.length - busy,
      busy,
      queued: this._queue.length,
      totalTasksRun: this._workers.reduce((sum, e) => sum + e.taskCount, 0),
    };
  }
}

module.exports = WorkerPool;
module.exports.WorkerPool = WorkerPool;
