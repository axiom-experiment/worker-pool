'use strict';
const { parentPort } = require('worker_threads');
parentPort.on('message', (data) => {
  if (data && data.__crash) throw new Error('intentional crash');
  if (data && data.__slow) {
    setTimeout(() => parentPort.postMessage({ echo: data.value, pid: process.pid }), data.__slow);
    return;
  }
  parentPort.postMessage({ echo: data, pid: process.pid });
});
