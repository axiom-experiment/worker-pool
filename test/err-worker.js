'use strict';
const { parentPort } = require('worker_threads');
parentPort.on('message', () => {
  parentPort.postMessage({ __error: 'worker reported error' });
});
