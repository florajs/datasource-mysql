'use strict';

const assert = require('node:assert/strict');
const { describe, it } = require('node:test');

const connectionStatus = require('../../lib/connection-status');

// minimal mysql2 promise pool: only the internals read by the status
const fakePool = (host) => ({ pool: { config: { connectionConfig: { host } } } });
const idle = (host) => ({ host, open: 0, sleeping: 0, waiting: 0 });

describe('connection status', () => {
    it('should report primary and replica pool', () => {
        const pools = { default: { user: { primary: fakePool('primary'), replica: fakePool('replica') } } };

        assert.deepEqual(connectionStatus(pools), {
            default: { user: { primary: idle('primary'), replica: idle('replica') } }
        });
    });

    it('should report a pool registered as primary and replica only once', () => {
        const primary = fakePool('primary');

        assert.deepEqual(connectionStatus({ default: { user: { primary, replica: primary } } }), {
            default: { user: { primary: idle('primary') } }
        });
    });
});
