'use strict';

const assert = require('node:assert/strict');
const { after, describe, it } = require('node:test');

const { FloraMysqlFactory } = require('../FloraMysqlFactory');
const ciCfg = require('./ci-config');

describe('server config', () => {
    const DATABASE = process.env.MYSQL_DATABASE || 'flora_mysql_testdb';

    describe('flags', () => {
        // client capability flags of the MySQL protocol (not exported by mysql2)
        const CLIENT_FOUND_ROWS = 0x00000002;
        const CLIENT_INTERACTIVE = 0x00000400; // not set by mysql2 by default

        /**
         * Connect with the given data source options and return the client flags of the connection.
         *
         * @param {Object} [options]
         * @returns {Promise.<number>}
         */
        async function connectionFlags(options = {}) {
            let clientFlags;
            const ds = FloraMysqlFactory.create({
                ...ciCfg,
                ...options,
                onConnect: (connection) => {
                    clientFlags = connection.config.clientFlags;
                }
            });

            try {
                await ds.getContext({ db: DATABASE }).query('SELECT 1');
            } finally {
                await ds.close();
            }

            return clientFlags;
        }

        it('should connect without FOUND_ROWS flag', async () => {
            const clientFlags = await connectionFlags();

            assert.ok(!(clientFlags & CLIENT_FOUND_ROWS), 'FOUND_ROWS flag must not be set');
        });

        it('should add the global flags to the default flags', async () => {
            const defaultFlags = await connectionFlags();
            const clientFlags = await connectionFlags({ flags: ['INTERACTIVE'] });

            assert.equal(clientFlags, defaultFlags | CLIENT_INTERACTIVE, 'only the INTERACTIVE flag must be added');
        });
    });

    describe('databases', () => {
        const ds = FloraMysqlFactory.create(ciCfg);
        const SECOND_DATABASE = `${DATABASE}_second`;

        after(async () => {
            await ds.getContext({ db: DATABASE }).exec(`DROP DATABASE IF EXISTS ${SECOND_DATABASE}`);
            await ds.close();
        });

        it('should connect to the requested database', async () => {
            await ds.getContext({ db: DATABASE }).exec(`CREATE DATABASE IF NOT EXISTS ${SECOND_DATABASE}`);

            assert.equal(await ds.getContext({ db: DATABASE }).queryOne('SELECT DATABASE()'), DATABASE);
            assert.equal(await ds.getContext({ db: SECOND_DATABASE }).queryOne('SELECT DATABASE()'), SECOND_DATABASE);
        });
    });
});
