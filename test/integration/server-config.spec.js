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
         * Connect with the given "primary" host config and return the client flags of the connection.
         *
         * @param {Object} primary
         * @returns {Promise.<number>}
         */
        async function connectionFlags(primary) {
            let clientFlags;
            const ds = FloraMysqlFactory.create({
                ...ciCfg,
                servers: { default: { ...ciCfg.servers.default, primary } },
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
            const clientFlags = await connectionFlags(ciCfg.servers.default.primary);

            assert.ok(!(clientFlags & CLIENT_FOUND_ROWS), 'FOUND_ROWS flag must not be set');
        });

        [{ flags: ['INTERACTIVE'] }, { dbCfg: { default: { flags: ['INTERACTIVE'] } } }].forEach((flagsCfg) => {
            it(`should add custom flags to the default flags: ${JSON.stringify(flagsCfg)}`, async () => {
                const defaultFlags = await connectionFlags(ciCfg.servers.default.primary);
                const clientFlags = await connectionFlags({ ...ciCfg.servers.default.primary, ...flagsCfg });

                assert.equal(clientFlags, defaultFlags | CLIENT_INTERACTIVE, 'only the INTERACTIVE flag must be added');
            });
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
