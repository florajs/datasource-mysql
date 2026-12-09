'use strict';

const assert = require('node:assert/strict');
const { afterEach, beforeEach, describe, it, mock } = require('node:test');
const mysql = require('mysql2/promise');

const { FloraMysqlFactory } = require('../FloraMysqlFactory');
const astTpl = require('../ast-tpl');

describe('mysql data source', () => {
    const ds = FloraMysqlFactory.create();

    describe('interface', () => {
        it('should export a query function', () => {
            assert.ok(typeof ds.process === 'function');
        });

        it('should export a prepare function', () => {
            assert.ok(typeof ds.prepare === 'function');
        });

        it('should export a getContext function', () => {
            assert.ok(typeof ds.getContext === 'function');
        });

        it('should export a buildSqlAst function', () => {
            assert.ok(typeof ds.buildSqlAst === 'function');
        });
    });

    describe('generate AST data source config', () => {
        it('should generate AST from SQL query', () => {
            const resourceConfig = {
                database: 'test',
                query: 'SELECT flora_request_processing.id, flora_request_processing.col1, flora_request_processing.dataCol FROM flora_request_processing'
            };

            ds.prepare(resourceConfig, ['id', 'col1', 'dataCol']);

            assert.ok(Object.hasOwn(resourceConfig, 'queryAstRaw'));
            assert.deepEqual(resourceConfig.queryAstRaw, astTpl);
        });

        it('should convert "usePrimary" option to boolean', () => {
            const resourceConfig = { database: 'test', table: 't', usePrimary: 'true' };

            ds.prepare(resourceConfig, ['col1']);

            assert.equal(resourceConfig.usePrimary, true);
        });

        it('should prepare search attributes', () => {
            const resourceConfig = {
                database: 'test',
                searchable: 'col1,dataCol',
                query: 'SELECT t.col1, t.dataCol FROM t'
            };

            ds.prepare(resourceConfig, ['col1', 'dataCol']);

            assert.ok(Array.isArray(resourceConfig.searchable));
            assert.deepEqual(resourceConfig.searchable, ['col1', 'dataCol']);
        });

        describe('error handling', () => {
            it('should append query on a parse error', () => {
                const sql = 'SELECT col1 FRO t';
                const resourceConfig = { database: 'test', query: sql };

                assert.throws(
                    () => ds.prepare(resourceConfig, ['col1']),
                    (err) => {
                        assert.ok(Object.hasOwn(err, 'query'));
                        assert.equal(err.query, sql);
                        return true;
                    }
                );
            });

            it('should throw an error if database is not set', () => {
                const resourceConfig = { query: 'SELECT t.col1 FROM t' };

                assert.throws(() => ds.prepare(resourceConfig, ['col1']), {
                    name: 'ImplementationError',
                    message: 'Database must be specified'
                });
            });

            it('should throw an error if database is empty', () => {
                const resourceConfig = { database: '', query: 'SELECT t.col1 FROM t' };

                assert.throws(() => ds.prepare(resourceConfig, ['col1']), {
                    name: 'ImplementationError',
                    message: 'Database must not be empty'
                });
            });

            it('should throw an error if neither query nor table is set', () => {
                const resourceConfig = { database: 'test' };

                assert.throws(() => ds.prepare(resourceConfig, ['col1']), {
                    name: 'ImplementationError',
                    message: 'Option "query" or "table" must be specified'
                });
            });

            it('should throw an error if an attribute is not available in SQL query', () => {
                const resourceConfig = { database: 'test', query: 'SELECT t.col1 FROM t' };

                assert.throws(() => ds.prepare(resourceConfig, ['col1', 'dataCol']), {
                    name: 'ImplementationError',
                    message: 'Attribute "dataCol" is not provided by SQL query'
                });
            });

            it('should throw an error if an attribute is not available as column alias', () => {
                const resourceConfig = { database: 'test', query: 'SELECT t.someWeirdColumnName AS col1 FROM t' };

                assert.throws(() => ds.prepare(resourceConfig, ['col1', 'dataCol']), {
                    name: 'ImplementationError',
                    message: 'Attribute "dataCol" is not provided by SQL query'
                });
            });

            it('should throw an error if columns are not fully qualified', () => {
                const resourceConfig = {
                    database: 'test',
                    query: 'SELECT t1.col1, attr AS dataCol FROM t1 JOIN t2 ON t1.id = t2.id'
                };

                assert.throws(() => ds.prepare(resourceConfig, ['col1', 'dataCol']), {
                    name: 'ImplementationError',
                    message: 'Column "attr" must be fully qualified'
                });
            });

            it('should throw an error if columns are not unique', () => {
                const resourceConfig = { database: 'test', query: 'SELECT t.col1, someAttr AS col1 FROM t' };

                assert.throws(() => ds.prepare(resourceConfig, ['col1', 'dataCol']), { name: 'ImplementationError' });
            });

            it('should throw an error if search attribute is not available in AST', () => {
                const resourceConfig = {
                    database: 'test',
                    searchable: 'col1,nonExistentAttr',
                    query: 'SELECT t.col1 FROM t'
                };

                assert.throws(() => ds.prepare(resourceConfig, ['col1']), {
                    name: 'ImplementationError',
                    message: `Attribute "nonExistentAttr" is not available in AST`
                });
            });
        });

        it('should generate AST from data source config if no SQL query is available', () => {
            const resourceConfig = { database: 'test', table: 'flora_request_processing' };
            const attributes = ['id', 'col1', 'dataCol'];

            ds.prepare(resourceConfig, attributes);

            assert.ok(Object.hasOwn(resourceConfig, 'queryAstRaw'));
            assert.deepEqual(resourceConfig.queryAstRaw, astTpl);
        });
    });

    describe('server config', () => {
        // fake pool: records its config and hands out connections that do nothing
        const fakePool = (config) => ({
            config,
            getConnection: async () => ({
                config,
                connection: {},
                query: async () => [[], []],
                release: () => {}
            }),
            end: async () => {}
        });

        beforeEach(() => mock.method(mysql, 'createPool', fakePool));
        afterEach(() => mock.restoreAll());

        /**
         * Run a query on a data source with the given "default" server config.
         *
         * @param {Object} serverCfg
         * @param {string} [database=user]
         * @returns {Promise.<Object.<string, Object>>} configs of the created pools by host
         */
        async function createdPools(serverCfg, database = 'user') {
            const ds = FloraMysqlFactory.create({ servers: { default: serverCfg } });
            await ds.getContext({ db: database }).query('SELECT 1');

            return Object.fromEntries(mysql.createPool.mock.calls.map(({ arguments: [cfg] }) => [cfg.host, cfg]));
        }

        it('should pass through plain pool options unchanged', async () => {
            const pools = await createdPools({
                primary: { host: 'primary' },
                replica: { host: 'replica', connectionLimit: 20, maxIdle: 15, idleTimeout: 20_000 }
            });

            assert.equal(pools.replica.connectionLimit, 20);
            assert.equal(pools.replica.maxIdle, 15);
            assert.equal(pools.replica.idleTimeout, 20_000);
        });

        describe('flags', () => {
            const servers = { default: { primary: { host: 'primary' } } };

            ['CLIENT_FOUND_ROWS', 'FOUND_ROWS', ' found_rows '].forEach((flag) => {
                it(`should reject the ${JSON.stringify(flag)} flag`, () => {
                    assert.throws(() => FloraMysqlFactory.create({ flags: ['INTERACTIVE', flag], servers }), {
                        name: 'ImplementationError',
                        message: `Flag ${JSON.stringify(flag)} is not supported: CLIENT_FOUND_ROWS is always disabled, affectedRows must only count changed rows`
                    });
                });
            });

            it('should reject flags that are not an array', () => {
                assert.throws(() => FloraMysqlFactory.create({ flags: 'INTERACTIVE', servers }), {
                    name: 'ImplementationError',
                    message: '"flags" option must be an array'
                });
            });

            it('should reject flags in a host config', async () => {
                await assert.rejects(createdPools({ primary: { host: 'primary', flags: ['INTERACTIVE'] } }), {
                    name: 'ImplementationError',
                    message: '"flags" in the config of host "primary" is not supported, use the global "flags" option'
                });
            });

            it('should reject flags in "dbCfg" settings', async () => {
                await assert.rejects(
                    createdPools({
                        primary: { host: 'primary' },
                        replica: { host: 'replica', dbCfg: { default: { flags: ['INTERACTIVE'] } } }
                    }),
                    {
                        name: 'ImplementationError',
                        message:
                            '"flags" in the config of host "replica" is not supported, use the global "flags" option'
                    }
                );
            });
        });

        describe('"dbCfg" settings', () => {
            const serverCfg = {
                primary: { host: 'primary' },
                replica: {
                    host: 'replica',
                    dbCfg: {
                        default: { connectionLimit: 20, maxIdle: 6, idleTimeout: 15_000 },
                        user: { maxIdle: 15 }
                    }
                }
            };

            it('should resolve the settings by database name', async () => {
                const pools = await createdPools(serverCfg, 'user');

                assert.equal(pools.replica.connectionLimit, 20);
                assert.equal(pools.replica.maxIdle, 15);
                assert.equal(pools.replica.idleTimeout, 15_000);
            });

            it('should fall back to the "default" settings for databases without an override', async () => {
                const pools = await createdPools(serverCfg, 'mobile');

                assert.equal(pools.replica.connectionLimit, 20);
                assert.equal(pools.replica.maxIdle, 6);
                assert.equal(pools.replica.idleTimeout, 15_000);
            });

            it('should reject a "dbCfg" without "default" settings', async () => {
                await assert.rejects(
                    createdPools({
                        primary: { host: 'primary' },
                        replica: { host: 'replica', dbCfg: { user: { maxIdle: 15 } } }
                    }),
                    {
                        name: 'ImplementationError',
                        message: '"dbCfg" config for host "replica" must include "default" settings'
                    }
                );
            });

            it('should reject resolved settings with maxIdle greater than connectionLimit', async () => {
                await assert.rejects(
                    createdPools({
                        primary: { host: 'primary' },
                        replica: {
                            host: 'replica',
                            dbCfg: {
                                default: { connectionLimit: 20, maxIdle: 6 },
                                user: { connectionLimit: 10, maxIdle: 15 }
                            }
                        }
                    }),
                    {
                        name: 'ImplementationError',
                        message:
                            'Resolved maxIdle (15) exceeds connectionLimit (10) for host "replica", database "user"'
                    }
                );
            });
        });
    });

    describe('closing connection pools', () => {
        // fake pool: hands out connections that do nothing, records end() calls
        const fakePool = () => ({
            getConnection: async () => ({ config: {}, connection: {}, query: async () => [[], []], release: () => {} }),
            end: mock.fn(async () => {})
        });

        beforeEach(() => mock.method(mysql, 'createPool', fakePool));
        afterEach(() => mock.restoreAll());

        /**
         * Run a query, close the data source and return how often each created pool was ended, by host.
         *
         * @param {Object} serverCfg
         * @returns {Promise.<Object.<string, number>>} e.g. { primary: 1, replica: 1 }
         */
        async function endCallsByHost(serverCfg) {
            const ds = FloraMysqlFactory.create({ servers: { default: serverCfg } });
            await ds.getContext({ db: 'user' }).query('SELECT 1');
            await ds.close();

            return Object.fromEntries(
                mysql.createPool.mock.calls.map(({ arguments: [{ host }], result }) => [
                    host,
                    result.end.mock.callCount()
                ])
            );
        }

        it('should create only a primary pool and end it once without a configured replica', async () => {
            assert.deepEqual(await endCallsByHost({ primary: { host: 'primary' } }), { primary: 1 });
        });

        it('should end primary and replica pool once each', async () => {
            assert.deepEqual(await endCallsByHost({ primary: { host: 'primary' }, replica: { host: 'replica' } }), {
                primary: 1,
                replica: 1
            });
        });
    });
});
