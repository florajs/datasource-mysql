'use strict';

const assert = require('node:assert/strict');
const { describe, it } = require('node:test');

const { FloraMysqlFactory } = require('../FloraMysqlFactory');
const astTpl = require('../ast-tpl');
const status = require('../../lib/connection-status');
const { PRIMARY, REPLICA } = require('../../lib/connection-type');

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

    describe('_prepareServerCfg', () => {
        it('should pass through plain pool options unchanged', () => {
            const cfg = ds._prepareServerCfg(
                {
                    host: 'primary',
                    primary: { host: 'primary' },
                    replica: { host: 'replica', connectionLimit: 20, maxIdle: 15, idleTimeout: 20_000 }
                },
                'user'
            );

            assert.equal(cfg.replica.connectionLimit, 20);
            assert.equal(cfg.replica.maxIdle, 15);
            assert.equal(cfg.replica.idleTimeout, 20_000);
        });

        it('should always disable FOUND_ROWS flag', () => {
            const cfg = ds._prepareServerCfg({ primary: { host: 'primary' } }, 'user');

            assert.deepEqual(cfg.primary.flags, ['-FOUND_ROWS']);
        });

        it('should disable FOUND_ROWS flag in addition to custom flags', () => {
            const cfg = ds._prepareServerCfg(
                {
                    host: 'primary',
                    primary: { host: 'primary', flags: ['COMPRESS'] },
                    replica: { host: 'replica', dbCfg: { default: { flags: ['COMPRESS', '-FOUND_ROWS'] } } }
                },
                'user'
            );

            assert.deepEqual(cfg.primary.flags, ['COMPRESS', '-FOUND_ROWS']);
            assert.deepEqual(cfg.replica.flags, ['COMPRESS', '-FOUND_ROWS', '-FOUND_ROWS']);
        });

        it('should throw if CLIENT_FOUND_ROWS flag is enabled', () => {
            for (const flag of ['CLIENT_FOUND_ROWS', 'FOUND_ROWS']) {
                assert.throws(() => ds._prepareServerCfg({ primary: { host: 'primary', flags: [flag] } }, 'user'), {
                    name: 'ImplementationError',
                    message:
                        '"CLIENT_FOUND_ROWS" flag for host "primary" is not supported, affectedRows must only count changed rows'
                });
            }
            assert.throws(
                () =>
                    ds._prepareServerCfg(
                        {
                            primary: { host: 'primary' },
                            replica: { host: 'replica', dbCfg: { default: { flags: ['COMPRESS', ' found_rows '] } } }
                        },
                        'user'
                    ),
                { name: 'ImplementationError' }
            );
        });

        it('should throw if flags are not an array', () => {
            assert.throws(
                () => ds._prepareServerCfg({ primary: { host: 'primary', flags: 'COMPRESS,FOUND_ROWS' } }, 'user'),
                { name: 'ImplementationError', message: '"flags" config for host "primary" must be an array' }
            );
            assert.throws(
                () =>
                    ds._prepareServerCfg(
                        {
                            primary: { host: 'primary' },
                            replica: { host: 'replica', dbCfg: { default: { flags: 'COMPRESS' } } }
                        },
                        'user'
                    ),
                { name: 'ImplementationError' }
            );
        });

        it('should resolve dbCfg profile by database name', () => {
            const cfg = ds._prepareServerCfg(
                {
                    primary: { host: 'primary' },
                    replica: {
                        host: 'replica',
                        dbCfg: {
                            default: { connectionLimit: 20, maxIdle: 6, idleTimeout: 15_000 },
                            user: { maxIdle: 15 }
                        }
                    }
                },
                'user'
            );

            assert.equal(cfg.replica.connectionLimit, 20);
            assert.equal(cfg.replica.maxIdle, 15);
            assert.equal(cfg.replica.idleTimeout, 15_000);
        });

        it('should fall back to the "default" profile for databases without an override', () => {
            const cfg = ds._prepareServerCfg(
                {
                    primary: { host: 'primary' },
                    replica: {
                        host: 'replica',
                        dbCfg: {
                            default: { connectionLimit: 20, maxIdle: 6, idleTimeout: 15_000 },
                            user: { maxIdle: 15 }
                        }
                    }
                },
                'mobile'
            );

            assert.equal(cfg.replica.connectionLimit, 20);
            assert.equal(cfg.replica.maxIdle, 6);
            assert.equal(cfg.replica.idleTimeout, 15_000);
        });

        it('should throw if "dbCfg" has no "default" profile', () => {
            assert.throws(
                () =>
                    ds._prepareServerCfg(
                        {
                            primary: { host: 'primary' },
                            replica: { host: 'replica', dbCfg: { user: { maxIdle: 15 } } }
                        },
                        'mobile'
                    ),
                {
                    name: 'ImplementationError',
                    message: '"dbCfg" config for host "replica" must include a "default" profile'
                }
            );
        });

        it('should throw if a resolved profile has maxIdle greater than connectionLimit', () => {
            assert.throws(
                () =>
                    ds._prepareServerCfg(
                        {
                            primary: { host: 'primary' },
                            replica: {
                                host: 'replica',
                                dbCfg: {
                                    default: { connectionLimit: 20, maxIdle: 6 },
                                    user: { connectionLimit: 10, maxIdle: 15 }
                                }
                            }
                        },
                        'user'
                    ),
                {
                    name: 'ImplementationError',
                    message: 'Resolved maxIdle (15) exceeds connectionLimit (10) for host "replica", database "user"'
                }
            );
        });
    });
});
