'use strict';

const assert = require('node:assert/strict');
const { afterEach, beforeEach, describe, it, mock } = require('node:test');

const { FloraMysqlFactory, defaultCfg } = require('../FloraMysqlFactory');
const { PRIMARY, REPLICA } = require('../../lib/connection-type');

describe('context', () => {
    const testCfg = {
        ...defaultCfg,
        servers: {
            default: { primary: { host: 'mysql-rw.example.com' }, replica: { host: 'mysql-ro.example.com' } }
        }
    };
    const ds = FloraMysqlFactory.create(testCfg);
    const db = 'db';
    const ctx = ds.getContext({ db });

    describe('interface', () => {
        [
            'delete',
            'exec',
            'insert',
            'query',
            'queryCol',
            'queryOne',
            'queryRow',
            'quote',
            'quoteIdentifier',
            'raw',
            'update',
            'upsert',
            'transaction'
        ].forEach((method) => {
            it(`should export "${method}" method`, () => {
                assert.ok(typeof ctx[method] === 'function');
            });
        });
    });

    describe('#constructor', () => {
        it('should throw an error when database setting is missing', () => {
            assert.throws(() => ds.getContext({}), {
                name: 'ImplementationError',
                message: 'Context requires a db (database) property'
            });
        });

        it('should throw an error when database setting is not a string', () => {
            assert.throws(() => ds.getContext({ db: undefined }), {
                name: 'ImplementationError',
                message: 'Invalid value for db (database) property'
            });
        });

        it('should throw an error when database setting is an empty string', () => {
            assert.throws(() => ds.getContext({ db: ' ' }), {
                name: 'ImplementationError',
                message: 'Invalid value for db (database) property'
            });
        });

        it('should not modify the passed context object', () => {
            const options = { db, usePrimary: true };
            const context = ds.getContext(options);

            assert.deepEqual(options, { db, usePrimary: true });
            assert.deepEqual(context.ctx, { db, server: 'default' });
        });

        it('should not expose usePrimary', () => {
            const context = ds.getContext({ db, usePrimary: true });
            assert.equal(Object.hasOwn(context, 'usePrimary'), false);
        });
    });

    describe('#query', () => {
        beforeEach(() => mock.method(ds, '_query', async () => Promise.resolve({ results: [] })));
        afterEach(() => ds._query.mock.restore());

        it('should use a replica connection', async () => {
            const sql = 'SELECT 1 FROM dual';
            await ctx.query(sql);

            const [call] = ds._query.mock.calls;
            assert.deepEqual(call.arguments, [{ type: REPLICA, db, server: 'default' }, 'SELECT 1 FROM dual']);
        });

        it('should handle placeholders', async () => {
            await ctx.query('SELECT id FROM "t" WHERE col1 = ?', ['val1']);

            const [call] = ds._query.mock.calls;
            assert.deepEqual(call.arguments, [
                { type: REPLICA, db, server: 'default' },
                `SELECT id FROM "t" WHERE col1 = 'val1'`
            ]);
        });

        it('should handle named placeholders', async () => {
            await ctx.query('SELECT id FROM "t" WHERE col1 = :col1', { col1: 'val1' });

            const [call] = ds._query.mock.calls;
            assert.deepEqual(call.arguments, [
                { type: REPLICA, db, server: 'default' },
                `SELECT id FROM "t" WHERE col1 = 'val1'`
            ]);
        });
    });

    describe('read queries', () => {
        beforeEach(() =>
            mock.method(ds, '_query', async () => Promise.resolve({ results: [], fields: [{ name: 'id' }] }))
        );
        afterEach(() => ds._query.mock.restore());

        ['query', 'queryRow', 'queryOne', 'queryCol'].forEach((method) => {
            it(`#${method} should use a replica connection by default`, async () => {
                await ctx[method]('SELECT 1 FROM dual');

                const [call] = ds._query.mock.calls;
                assert.deepEqual(call.arguments, [{ type: REPLICA, db, server: 'default' }, 'SELECT 1 FROM dual']);
            });

            it(`#${method} should use a primary connection if usePrimary is true`, async () => {
                await ds.getContext({ db, usePrimary: true })[method]('SELECT 1 FROM dual');

                const [call] = ds._query.mock.calls;
                assert.deepEqual(call.arguments, [{ type: PRIMARY, db, server: 'default' }, 'SELECT 1 FROM dual']);
            });
        });

        it('should use a replica connection if usePrimary is false', async () => {
            await ds.getContext({ db, usePrimary: false }).query('SELECT 1 FROM dual');

            const [call] = ds._query.mock.calls;
            assert.deepEqual(call.arguments, [{ type: REPLICA, db, server: 'default' }, 'SELECT 1 FROM dual']);
        });

        it('should ignore changes to usePrimary after creation', async () => {
            const context = ds.getContext({ db });
            context.usePrimary = true;
            await context.query('SELECT 1 FROM dual');

            const [call] = ds._query.mock.calls;
            assert.deepEqual(call.arguments, [{ type: REPLICA, db, server: 'default' }, 'SELECT 1 FROM dual']);
        });
    });

    describe('#exec', () => {
        beforeEach(() => mock.method(ds, '_query', async () => Promise.resolve({ results: [] })));
        afterEach(() => ds._query.mock.restore());

        it('should use a primary connection', async () => {
            await ctx.exec('SELECT 1 FROM dual');

            const [call] = ds._query.mock.calls;
            assert.deepEqual(call.arguments, [{ type: PRIMARY, db, server: 'default' }, 'SELECT 1 FROM dual']);
        });

        it('should handle placeholders', async () => {
            await ctx.exec('SELECT id FROM "t" WHERE col1 = ?', ['val1']);

            const [call] = ds._query.mock.calls;
            assert.deepEqual(call.arguments, [
                { type: PRIMARY, db, server: 'default' },
                `SELECT id FROM "t" WHERE col1 = 'val1'`
            ]);
        });

        it('should handle named placeholders', async () => {
            await ctx.exec('SELECT id FROM "t" WHERE col1 = :col1', { col1: 'val1' });

            const [call] = ds._query.mock.calls;
            assert.deepEqual(call.arguments, [
                { type: PRIMARY, db, server: 'default' },
                `SELECT id FROM "t" WHERE col1 = 'val1'`
            ]);
        });
    });

    describe('#raw', () => {
        it('should pass through value', () => {
            const expr = ctx.raw('NOW()');

            assert.ok(typeof expr === 'object');
            assert.ok(typeof expr.toSqlString === 'function');
            assert.equal(expr.toSqlString(), 'NOW()');
        });
    });

    describe('#quote', () => {
        it('should quote values', () => {
            assert.equal(ctx.quote(`foo\\b'ar`), `'foo\\\\b\\'ar'`);
        });
    });

    describe('#quoteIdentifier', () => {
        it('should quote identifiers', () => {
            assert.equal(ctx.quoteIdentifier('table'), '`table`');
        });
    });

    describe('parameter placeholders', () => {
        beforeEach(() => mock.method(ds, '_query', async () => Promise.resolve({ results: [] })));
        afterEach(() => ds._query.mock.restore());

        [
            ['strings', 'val', 'SELECT "id" FROM "t" WHERE "col1" = ?', `SELECT "id" FROM "t" WHERE "col1" = 'val'`],
            ['numbers', 1337, 'SELECT "id" FROM "t" WHERE "col1" = ?', 'SELECT "id" FROM "t" WHERE "col1" = 1337'],
            ['booleans', true, 'SELECT "id" FROM "t" WHERE "col1" = ?', 'SELECT "id" FROM "t" WHERE "col1" = true'],
            [
                'dates',
                new Date(2019, 0, 1, 0, 0, 0, 0),
                'SELECT "id" FROM "t" WHERE "col1" = ?',
                `SELECT "id" FROM "t" WHERE "col1" = '2019-01-01 00:00:00.000'`
            ],
            [
                'arrays',
                [1, 3, 3, 7],
                'SELECT "id" FROM "t" WHERE "col1" IN (?)',
                `SELECT "id" FROM "t" WHERE "col1" IN (1, 3, 3, 7)`
            ],
            [
                'sqlstringifiable objects',
                ctx.raw('CURDATE()'),
                'SELECT "id" FROM "t" WHERE "col1" = ?',
                `SELECT "id" FROM "t" WHERE "col1" = CURDATE()`
            ],
            [
                'Buffers',
                Buffer.from('abc'),
                'SELECT "id" FROM "t" WHERE "col1" = ?',
                `SELECT "id" FROM "t" WHERE "col1" = X'616263'`
            ],
            [
                'BigInts',
                9007199254740993n,
                'SELECT "id" FROM "t" WHERE "col1" = ?',
                'SELECT "id" FROM "t" WHERE "col1" = 9007199254740993'
            ],
            ['null', null, 'SELECT "id" FROM "t" WHERE "col1" = ?', `SELECT "id" FROM "t" WHERE "col1" = NULL`]
        ].forEach(([type, value, query, sql]) => {
            it(`should support ${type}`, async () => {
                await ctx.exec(query, [value]);

                const [call] = ds._query.mock.calls;
                assert.equal(call.arguments[1], sql);
            });
        });

        [
            ['objects', {}, '"values" must not be an empty object'],
            ['arrays', [], '"values" must not be an empty array']
        ].forEach(([type, params, message]) => {
            it(`throw an error for empty ${type}`, async () => {
                await assert.rejects(
                    async () => await ctx.exec('SELECT "id" FROM "t" WHERE "col1" IN (:col1)', params),
                    {
                        name: 'ImplementationError',
                        message
                    }
                );
                assert.equal(ds._query.mock.callCount(), 0);
            });
        });

        ['foo', null].forEach((values) => {
            it(`throw an error for ${JSON.stringify(values)} as values`, async () => {
                await assert.rejects(async () => await ctx.exec('SELECT "id" FROM "t" WHERE "col1" = ?', values), {
                    name: 'ImplementationError',
                    message: '"values" must be an object or an array'
                });
                assert.equal(ds._query.mock.callCount(), 0);
            });
        });
    });

    describe('#insert', () => {
        beforeEach(() => mock.method(ctx, 'exec', async () => Promise.resolve({ insertId: 1, affectedRow: 1 })));
        afterEach(() => ctx.exec.mock.restore());

        it('should accept data as an object', async () => {
            await ctx.insert('t', { col1: 'val1', col2: 1, col3: ctx.raw('NOW()') });

            const [call] = ctx.exec.mock.calls;
            assert.deepEqual(call.arguments, ["INSERT INTO `t` (`col1`, `col2`, `col3`) VALUES ('val1', 1, NOW())"]);
        });

        it('should accept data as an array of objects', async () => {
            const date = new Date(2018, 10, 16, 15, 24);
            const dateStr = '2018-11-16 15:24:00.000';
            await ctx.insert('t', [
                { col1: 'val1', col2: 1, col3: date },
                { col1: 'val2', col2: 2, col3: date }
            ]);

            const [call] = ctx.exec.mock.calls;
            assert.deepEqual(call.arguments, [
                `INSERT INTO \`t\` (\`col1\`, \`col2\`, \`col3\`) VALUES ('val1', 1, '${dateStr}'), ('val2', 2, '${dateStr}')`
            ]);
        });

        it('should not interpret format specifiers in table name', async () => {
            await ctx.insert('t%s%%', { col1: 'val1' });

            const [call] = ctx.exec.mock.calls;
            assert.deepEqual(call.arguments, ["INSERT INTO `t%s%%` (`col1`) VALUES ('val1')"]);
        });

        it('should accept rows with columns in different order', async () => {
            await ctx.insert('t', [
                { col1: 'val1', col2: 1 },
                { col2: 2, col1: 'val2' }
            ]);

            const [call] = ctx.exec.mock.calls;
            assert.deepEqual(call.arguments, ["INSERT INTO `t` (`col1`, `col2`) VALUES ('val1', 1), ('val2', 2)"]);
        });

        Object.entries({
            'should reject with an error if data is not set': [undefined, 'data parameter is required'],
            'should reject with an error if data is an empty array': [[], 'data must not be an empty array'],
            'should reject rows with missing columns': [
                [{ col1: 1, col2: 2 }, { col1: 3 }],
                'Row 1 has different columns than row 0'
            ],
            'should reject rows with additional columns': [
                [{ col1: 1 }, { col1: 2 }, { col1: 3, col2: 4 }],
                'Row 2 has different columns than row 0'
            ],
            'should reject rows with different columns': [
                [
                    { col1: 1, col2: 2 },
                    { col1: 3, col3: 4 }
                ],
                'Row 1 has different columns than row 0'
            ],
            'should reject with an error if data neither an object nor an array': [
                'foo',
                'data is neither an object nor an array of objects'
            ],
            'should reject with an error if a row is not an object': [
                [{ col1: 1 }, null],
                'data is neither an object nor an array of objects'
            ],
            'should reject object values': [{ col1: { id: 1 } }, 'Unsupported value for column "col1"'],
            'should reject array values': [{ col1: [1, 2] }, 'Unsupported value for column "col1"'],
            'should reject object values in an array of objects': [
                [{ col1: 1 }, { col1: { id: 1 } }],
                'Unsupported value for column "col1"'
            ]
        }).forEach(([description, [data, message]]) =>
            it(description, async () => {
                await assert.rejects(async () => await ctx.insert('t', data), {
                    name: 'ImplementationError',
                    message
                });
                assert.equal(ctx.exec.mock.callCount(), 0);
            })
        );

        it('should accept Buffer and BigInt values', async () => {
            await ctx.insert('t', { col1: Buffer.from('abc'), col2: 9007199254740993n });

            const [call] = ctx.exec.mock.calls;
            assert.deepEqual(call.arguments, ["INSERT INTO `t` (`col1`, `col2`) VALUES (X'616263', 9007199254740993)"]);
        });
    });

    describe('#update', () => {
        beforeEach(() => mock.method(ctx, 'exec', async () => Promise.resolve({ insertId: 1, affectedRow: 1 })));
        afterEach(() => ctx.exec.mock.restore());

        it('should accept data as an object', async () => {
            await ctx.update('t', { col1: 'val1', col2: 1, col3: ctx.raw('NOW()') }, '1 = 1');

            const [call] = ctx.exec.mock.calls;
            assert.deepEqual(call.arguments, [
                `UPDATE \`t\` SET \`col1\` = 'val1', \`col2\` = 1, \`col3\` = NOW() WHERE 1 = 1`
            ]);
        });

        it('should accept Buffer and BigInt values in data and where clause', async () => {
            await ctx.update(
                't',
                { col1: Buffer.from('abc'), col2: 9007199254740993n },
                { col3: Buffer.from('def'), col4: 9007199254740995n }
            );

            const [call] = ctx.exec.mock.calls;
            assert.deepEqual(call.arguments, [
                "UPDATE `t` SET `col1` = X'616263', `col2` = 9007199254740993 WHERE `col3` = X'646566' AND `col4` = 9007199254740995"
            ]);
        });

        it('should accept where as an object', async () => {
            await ctx.update('t', { col1: 'val1' }, { col2: 1, col3: ctx.raw('CURDATE()') });

            const [call] = ctx.exec.mock.calls;
            assert.deepEqual(call.arguments, [
                `UPDATE \`t\` SET \`col1\` = 'val1' WHERE \`col2\` = 1 AND \`col3\` = CURDATE()`
            ]);
        });

        [{}, null].forEach((data) => {
            it(`should reject with an error if data is ${JSON.stringify(data)}`, async () => {
                await assert.rejects(async () => await ctx.update('t', data, ''), {
                    name: 'ImplementationError',
                    message: 'data is not set'
                });
                assert.equal(ctx.exec.mock.callCount(), 0);
            });
        });

        it('should reject with an error if where expression is not set', async () => {
            await assert.rejects(async () => await ctx.update('t', { col1: 'val1' }, ''), {
                name: 'ImplementationError',
                message: 'where expression is not set'
            });
            assert.equal(ctx.exec.mock.callCount(), 0);
        });

        it('should handle NULL values in where clause', async () => {
            await ctx.update('t', { col1: 'val1' }, { col2: null });

            const [call] = ctx.exec.mock.calls;
            assert.deepEqual(call.arguments, [`UPDATE \`t\` SET \`col1\` = 'val1' WHERE \`col2\` IS NULL`]);
        });

        it('should handle array values in where clause', async () => {
            await ctx.update('t', { col1: 'val1' }, { col2: [1, 'abc', null] });

            const [call] = ctx.exec.mock.calls;
            assert.deepEqual(call.arguments, [`UPDATE \`t\` SET \`col1\` = 'val1' WHERE \`col2\` IN (1, 'abc', NULL)`]);
        });

        Object.entries({
            'should reject empty arrays in where clause': [
                { col1: 'val1' },
                { col1: [] },
                'Empty arrays in WHERE clause are not supported'
            ],
            'should reject object values in data': [
                { col1: { col2: 1 } },
                { id: 1 },
                'Unsupported value for column "col1"'
            ],
            'should reject array values in data': [{ col1: [1, 2] }, { id: 1 }, 'Unsupported value for column "col1"'],
            'should reject object values in where clause': [
                { col1: 'val1' },
                { id: { id: 1 } },
                'Unsupported value for column "id"'
            ],
            'should reject an empty where object': [{ col1: 'val1' }, {}, 'where expression is not set']
        }).forEach(([description, [data, where, message]]) =>
            it(description, async () => {
                await assert.rejects(async () => ctx.update('t', data, where), {
                    name: 'ImplementationError',
                    message
                });
                assert.equal(ctx.exec.mock.callCount(), 0);
            })
        );
    });

    describe('#delete', () => {
        beforeEach(() => mock.method(ctx, 'exec', async () => Promise.resolve({ affectedRows: 1 })));
        afterEach(() => ctx.exec.mock.restore());

        it('should accept where as a string', async () => {
            await ctx.delete('t', '1 = 1');

            const [call] = ctx.exec.mock.calls;
            assert.deepEqual(call.arguments, [`DELETE FROM \`t\` WHERE 1 = 1`]);
        });

        it('should accept where as an object', async () => {
            await ctx.delete('t', { col1: 'val1', col2: 1, col3: ctx.raw('CURDATE()') });

            const [call] = ctx.exec.mock.calls;
            assert.deepEqual(call.arguments, [
                `DELETE FROM \`t\` WHERE \`col1\` = 'val1' AND \`col2\` = 1 AND \`col3\` = CURDATE()`
            ]);
        });

        it('should reject with an error if where expression is not set', async () => {
            await assert.rejects(async () => await ctx.delete('t', ''), {
                name: 'ImplementationError',
                message: 'where expression is not set'
            });
            assert.equal(ctx.exec.mock.callCount(), 0);
        });

        it('should handle NULL values in where clause', async () => {
            await ctx.delete('t', { col1: null });

            const [call] = ctx.exec.mock.calls;
            assert.deepEqual(call.arguments, [`DELETE FROM \`t\` WHERE \`col1\` IS NULL`]);
        });

        it('should handle array values in where clause', async () => {
            await ctx.delete('t', { col1: [1, 'abc', null] });

            const [call] = ctx.exec.mock.calls;
            assert.deepEqual(call.arguments, [`DELETE FROM \`t\` WHERE \`col1\` IN (1, 'abc', NULL)`]);
        });

        Object.entries({
            'should reject empty arrays in where clause': [
                { col1: [] },
                'Empty arrays in WHERE clause are not supported'
            ],
            'should reject an empty where object': [{}, 'where expression is not set'],
            'should reject null as where expression': [null, 'where expression is not set'],
            'should reject undefined values in where clause': [
                { id: undefined },
                'Undefined value for column "id" in WHERE clause'
            ],
            'should reject undefined values in where clause arrays': [
                { id: [1, undefined] },
                'Undefined value for column "id" in WHERE clause'
            ],
            'should reject object values in where clause': [{ id: { id: 1 } }, 'Unsupported value for column "id"'],
            'should reject object values in where clause arrays': [
                { id: [1, { id: 1 }] },
                'Unsupported value for column "id"'
            ]
        }).forEach(([description, [where, message]]) =>
            it(description, async () => {
                await assert.rejects(async () => ctx.delete('t', where), {
                    name: 'ImplementationError',
                    message
                });
                assert.equal(ctx.exec.mock.callCount(), 0);
            })
        );
    });

    describe('#upsert', () => {
        beforeEach(() => mock.method(ctx, 'exec', async () => Promise.resolve({ affectedRows: 1 })));
        afterEach(() => ctx.exec.mock.restore());

        it('should throw an Implementation error if update parameter is missing', async () => {
            await assert.rejects(() => ctx.upsert('t', { col1: 'val1', col2: 1, col3: ctx.raw('NOW()') }), {
                name: 'ImplementationError',
                message: 'Update parameter must be either an object or an array of strings'
            });
        });

        it('should throw an Implementation error if update array contains non-strings', async () => {
            await assert.rejects(() => ctx.upsert('t', { col1: 'val1' }, ['col1', 1]), {
                name: 'ImplementationError',
                message: 'Update parameter must be either an object or an array of strings'
            });
            assert.equal(ctx.exec.mock.callCount(), 0);
        });

        Object.entries({
            array: [],
            object: {}
        }).forEach(([label, update]) =>
            it(`should throw an Implementation error if update ${label} is empty`, async () => {
                await assert.rejects(() => ctx.upsert('t', { col1: 'val1' }, update), {
                    name: 'ImplementationError',
                    message: 'Update parameter must not be empty'
                });
                assert.equal(ctx.exec.mock.callCount(), 0);
            })
        );

        it('should reject object values in assignment list', async () => {
            await assert.rejects(() => ctx.upsert('t', { col1: 'val1' }, { col1: { col2: 1 } }), {
                name: 'ImplementationError',
                message: 'Unsupported value for column "col1"'
            });
            assert.equal(ctx.exec.mock.callCount(), 0);
        });

        it('should reject array values in assignment list', async () => {
            await assert.rejects(() => ctx.upsert('t', { col1: 'val1' }, { col1: [1, 2] }), {
                name: 'ImplementationError',
                message: 'Unsupported value for column "col1"'
            });
            assert.equal(ctx.exec.mock.callCount(), 0);
        });

        it('should accept Buffer and BigInt values in assignment list', async () => {
            await ctx.upsert('t', { id: 1 }, { col1: Buffer.from('abc'), col2: 9007199254740993n });

            const [call] = ctx.exec.mock.calls;
            assert.deepEqual(call.arguments, [
                "INSERT INTO `t` (`id`) VALUES (1) AS `new_values` ON DUPLICATE KEY UPDATE `col1` = X'616263', `col2` = 9007199254740993"
            ]);
        });

        it('should accept assignment list as an array of column names', async () => {
            await ctx.upsert('t', { col1: 'val1', col2: 1, col3: ctx.raw('NOW()') }, ['col1', 'col2']);

            const [call] = ctx.exec.mock.calls;
            assert.deepEqual(call.arguments, [
                `INSERT INTO \`t\` (\`col1\`, \`col2\`, \`col3\`) VALUES ('val1', 1, NOW()) AS \`new_values\` ON DUPLICATE KEY UPDATE \`col1\` = \`new_values\`.\`col1\`, \`col2\` = \`new_values\`.\`col2\``
            ]);
        });

        it('should accept assignment list as an object', async () => {
            await ctx.upsert('t', { col1: 'val1', col2: 1, col3: ctx.raw('NOW()') }, { col1: 'foo' });

            const [call] = ctx.exec.mock.calls;
            assert.deepEqual(call.arguments, [
                `INSERT INTO \`t\` (\`col1\`, \`col2\`, \`col3\`) VALUES ('val1', 1, NOW()) AS \`new_values\` ON DUPLICATE KEY UPDATE \`col1\` = 'foo'`
            ]);
        });

        it('must not use alias for raw values', async () => {
            await ctx.upsert('t', { id: 1, ts: '2000-01-01 00:00:00' }, { ts: ctx.raw('NOW()') });

            const [call] = ctx.exec.mock.calls;
            assert.deepEqual(call.arguments, [
                `INSERT INTO \`t\` (\`id\`, \`ts\`) VALUES (1, '2000-01-01 00:00:00') AS \`new_values\` ON DUPLICATE KEY UPDATE \`ts\` = NOW()`
            ]);
        });

        it('should support custom alias', async () => {
            await ctx.upsert('t', { id: 1, col1: 'val1' }, ['col1'], 'funkyAlias');

            const [call] = ctx.exec.mock.calls;
            assert.deepEqual(call.arguments, [
                `INSERT INTO \`t\` (\`id\`, \`col1\`) VALUES (1, 'val1') AS \`funkyAlias\` ON DUPLICATE KEY UPDATE \`col1\` = \`funkyAlias\`.\`col1\``
            ]);
        });
    });

    describe('#transaction', () => {
        it('should release the connection if starting the transaction fails', async (t) => {
            const beginError = new Error('START TRANSACTION failed');
            const connection = {
                query: t.mock.fn(async () => {
                    throw beginError;
                }),
                release: mock.fn()
            };
            t.mock.method(ds, '_getConnection', async () => connection);

            await assert.rejects(async () => await ctx.transaction(), beginError);
            assert.equal(connection.release.mock.callCount(), 1);
        });
    });
});
