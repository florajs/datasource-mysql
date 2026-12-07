'use strict';

const assert = require('node:assert/strict');
const { before, after, afterEach, describe, it, mock } = require('node:test');

const astTpl = require('../ast-tpl');
const { FloraMysqlFactory } = require('../FloraMysqlFactory');
const ciCfg = require('./ci-config');

describe('flora request processing', () => {
    const ds = FloraMysqlFactory.create(ciCfg);
    const database = process.env.MYSQL_DATABASE || 'flora_mysql_testdb';
    const ctx = ds.getContext({ db: database });
    const table = 'flora_request_processing';

    before(async () => {
        await ctx.exec(
            `CREATE TABLE ${table} (
               id INT PRIMARY KEY,
               col1 VARCHAR(10) DEFAULT NULL,
               dataCol JSON DEFAULT NULL
            )`
        );
    });
    after(() => ds.close());
    afterEach(async () => {
        const db = ds.getContext({ db: database });
        await db.exec(`TRUNCATE ${db.quoteIdentifier(table)}`);
    });

    it('should handle flora requests', async () => {
        await ctx.insert(table, [
            { id: 1, col1: 'foo' },
            { id: 2, col1: 'bar' }
        ]);
        const result = await ds.process({
            attributes: ['id', 'col1'],
            queryAstRaw: astTpl,
            database
        });

        assert.ok(Object.hasOwn(result, 'totalCount'));
        assert.equal(result.totalCount, null);
        assert.ok(Object.hasOwn(result, 'data'));
        assert.ok(Array.isArray(result.data));

        assert.deepEqual(result.data, [
            { id: 1, col1: 'foo' },
            { id: 2, col1: 'bar' }
        ]);
    });

    describe('filters', () => {
        [
            ['single AND filter', [[{ attribute: 'col1', operator: 'equal', value: 'foo' }]], [{ id: 1, col1: 'foo' }]],
            [
                'multiple AND filters',
                [
                    [
                        { attribute: 'id', operator: 'between', value: [1, 2] },
                        { attribute: 'col1', operator: 'equal', value: 'foo' }
                    ]
                ],
                [{ id: 1, col1: 'foo' }]
            ],
            [
                'OR filters',
                [
                    [{ attribute: 'id', operator: 'equal', value: 1 }],
                    [{ attribute: 'col1', operator: 'like', value: 'foo' }]
                ],
                [
                    { id: 1, col1: 'foo' },
                    { id: 3, col1: 'foobar' }
                ]
            ]
        ].forEach(([description, filter, expectedResult]) =>
            it(`should handle single-attribute filters (${description})`, async () => {
                await ctx.insert(table, [
                    { id: 1, col1: 'foo' },
                    { id: 2, col1: 'bar' },
                    { id: 3, col1: 'foobar' }
                ]);
                const result = await ds.process({
                    attributes: ['id', 'col1'],
                    queryAstRaw: astTpl,
                    filter,
                    database
                });

                assert.ok(Object.hasOwn(result, 'data'));
                assert.ok(Array.isArray(result.data));

                assert.deepEqual(result.data, expectedResult);
            })
        );

        it('should handle multi-attribute filters', async () => {
            const mappingTbl = 'mapping_tbl';
            const trx = await ctx.transaction();
            await trx.exec(`CREATE TABLE ${mappingTbl} (
                tbl_a_id INT NOT NULL,
                tbl_b_id INT NOT NULL,
                PRIMARY KEY (tbl_a_id, tbl_b_id)
            )`);
            await ctx.insert(mappingTbl, [
                { tbl_a_id: 1, tbl_b_id: 1 },
                { tbl_a_id: 2, tbl_b_id: 2 },
                { tbl_a_id: 3, tbl_b_id: 3 }
            ]);
            const result = await ds.process({
                attributes: ['tbl_a_id', 'tbl_b_id'],
                queryAstRaw: {
                    type: 'select',
                    options: null,
                    distinct: null,
                    columns: [
                        { expr: { type: 'column_ref', table: mappingTbl, column: 'tbl_a_id' }, as: null },
                        { expr: { type: 'column_ref', table: mappingTbl, column: 'tbl_b_id' }, as: null }
                    ],
                    from: [{ db: null, table: mappingTbl, as: null }],
                    where: null,
                    groupby: null,
                    having: null,
                    orderby: null,
                    limit: null,
                    with: null
                },
                filter: [
                    [
                        {
                            attribute: ['tbl_a_id', 'tbl_b_id'],
                            operator: 'equal',
                            value: [
                                [1, 1],
                                [3, 3]
                            ]
                        }
                    ]
                ],
                database
            });

            assert.ok(Object.hasOwn(result, 'data'));
            assert.ok(Array.isArray(result.data));

            assert.deepEqual(result.data, [
                { tbl_a_id: 1, tbl_b_id: 1 },
                { tbl_a_id: 3, tbl_b_id: 3 }
            ]);

            await trx.rollback();
        });
    });

    describe('pagination', () => {
        const orderByRegex = /\border\s+by\b/gi;

        it('should query available results if "page" attribute is set in request', async () => {
            await ctx.insert(table, [
                { id: 1, col1: 'foo' },
                { id: 2, col1: 'bar' }
            ]);
            const result = await ds.process({
                database,
                attributes: ['id', 'col1'],
                queryAstRaw: astTpl,
                order: [{ attribute: 'col1', direction: 'DESC' }],
                limit: 1,
                page: 2
            });

            assert.ok(Object.hasOwn(result, 'totalCount'));
            assert.equal(result.totalCount, 2);
            assert.deepEqual(result.data, [{ id: 2, col1: 'bar' }]);
        });

        it('should count only rows matching the filter', async () => {
            await ctx.insert(table, [
                { id: 1, col1: 'foo' },
                { id: 2, col1: 'bar' },
                { id: 3, col1: 'foobar' }
            ]);
            const result = await ds.process({
                database,
                attributes: ['id', 'col1'],
                queryAstRaw: astTpl,
                filter: [[{ attribute: 'col1', operator: 'like', value: 'foo' }]],
                limit: 1,
                page: 1
            });

            assert.equal(result.totalCount, 2);
            assert.equal(result.data.length, 1);
        });

        it('should not use SQL_CALC_FOUND_ROWS/FOUND_ROWS()', async () => {
            const _explain = {};
            await ds.process({ database, attributes: ['col1'], queryAstRaw: astTpl, limit: 1, page: 2, _explain });

            assert.doesNotMatch(_explain.sql, /SQL_CALC_FOUND_ROWS/i);
            assert.doesNotMatch(_explain.totalCountSql, /FOUND_ROWS/i);
            assert.match(_explain.totalCountSql, /^SELECT COUNT\(\*\) AS "totalCount" FROM \(/);
        });

        it('should remove ORDER BY clause from count sub-query', async () => {
            const querySpy = mock.method(ds, '_query');
            const _explain = {};

            await ds.process({
                database,
                attributes: ['col1'],
                queryAstRaw: astTpl,
                order: [{ attribute: 'col1', direction: 'DESC' }],
                limit: 1,
                page: 2,
                _explain
            });

            assert.doesNotMatch(_explain.totalCountSql, orderByRegex, 'count query should not contain ORDER BY clause');
            assert.equal(querySpy.mock.callCount(), 1);
            const [, sql] = querySpy.mock.calls[0].arguments;
            assert.equal((sql.match(orderByRegex) || []).length, 1);

            querySpy.mock.restore();
        });
    });

    it('should respect useMaster flag', async () => {
        const floraRequest = {
            database,
            useMaster: true,
            attributes: ['col1'],
            queryAstRaw: astTpl,
            limit: 1,
            page: 2
        };

        mock.method(ds, '_query');
        await ds.process(floraRequest);

        const [call] = ds._query.mock.calls;
        const [ctx] = call.arguments;
        assert.ok(Object.hasOwn(ctx, 'type'));
        assert.equal(ctx.type, 'MASTER');

        ds._query.mock.restore();
    });

    it('should use modified query AST', async () => {
        mock.method(ds, '_query');
        const floraRequest = {
            database,
            attributes: ['col1'],
            queryAstRaw: astTpl
        };

        ds.buildSqlAst(floraRequest);

        // simulate modifying AST manually in pre-execute extension
        floraRequest.queryAst.where = {
            type: 'binary_expr',
            operator: '<',
            left: { type: 'column_ref', table, column: 'id' },
            right: { type: 'number', value: 0 }
        };

        await ds.process(floraRequest);

        const [call] = ds._query.mock.calls;
        const [, sql] = call.arguments;

        assert.equal(sql, `SELECT "${table}"."col1" FROM "${table}" WHERE "${table}"."id" < 0`);

        ds._query.mock.restore();
    });

    it('should not handle stored JSON', async () => {
        await ctx.insert(table, [{ id: 1, dataCol: '["foo","bar"]' }]);
        const result = await ds.process({
            attributes: ['id', 'dataCol'],
            queryAstRaw: astTpl,
            database
        });

        assert.deepEqual(
            result.data,
            [
                {
                    id: 1,
                    dataCol: '["foo", "bar"]'
                }
            ],
            'Casting is handled centrally in Flora'
        );
    });
});
