'use strict';

const assert = require('node:assert/strict');
const { before, after, describe, it } = require('node:test');
const mysql = require('mysql2/promise');

const { FloraMysqlFactory } = require('../FloraMysqlFactory');

/**
 * Primary and replica are two independent, read-write and read-only MySQL servers (see compose.yml).
 * The "source" column of the test table names the server, so each result shows which one answered.
 */
describe('primary/replica routing', () => {
    const DATABASE = process.env.MYSQL_DATABASE || 'flora_mysql_testdb';
    const TABLE = 'flora_primary_replica';

    const PRIMARY_SERVER = { host: process.env.MYSQL_HOST || 'localhost', port: process.env.MYSQL_PORT || 3306 };
    const REPLICA_SERVER = {
        host: process.env.MYSQL_REPLICA_HOST || process.env.MYSQL_HOST || 'localhost',
        port: process.env.MYSQL_REPLICA_PORT || 3307
    };

    const ds = FloraMysqlFactory.create({
        servers: {
            // reads on the replica, writes on the primary
            default: { user: 'root', password: '', primary: PRIMARY_SERVER, replica: REPLICA_SERVER },
            // without replica: reads and writes on the primary
            primaryOnly: { user: 'root', password: '', primary: PRIMARY_SERVER }
        }
    });

    /**
     * Run queries directly on a MySQL server (bypassing the data source), so the test setup
     * does not depend on the routing under test.
     *
     * @param {{ host: string, port: number }} server
     * @param {Array.<string>} queries
     */
    async function runOn({ host, port }, queries) {
        const connection = await mysql.createConnection({ host, port, user: 'root', database: DATABASE });
        try {
            for (const sql of queries) await connection.query(sql);
        } finally {
            await connection.end();
        }
    }

    const CREATE_TABLE = [
        `DROP TABLE IF EXISTS ${TABLE}`,
        `CREATE TABLE ${TABLE} (id INT PRIMARY KEY, source VARCHAR(10) NOT NULL)`
    ];

    before(async () => {
        await runOn(PRIMARY_SERVER, [...CREATE_TABLE, `INSERT INTO ${TABLE} (id, source) VALUES (1, 'primary')`]);
        await runOn(REPLICA_SERVER, [
            'SET GLOBAL super_read_only = OFF',
            ...CREATE_TABLE,
            `INSERT INTO ${TABLE} (id, source) VALUES (1, 'replica')`,
            'SET GLOBAL super_read_only = ON'
        ]);
    });

    after(async () => {
        await ds.close();
        await runOn(PRIMARY_SERVER, [`DROP TABLE ${TABLE}`]);
        await runOn(REPLICA_SERVER, ['SET GLOBAL super_read_only = OFF', `DROP TABLE ${TABLE}`]);
    });

    it('should run on a read-only replica (test setup)', async () => {
        await assert.rejects(runOn(REPLICA_SERVER, [`INSERT INTO ${TABLE} (id, source) VALUES (2, 'x')`]), {
            code: 'ER_OPTION_PREVENTS_STATEMENT'
        });
    });

    describe('context', () => {
        const ctx = ds.getContext({ db: DATABASE });
        const selectSource = `SELECT source FROM ${TABLE} WHERE id = 1`;

        it('should execute read queries on the replica', async () => {
            assert.equal(await ctx.queryOne(selectSource), 'replica');
        });

        it('should execute read queries on the primary if usePrimary is set', async () => {
            const primaryCtx = ds.getContext({ db: DATABASE, usePrimary: true });

            assert.equal(await primaryCtx.queryOne(selectSource), 'primary');
        });

        it('should execute read queries on the primary if no replica is configured', async () => {
            const primaryOnlyCtx = ds.getContext({ db: DATABASE, server: 'primaryOnly' });

            assert.equal(await primaryOnlyCtx.queryOne(selectSource), 'primary');
        });

        it('should execute write queries on the primary', async () => {
            await ctx.insert(TABLE, { id: 2, source: 'written' });

            try {
                const primaryCtx = ds.getContext({ db: DATABASE, usePrimary: true });
                const selectWritten = `SELECT source FROM ${TABLE} WHERE id = 2`;
                assert.equal(await primaryCtx.queryOne(selectWritten), 'written');
                assert.equal(await ctx.queryOne(selectWritten), null, 'row must not exist on the replica');
            } finally {
                await ctx.delete(TABLE, { id: 2 });
            }
        });

        it('should execute transactions on the primary', async () => {
            await ctx.transaction(async (trx) => {
                await trx.insert(TABLE, { id: 3, source: 'trx' });
                assert.equal(await trx.queryOne(`SELECT source FROM ${TABLE} WHERE id = 3`), 'trx');
                await trx.delete(TABLE, { id: 3 });
            });
        });
    });

    describe('flora requests', () => {
        const createRequest = (options = {}) => {
            const request = { database: DATABASE, table: TABLE, ...options };
            ds.prepare(request, ['id', 'source']);
            return { ...request, attributes: ['id', 'source'] };
        };

        it('should execute queries on the replica', async () => {
            const { data } = await ds.process(createRequest());

            assert.deepEqual(data, [{ id: 1, source: 'replica' }]);
        });

        it('should execute queries on the primary if usePrimary is set', async () => {
            const { data } = await ds.process(createRequest({ usePrimary: 'true' }));

            assert.deepEqual(data, [{ id: 1, source: 'primary' }]);
        });
    });
});
