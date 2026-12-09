'use strict';

const mysql = require('mysql2/promise');
const { Parser } = require('@florajs/sql-parser');
const astUtil = require('@florajs/sql-parser').util;
const { ImplementationError } = require('@florajs/errors');

const generateAST = require('./lib/sql-query-builder');
const checkAST = require('./lib/sql-query-checker');
const optimizeAST = require('./lib/sql-query-optimizer');
const status = require('./lib/connection-status');

const Context = require('./lib/context');
const { PRIMARY, REPLICA } = require('./lib/connection-type');

/**
 * Connection pools of a server for a single database.
 *
 * @typedef {Object} ConnectionPools
 * @property {import('mysql2/promise').Pool} primary - read-write endpoint
 * @property {import('mysql2/promise').Pool} replica - read-only endpoint (same pool as primary if no replica is configured)
 */

/**
 * Check if flora request attribute has column or alias equivalent in SQL query.
 *
 * @param {string} attribute
 * @param {(Array.<string>|Array.<Object>)} columns
 * @returns boolean
 * @private
 */
function hasSqlEquivalent(attribute, columns) {
    return columns.some((column) => column.expr.column === attribute || column.as === attribute);
}

/**
 * Check if each attribute has a SQL counterpart.
 *
 * @param {Array.<string>} attributes
 * @param {Array.<string>} columns
 * @private
 */
function checkSqlEquivalents(attributes, columns) {
    attributes.forEach((attribute) => {
        if (!hasSqlEquivalent(attribute, columns)) {
            throw new ImplementationError('Attribute "' + attribute + '" is not provided by SQL query');
        }
    });
}

/**
 * Initialize pool connection (proper error handling
 * is quite impossible in during pool connection event)
 *
 * @param {import('mysql2/promise').PoolConnection} connection
 * @param {Array.<string|Array.<string>|Function>} initConfigs
 * @returns {Promise}
 */
function initConnection(connection, initConfigs) {
    const initQueries = initConfigs.map((initCfg) => {
        if (typeof initCfg === 'string') {
            return connection.query(initCfg);
        }

        if (Array.isArray(initCfg)) {
            return initCfg.every((item) => typeof item === 'string')
                ? Promise.all(initCfg.map((sql) => connection.query(sql)))
                : Promise.reject(new Error('All items must be of type string'));
        }

        if (typeof initCfg === 'function') {
            return initCfg(connection);
        }

        return Promise.reject(new Error('onConnect can either be a string, an array of strings or a function'));
    });

    return Promise.all(initQueries);
}

/**
 * Resolve a host config that specifies per-database pool settings via "dbCfg" instead of
 * flat connectionLimit/maxIdle/idleTimeout values.
 *
 * "dbCfg" is an object with mandatory "default" settings and optional per-database settings
 * that are merged on top of it, e.g.:
 *   dbCfg: {
 *       default: { connectionLimit: 6, maxIdle: 2, idleTimeout: 10_000 },
 *       hot_db:  { connectionLimit: 20, maxIdle: 15, idleTimeout: 30_000 },
 *   }
 *
 * @param {Object} hostCfg
 * @param {string} database
 * @returns {Object}
 * @private
 */
function resolveHostCfg(hostCfg, database) {
    if (!Object.hasOwn(hostCfg, 'dbCfg')) return hostCfg;

    const { dbCfg, ...rest } = hostCfg;
    if (!Object.hasOwn(dbCfg, 'default')) {
        throw new ImplementationError(`"dbCfg" config for host "${hostCfg.host}" must include "default" settings`);
    }

    const resolved = { ...rest, ...dbCfg.default, ...(dbCfg[database] || {}) };

    if (
        Object.hasOwn(resolved, 'maxIdle') &&
        Object.hasOwn(resolved, 'connectionLimit') &&
        resolved.maxIdle > resolved.connectionLimit
    ) {
        throw new ImplementationError(
            `Resolved maxIdle (${resolved.maxIdle}) exceeds connectionLimit (${resolved.connectionLimit}) for host "${hostCfg.host}", database "${database}"`
        );
    }

    return resolved;
}

/**
 * Check the "flags" option of a pool config: it must be an array and must not enable FOUND_ROWS.
 *
 * @param {Object} poolCfg
 * @param {string} host - for error messages
 * @private
 */
function checkFlags(poolCfg, host) {
    if (!Object.hasOwn(poolCfg, 'flags')) return;

    if (!Array.isArray(poolCfg.flags)) {
        throw new ImplementationError(`"flags" config for host "${host}" must be an array`);
    }
    // mysql2 calls the flag FOUND_ROWS, MySQL CLIENT_FOUND_ROWS: reject both spellings
    const foundRows = poolCfg.flags.find((flag) =>
        ['FOUND_ROWS', 'CLIENT_FOUND_ROWS'].includes(String(flag).trim().toUpperCase())
    );
    if (foundRows !== undefined) {
        throw new ImplementationError(
            `Flag "${foundRows}" for host "${host}" is not supported: CLIENT_FOUND_ROWS is always disabled, affectedRows must only count changed rows`
        );
    }
}

/**
 * Build the pool config for a single host from the server-wide base config and the host config.
 *
 * @param {Object} baseCfg
 * @param {Object} hostCfg
 * @param {string} database
 * @returns {Object}
 * @private
 */
function buildPoolCfg(baseCfg, hostCfg, database) {
    const poolCfg = { ...baseCfg, ...resolveHostCfg(hostCfg, database) };
    checkFlags(poolCfg, hostCfg.host);

    // Always disable FOUND_ROWS, so affectedRows only counts actually changed rows
    return { ...poolCfg, flags: [...(poolCfg.flags ?? []), '-FOUND_ROWS'] };
}

function astify(dsConfig, attributes) {
    if (typeof dsConfig.database !== 'string') {
        throw new ImplementationError('Database must be specified');
    }

    if (!dsConfig.database.trim().length) {
        throw new ImplementationError('Database must not be empty');
    }

    if (dsConfig.query?.trim().length > 0) {
        let ast;

        try {
            // add query to exception
            ast = new Parser().parse(dsConfig.query);
        } catch (e) {
            if (e.location) {
                e.message += ' Error at SQL-line ' + e.location.start.line + ' (col ' + e.location.start.column + ')';
            }
            e.query = dsConfig.query;
            throw e;
        }

        checkAST(ast); // check if columns are unique and fully qualified
        checkSqlEquivalents(attributes, ast.columns);

        return ast;
    }

    if (dsConfig.table?.trim().length > 0) {
        return {
            type: 'select',
            options: null,
            distinct: null,
            columns: Array.isArray(attributes)
                ? attributes.map((attribute) => ({
                      expr: { type: 'column_ref', table: dsConfig.table, column: attribute },
                      as: null
                  }))
                : '',
            from: [{ db: null, table: dsConfig.table, as: null }],
            where: null,
            groupby: null,
            having: null,
            orderby: null,
            limit: null,
            with: null
        };
    }

    throw new ImplementationError('Option "query" or "table" must be specified');
}

class DataSource {
    /**
     * @constructor
     * @param {Api} api
     * @param {Object} config
     */
    constructor(api, config) {
        this._log = api.log.child({ component: 'datasource-mysql' });
        this._config = config;
        /** @type {{ [server: string]: { [database: string]: ConnectionPools } }} */
        this._pools = {};
        /** mysql2 core connections on which the init queries have been executed */
        this._initializedConnections = new WeakSet();
        this._status = config._status;

        if (this._status) this._status.onStatus(() => this._status.set('pools', status(this._pools)));
    }

    /**
     * Add property queryAst to DataSource config.
     *
     * @param {Object} dsConfig DataSource config object
     * @param {Array.<string>=} attributes List of resource config attributes mapped to DataSource.
     */
    prepare(dsConfig, attributes) {
        const ast = astify(dsConfig, attributes);

        if (dsConfig.searchable) {
            dsConfig.searchable = dsConfig.searchable.split(',');
            dsConfig.searchable.forEach((attr) => {
                if (ast.columns.find((col) => col.expr.column === attr || col.as === attr)) return;
                throw new ImplementationError(`Attribute "${attr}" is not available in AST`);
            });
        }

        dsConfig.queryAstRaw = ast;
        dsConfig.usePrimary = dsConfig.usePrimary === 'true';
    }

    /**
     * Create SQL statement from flora request and run query against database.
     *
     * @param {Object}      request
     * @param {string}      request.server
     * @param {string}      request.database
     * @param {number}      request.page
     * @param {boolean=}    request.usePrimary
     * @param {Object=}     request.queryAst
     * @param {Array}       request.attributes
     * @param {Object=}     request._explain
     * @param {Object=}     request._status
     * @returns {Promise}
     */
    async process(request) {
        const { server = 'default', database, usePrimary = false, _explain = {} } = request;
        let sql;

        if (!Object.hasOwn(request, 'queryAst')) this.buildSqlAst(request);

        const isLimitPer = Object.hasOwn(request, 'limitPer') && request.limitPer !== null;
        request.queryAst = optimizeAST(request.queryAst, request.attributes, isLimitPer);
        sql = astUtil.astToSQL(request.queryAst);
        _explain.sql = sql;

        if (request.page) sql += '; SELECT FOUND_ROWS() AS totalCount';
        if (request._status) request._status.set({ server, database, sql });

        try {
            const { results } = await this._query(
                { type: usePrimary ? PRIMARY : REPLICA, server, db: database },
                sql,
                _explain
            );

            if (!request.page) return { data: results, totalCount: null };
            return { data: results[0], totalCount: parseInt(results[1][0].totalCount, 10) };
        } catch (err) {
            this._log.info(err);
            throw err;
        }
    }

    /**
     * @returns {Promise}
     */
    close() {
        // without a configured replica, the primary pool is also registered as replica pool: end it only once
        const connectionPools = new Set();

        for (const [server, dbs] of Object.entries(this._pools)) {
            for (const [database, pools] of Object.entries(dbs)) {
                for (const [type, pool] of Object.entries(pools)) {
                    if (connectionPools.has(pool)) continue;
                    this._log.debug('closing MySQL %s pool "%s" at "%s"', type, database, server);
                    connectionPools.add(pool);
                }
            }
        }

        return Promise.all([...connectionPools].map((pool) => pool.end()));
    }

    getContext(ctx) {
        return new Context(this, ctx);
    }

    /**
     * @param {Object} request
     */
    buildSqlAst(request) {
        request.queryAst = structuredClone(request.queryAstRaw);
        request.queryAst = generateAST(request);

        checkSqlEquivalents(request.attributes, request.queryAst.columns);

        if (request.page) {
            if (!Array.isArray(request.queryAst.options)) request.queryAst.options = [];
            request.queryAst.options.push('SQL_CALC_FOUND_ROWS');
        }
    }

    /**
     * Build pool configs for the primary (read-write) and the optional replica (read-only) endpoint.
     *
     * @param {Object} serverCfg
     * @param {string} database
     * @return {{ primary: Object, replica?: Object }}
     * @private
     */
    _prepareServerCfg(serverCfg, database) {
        if (!Object.hasOwn(serverCfg, PRIMARY)) {
            throw new ImplementationError(`Server config must contain a "${PRIMARY}" host config`);
        }

        const baseCfg = {
            port: serverCfg.port || 3306,
            user: serverCfg.user || this._config.user,
            password: serverCfg.password || this._config.password,
            charset: serverCfg.charset || this._config.charset,
            database,
            connectTimeout: serverCfg.connectTimeout || this._config.connectTimeout || 3000,
            connectionLimit: serverCfg.poolSize || this._config.poolSize || 10,
            dateStrings: true, // force date types to be returned as strings
            decimalNumbers: true, // convert DECIMALs to numbers
            jsonStrings: true, // do not parse JSON
            multipleStatements: true, // pagination queries,
            enableKeepAlive: true,
            gracefulEnd: true
        };

        return Object.fromEntries(
            [PRIMARY, REPLICA]
                .filter((type) => Object.hasOwn(serverCfg, type))
                .map((type) => {
                    const hostCfg = serverCfg[type];
                    if (hostCfg === null || typeof hostCfg !== 'object' || Array.isArray(hostCfg)) {
                        throw new ImplementationError(`Server option "${type}" must be a single host config object`);
                    }

                    return [type, buildPoolCfg(baseCfg, hostCfg, database)];
                })
        );
    }

    /**
     * Get (or lazily create) the connection pools for a server and database.
     *
     * @param {string} server
     * @param {string} database
     * @returns {ConnectionPools}
     * @private
     */
    _getConnectionPools(server, database) {
        if (this._pools[server]?.[database]) {
            return this._pools[server][database];
        }

        if (!Object.hasOwn(this._config.servers ?? {}, server)) {
            throw new ImplementationError(`Server "${server}" is not configured`);
        }

        this._log.trace('creating MySQL pools for "%s" at "%s"', database, server);

        const poolCfgs = this._prepareServerCfg(this._config.servers[server], database);
        const pools = Object.fromEntries(
            Object.entries(poolCfgs).map(([type, poolCfg]) => [type, mysql.createPool(poolCfg)])
        );
        // without a configured replica, read queries are executed on the primary
        pools[REPLICA] ??= pools[PRIMARY];

        this._pools[server] ??= {};
        this._pools[server][database] = pools;
        return pools;
    }

    /**
     * Low-level query function. Subsequent calls may
     * use different connections from connection pool.
     *
     * @param {Object}      ctx
     * @param {string}      ctx.type
     * @param {string=}     ctx.server
     * @param {string}      ctx.db
     * @param {string}      sql
     * @param {Object=}     explain
     * @returns {Promise}
     * @private
     */
    async _query(ctx, sql, explain = {}) {
        /** @type {import('mysql2/promise').PoolConnection} */
        const connection = await this._getConnection(ctx);
        const { host } = connection.config;
        explain.host = host;
        this._status?.increment('dataSourceQueries');
        this._log.trace({ host, sql }, 'executing query');
        try {
            const [results, fields] = await connection.query({ sql });
            return { results, fields };
        } finally {
            connection.release();
        }
    }

    /**
     * @param {Object}  ctx
     * @param {string}  ctx.type
     * @param {string}  ctx.server
     * @param {string}  ctx.db
     * @returns {Promise}
     * @private
     */
    async _getConnection({ type, server, db }) {
        const pools = this._getConnectionPools(server, db);
        const pool = Object.hasOwn(pools, type) ? pools[type] : undefined;
        if (!pool) {
            throw new ImplementationError(`Unknown connection type "${type}"`);
        }

        /** @type {import('mysql2/promise').PoolConnection} */
        const poolConnection = await pool.getConnection();

        if (!this._initializedConnections.has(poolConnection.connection)) {
            await this._initializeConnection(poolConnection, server);
        }
        return poolConnection;
    }

    /**
     * Execute the init queries ("onConnect") on a new connection. The pool reuses connections,
     * so this happens only once per connection.
     *
     * @param {import('mysql2/promise').PoolConnection} poolConnection
     * @param {string} server
     * @returns {Promise}
     * @private
     */
    async _initializeConnection(poolConnection, server) {
        const config = this._config;
        const init = [Object.hasOwn(config, 'onConnect') ? config.onConnect : "SET SESSION sql_mode = 'ANSI'"];
        if (Object.hasOwn(config, server) && Object.hasOwn(config[server], 'onConnect')) {
            init.push(config[server].onConnect);
        }

        this._log.trace('initialize connection');
        try {
            await initConnection(poolConnection, init);
        } catch (err) {
            // the session may be partially initialized: discard the connection instead of returning it to the pool
            poolConnection.destroy();
            throw err;
        }

        this._initializedConnections.add(poolConnection.connection);
        this._status?.increment('dataSourceConnects');
    }
}

module.exports = DataSource;
