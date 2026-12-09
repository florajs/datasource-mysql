'use strict';

const SqlEscaper = require('sql-escaper');
const Transaction = require('./transaction');
const { insertStmt, updateStmt, deleteStmt, upsertStmt, bindParams, getRow, getColumn, getField } = require('./util');
const { ImplementationError } = require('@florajs/errors');
const { PRIMARY, queryType } = require('./connection-type');

class Context {
    /** connection type for queries, exec and transactions always use the primary */
    #queryType;

    /**
     * @param {Object}      ds          - Instance of Flora MySQL data source
     * @param {Object}      ctx
     * @param {string}      ctx.db
     * @param {string=}     ctx.server
     * @param {boolean=}    ctx.usePrimary
     */
    constructor(ds, { usePrimary, ...ctx } = {}) {
        if (!Object.hasOwn(ctx, 'db')) {
            throw new ImplementationError('Context requires a db (database) property');
        }

        if (typeof ctx.db !== 'string' || ctx.db.trim().length === 0) {
            throw new ImplementationError('Invalid value for db (database) property');
        }

        /** @type {import('../index.js')} */
        this.ds = ds;
        ctx.server ||= 'default';
        this.ctx = ctx;
        this.#queryType = queryType(usePrimary);
    }

    /**
     * @param {string} table
     * @param {Object|Array.<Object>} data
     * @return {Promise}
     */
    async insert(table, data) {
        const sql = insertStmt(table, data);
        const { insertId, affectedRows } = await this.exec(sql);
        return { insertId, affectedRows };
    }

    /**
     * @param {string}          table
     * @param {Object}          data
     * @param {Object|string}   where
     * @return {Promise}
     */
    async update(table, data, where) {
        const sql = updateStmt(table, data, where);
        const { affectedRows } = await this.exec(sql);
        return { affectedRows };
    }

    /**
     * @param {string} table
     * @param {string|Object} where
     * @return {Promise}
     */
    async delete(table, where) {
        const sql = deleteStmt(table, where);
        const { affectedRows } = await this.exec(sql);
        return { affectedRows };
    }

    /**
     * @param {string}                  table
     * @param {Object|Array.<Object>}   data
     * @param {Array.<string>|Object}   update
     * @param {?string}                 [alias=new]
     * @return {Promise}
     */
    async upsert(table, data, update, alias = 'new_values') {
        const sql = upsertStmt(table, data, update, alias);
        const { affectedRows } = await this.exec(sql);
        return { affectedRows };
    }

    raw(val) {
        return SqlEscaper.raw(val);
    }

    quote(val) {
        return SqlEscaper.escape(val);
    }

    quoteIdentifier(identifier) {
        return SqlEscaper.escapeId(identifier);
    }

    /**
     * @param {string}          sql
     * @param {(Object|Array)=} values
     * @return {Promise}
     */
    async query(sql, values) {
        if (typeof values !== 'undefined') sql = bindParams(sql, values);
        const { results } = await this.ds._query({ ...this.ctx, type: this.#queryType }, sql);
        return results;
    }

    /**
     * @param {string}                  sql
     * @param {(Object|Array)=}         values
     * @return {Promise.<Object|null>}
     */
    async queryRow(sql, values) {
        if (typeof values !== 'undefined') sql = bindParams(sql, values);
        const result = await this.ds._query({ ...this.ctx, type: this.#queryType }, sql);
        return getRow(result);
    }

    /**
     * @param {string}                  sql
     * @param {(Object|Array)=}         values
     * @return {Promise.<date|number|string|null>}
     */
    async queryOne(sql, values) {
        if (typeof values !== 'undefined') sql = bindParams(sql, values);
        const result = await this.ds._query({ ...this.ctx, type: this.#queryType }, sql);
        return getField(result);
    }

    /**
     * @param {string}          sql
     * @param {(Object|Array)=} values
     * @return {Promise.<Array>}
     */
    async queryCol(sql, values) {
        if (typeof values !== 'undefined') sql = bindParams(sql, values);
        const result = await this.ds._query({ ...this.ctx, type: this.#queryType }, sql);
        return getColumn(result);
    }

    /**
     * @param {string}          sql
     * @param {(Object|Array)=} values
     * @return {Promise}
     */
    async exec(sql, values) {
        if (typeof values !== 'undefined') sql = bindParams(sql, values);
        const {
            results: { insertId, affectedRows }
        } = await this.ds._query({ ...this.ctx, type: PRIMARY }, sql);
        return { insertId, affectedRows };
    }

    /**
     * @callback transactionCallback
     * @param {Transaction} transaction
     */
    /**
     * @param {transactionCallback=} callback
     * @return {Promise.<Transaction|void>}
     */
    async transaction(callback) {
        const connection = await this.ds._getConnection({ ...this.ctx, type: PRIMARY });
        const transaction = new Transaction(connection);

        try {
            await transaction.begin();
        } catch (err) {
            connection.release();
            throw err;
        }

        if (callback) {
            try {
                await callback(transaction);
            } catch (e) {
                try {
                    await transaction.rollback();
                } catch (rollbackError) {
                    // ignore rollback error
                }
                throw e;
            }

            await transaction.commit();

            return;
        }

        return transaction;
    }
}

module.exports = Context;
