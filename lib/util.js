'use strict';

const util = require('util');
const SqlEscaper = require('sql-escaper');
const unname = require('named-placeholders')();

const { ImplementationError } = require('@florajs/errors');

const isIterable = (obj) => obj[Symbol.iterator] !== 'undefined';

// Plain objects are not scalar: SqlEscaper.escape() turns { a: 1 } into "`a` = 1".
function isScalar(val) {
    return (
        val === null ||
        ['boolean', 'number', 'bigint', 'string'].includes(typeof val) ||
        val instanceof Date ||
        val instanceof Uint8Array ||
        (typeof val === 'object' && typeof val.toSqlString === 'function')
    );
}

function isEscapable(val) {
    return isScalar(val) || Array.isArray(val);
}

/**
 * @param {string} column
 * @param {*} value
 * @return {string}
 */
function escapeValue(column, value) {
    if (typeof value !== 'undefined' && !isScalar(value)) {
        throw new ImplementationError(`Unsupported value for column "${column}"`);
    }

    return SqlEscaper.escape(value);
}

/**
 * Filter tree by function
 *
 * @param {Function} checkFn
 * @return {function(Object)}
 */
function filterTree(checkFn) {
    return function walk(node) {
        const items = [];

        if (checkFn(node)) {
            items.push(node);
        } else {
            Object.entries(node)
                .filter(([, value]) => value !== null && typeof value === 'object') // remove primitive values
                .forEach(([attr]) => items.push(...walk(node[attr])));
        }

        return items;
    };
}

/**
 * @param {string} table
 * @param {Object|Array.<Object>} data
 * @return {string}
 */
function insertStmt(table, data) {
    const insertTpl = `INSERT INTO ${SqlEscaper.escapeId(table)} (%s) VALUES %s`;

    if (data === null || typeof data === 'undefined') {
        throw new ImplementationError('data parameter is required');
    }

    if (typeof data === 'object' && !Array.isArray(data) && isIterable(data)) {
        const keys = Object.keys(data);
        const columns = keys.map((identifier) => SqlEscaper.escapeId(identifier)).join(', ');
        const values = '(' + keys.map((key) => escapeValue(key, data[key])).join(', ') + ')';

        return util.format(insertTpl, columns, values);
    }

    if (Array.isArray(data) && !data.length) {
        throw new ImplementationError('data must not be an empty array');
    }

    if (Array.isArray(data) && data.every(isIterable)) {
        const keys = Object.keys(data[0]);

        const invalidRow = data.findIndex(
            (row) => Object.keys(row).length !== keys.length || !keys.every((key) => Object.hasOwn(row, key))
        );
        if (invalidRow !== -1) {
            throw new ImplementationError(`Row ${invalidRow} has different columns than row 0`);
        }

        const columns = keys.map((identifier) => SqlEscaper.escapeId(identifier)).join(', ');
        const values = data.map((row) => '(' + keys.map((key) => escapeValue(key, row[key])).join(', ') + ')');
        return util.format(insertTpl, columns, values.join(', '));
    }

    throw new ImplementationError('data is neither an object nor an array of objects');
}

/**
 * @param {string|Object.<string, null|boolean|number|string|array>} where
 * @return {string}
 */
function whereExpr(where) {
    if (typeof where === 'string' && where.trim().length > 0) {
        return where;
    }

    if (where !== null && typeof where === 'object' && !Array.isArray(where) && Object.keys(where).length > 0) {
        return Object.entries(where)
            .map(([attr, value]) => {
                if (typeof value === 'undefined' || (Array.isArray(value) && value.includes(undefined))) {
                    throw new ImplementationError(`Undefined value for column "${attr}" in WHERE clause`);
                }

                if (value === null) {
                    return `${SqlEscaper.escapeId(attr)} IS NULL`;
                }

                if (!Array.isArray(value)) {
                    return `${SqlEscaper.escapeId(attr)} = ${escapeValue(attr, value)}`;
                }

                if (!value.length) {
                    throw new ImplementationError('Empty arrays in WHERE clause are not supported');
                }

                return `${SqlEscaper.escapeId(attr)} IN (${value.map((item) => escapeValue(attr, item)).join(', ')})`;
            })
            .join(' AND ');
    }

    throw new ImplementationError('where expression is not set');
}

/**
 * @param {string}          table
 * @param {Object}          data
 * @param {Object|string}   where
 * @return {string}
 */
function updateStmt(table, data, where) {
    let assignmentList = '';

    if (typeof data === 'object' && !Array.isArray(data) && isIterable(data)) {
        assignmentList = Object.entries(data)
            .map(([attr, value]) => SqlEscaper.escapeId(attr) + ' = ' + escapeValue(attr, value))
            .join(', ');
    }

    if (!assignmentList) {
        throw new ImplementationError('data is not set');
    }

    return `UPDATE ${SqlEscaper.escapeId(table)} SET ${assignmentList} WHERE ${whereExpr(where)}`;
}

/**
 * @param {string}          table
 * @param {Object|string}   where
 * @return {string}
 */
function deleteStmt(table, where) {
    return `DELETE FROM ${SqlEscaper.escapeId(table)} WHERE ${whereExpr(where)}`;
}

/**
 * @param {string}                  table
 * @param {Object|Array.<Object>}   data
 * @param {Array.<string>|Object}   update
 * @param {string}                  alias
 * @return {string}
 */
function upsertStmt(table, data, update, alias) {
    if (!update || typeof update !== 'object') {
        throw new ImplementationError('Update parameter must be either an object or an array of strings');
    }

    if (Array.isArray(update) && !update.every((item) => typeof item === 'string')) {
        throw new ImplementationError('Update parameter must be either an object or an array of strings');
    }

    const assignmentList = Array.isArray(update)
        ? update.map(
              (column) =>
                  `${SqlEscaper.escapeId(column)} = ${SqlEscaper.escapeId(alias)}.${SqlEscaper.escapeId(column)}`
          )
        : Object.entries(update).map(([attr, value]) => SqlEscaper.escapeId(attr) + ' = ' + escapeValue(attr, value));

    if (!assignmentList.length) {
        throw new ImplementationError('Update parameter must not be empty');
    }

    return `${insertStmt(table, data)} AS ${SqlEscaper.escapeId(alias)} ON DUPLICATE KEY UPDATE ${assignmentList.join(', ')}`;
}

/**
 * @param {string}          sql
 * @param {Object|Array}    values
 * @return {string}
 */
function bindParams(sql, values) {
    if (typeof values === 'object') {
        if (!Array.isArray(values) && isIterable(values)) {
            if (!Object.keys(values).length) throw new ImplementationError('"values" must not be an empty object');
            const [tpl, params] = unname(sql, values);
            return SqlEscaper.format(tpl, params);
        }

        if (Array.isArray(values) && values.every(isEscapable)) {
            if (!values.length) throw new ImplementationError('"values" must not be an empty array');
            return SqlEscaper.format(sql, values);
        }
    }

    throw new ImplementationError('"values" must be an object or an array');
}

function getRow({ results }) {
    if (!results.length) return null;
    return results[0];
}

function getColumn({ results, fields }) {
    const fieldName = fields[0].name;
    return results.map((item) => item[fieldName]);
}

function getField({ results, fields }) {
    if (!results.length) return null;
    return results[0][fields[0].name];
}

module.exports = {
    filterTree,
    insertStmt,
    updateStmt,
    deleteStmt,
    upsertStmt,
    bindParams,
    getRow,
    getColumn,
    getField
};
