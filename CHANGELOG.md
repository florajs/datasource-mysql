# Changelog

## 8.0.0 (2026-12-13)

### Breaking changes

#### Node.js

- Node.js 22 or newer is required (support for Node.js 20 is dropped).

#### Primary/replica endpoints instead of master/slave clusters

Each server now connects to exactly one read-write endpoint (`primary`) and an optional read-only endpoint
(`replica`), e.g. MySQL Router services. Load balancing and failover are left to these endpoints; the data source
no longer uses a `PoolCluster` with several hosts per type.

- The server options `masters`/`slaves` (arrays of host configs) are replaced by `primary`/`replica` (a single host
  config object each).
- `primary` is mandatory. A server without `primary` (e.g. a config still using `masters`/`slaves`), a
  `primary`/`replica` that is not a single host config object and an unknown server throw an `ImplementationError`.
  Pools are created lazily, so these errors occur on the first query, not when the data source is created.
- The `host` must be set in the `primary`/`replica` host config. A `host` on server level is no longer used as a
  fallback.
- Without a `replica`, read queries are executed on the `primary`. If a `replica` is configured but not available,
  read queries fail; there is no fallback to the `primary`.

```js
// before
servers: {
    default: {
        masters: [{ host: 'db01' }],
        slaves: [{ host: 'db02' }, { host: 'db03' }]
    }
}

// after
servers: {
    default: {
        primary: { host: 'mysql-rw.example.com' },
        replica: { host: 'mysql-ro.example.com' } // optional
    }
}
```

#### `usePrimary` instead of `useMaster`

- The `useMaster` option of `getContext()` and of resource configs is replaced by `usePrimary`. `useMaster` is
  ignored, so read queries would silently go to the replica.
- A `type` (`'MASTER'`/`'SLAVE'`) passed to `getContext()` is ignored. It used to select the pool for read and write
  queries; use `usePrimary` instead. Write queries (`exec`, `insert`, `update`, `delete`, `upsert`) and transactions
  are always executed on the `primary`.

#### Init queries (`onConnect`) and client flags (`flags`) apply to all connections

- Server specific init queries (`<server>.onConnect`, a top-level option next to `servers`) are no longer supported
  and are ignored. The global `onConnect` option applies to the connections of all servers; move server specific
  queries there.
- MySQL client flags are set with the new global `flags` option (next to `onConnect`) for the connections of all
  servers. `flags` in a host config (`primary`/`replica`) or in `dbCfg` settings throw an `ImplementationError` on
  the first query; move them to the global option.

#### `affectedRows` counts changed rows only, `changedRows` is removed

- The MySQL client flag `CLIENT_FOUND_ROWS` is always disabled: `affectedRows` only counts rows that were actually
  changed. An `UPDATE`/`upsert()` with identical values yields `affectedRows = 0`. For `upsert()`, `affectedRows` is
  the sum of 1 per inserted, 2 per updated and 0 per unchanged row.
- `changedRows` is no longer returned by `exec()`, `update()` and `upsert()` (`Context` and `Transaction`).
- The `flags` option must be an array and must not contain `CLIENT_FOUND_ROWS` or `FOUND_ROWS`, otherwise an
  `ImplementationError` is thrown when the data source is created.

#### Stricter validation of query builder input

The following inputs used to produce invalid or unintended SQL and now throw an `ImplementationError`:

- Object values in `insert()`/`update()`/`delete()`/`upsert()` data and where expressions. E.g.
  `delete('t', { id: { id: 1 } })` became ``WHERE `id` = `id` = 1`` and deleted every row. Values (and the items
  of `IN` arrays in where expressions) must be scalar (`null`, boolean, number, bigint, string, `Date`, `Buffer`) or
  provide `toSqlString()` (e.g. `raw()`).
- Array values in `insert()`/`update()`/`upsert()` data (e.g. `update('t', { a: [1, 2] }, …)` produced
  `` `a` = 1, 2 ``). Arrays are only supported in where expressions (`IN`).
- Empty where objects (produced `... WHERE `).
- `undefined` values in where expressions, also inside `IN` arrays (produced `` `col` = NULL ``, which never matches).
- Rows with different columns in multi-row `insert()`/`upsert()`. Columns were taken from the first row: additional
  columns of later rows were dropped, missing ones became `NULL`. All rows must have the same columns (in any order).
- An empty array/object or non-string items as `update` parameter of `upsert()` (produced
  `ON DUPLICATE KEY UPDATE ` without assignments).

#### Pool status

The pool status (`pools`) is reported per server, database and endpoint, with the host as a property:

```js
// before
{ default: { mydb: { masters: { db01: { open, sleeping, waiting } }, slaves: { db02: { … }, db03: { … } } } } }

// after
{ default: { mydb: { primary: { host, open, sleeping, waiting }, replica: { host, open, sleeping, waiting } } } }
```

Without a `replica`, only `primary` is reported.

### Fixes

- A connection whose init queries (`onConnect`) fail is discarded. Before, it stayed acquired, so after
  `connectionLimit` failures every further query waited forever.
- `getContext()` no longer modifies the object passed to it (it deleted `useMaster` and set `type`/`server`).
- `insert()` with an empty array or a `null` row, `update()` with `null` data, a `null` where expression and
  `query()`/`exec()` with `null` values throw an `ImplementationError` instead of a `TypeError`.
- `insert()` no longer interprets format specifiers like `%s` in the table name.
- `Buffer` and bigint values are accepted as positional `values` of `query()`/`exec()` (and the other query
  methods) instead of throwing an `ImplementationError`.
- Hosts containing `_` are no longer truncated in the pool status.

### Other changes

- Failed queries of flora requests are logged on `debug` level with `server`, `database` and `sql` instead of on
  `info` level without context. flora itself logs these errors as "Server error".
- The error message for invalid `dbCfg` settings refers to "settings" instead of "profiles".
- Updated dependencies: `mysql2` 3.26.6, `sql-escaper` 1.10.5.
