# @florajs/datasource-mysql

![](https://github.com/florajs/datasource-mysql/workflows/ci/badge.svg)
[![NPM version](https://img.shields.io/npm/v/@florajs/datasource-mysql.svg?style=flat)](https://www.npmjs.com/package/@florajs/datasource-mysql)
[![NPM downloads](https://img.shields.io/npm/dm/@florajs/datasource-mysql.svg?style=flat)](https://www.npmjs.com/package/@florajs/datasource-mysql)

MySQL data source for [Flora](https://github.com/florajs/flora), based on the [mysql](https://www.npmjs.com/package/mysql) module.

## Usage

### Add @florajs/datasource-mysql to Flora config

```js
module.exports = {
    // …
    dataSources: {
        mysql: {
            constructor: require('@florajs/datasource-mysql'),
            options: {
                onConnect: ['SET SESSION max_execution_time = 30000'], // init queries for all connections
                // flags: ['-LOCAL_FILES'], // MySQL client flags for all connections (add, or remove with "-")
                servers: {
                    default: {
                        user: 'dbuser',
                        password: '…',
                        primary: { host: 'mysql-rw.example.com' }, // read-write endpoint
                        replica: { host: 'mysql-ro.example.com' }, // read-only endpoint (optional)
                    },
                    specialServer: {
                        user: 'dbuser2',
                        password: '…',
                        primary: { host: 'special-rw.example.com' },
                    },
                },
            },
        },
        // …
    },
};
```

Each server has exactly one `primary` (read-write) and at most one `replica` (read-only) endpoint, e.g. MySQL Router
services routing to the primary or the replicas respectively. Load balancing and failover are left to these endpoints.

- Connection pools are created lazily per server, database and endpoint.
- Without a `replica`, read queries are executed on the `primary`. If a `replica` is configured but not available,
  read queries fail – there is no automatic fallback to the `primary`.
- Pool options (`connectionLimit`, `maxIdle`, `idleTimeout`, …) can be set per endpoint and overridden per database
  via `dbCfg` (the `default` settings are mandatory):

```js
replica: {
    host: 'mysql-ro.example.com',
    dbCfg: {
        default: { connectionLimit: 10, maxIdle: 2, idleTimeout: 10_000 },
        reporting: { connectionLimit: 30, maxIdle: 5 },
    },
},
```

### Use data source in resources

`SELECT` queries are executed on the `replica` (if configured), unless `usePrimary` is set to `true`, e.g. to read data
right after writing it (replication lag).

```js
// Get a Context instance
const db = api.dataSources.mysql.getContext({
    db: 'users', // database name
    // server: 'default', // default: 'default'
    // usePrimary: false, // default: false
});

// Query
const allRows = await db.query(
    'SELECT firstname, lastname FROM profiles'
);

// Query with parameters
const someRows = await db.query(
    'SELECT firstname, lastname FROM profiles WHERE id = ?',
    [ 1000 ]
);

// Query with named parameters
const someRows = await db.query(
    'SELECT firstname, lastname FROM profiles WHERE id = :userId',
    { userId: 1000 }
);

// Single column
const ids = await db.queryCol(
    'SELECT id FROM profiles WHERE lastname = "Smith"'
);

// Single row (first result)
const { firstname, lastname } = await db.queryRow(
    'SELECT firstname, lastname FROM profiles WHERE id = 1000'
);

// Single value (first result)
const firstname = await db.queryOne(
    'SELECT firstname FROM profiles WHERE id = 1000'
);
```

### Insert, update, delete

Write queries and transactions are always executed on the `primary`, even when `usePrimary` was set to `false` in `getContext`.

```js
// Insert a row
db.insert('profiles', {
    firstname: 'Max',
    lastname: 'Mustermann',
    updatedAt: db.raw('NOW()'), // pass through unescaped
});

// Upsert (insert or update)
db.upsert(
    'profiles',
    { id: 1000, firstname: 'Max' },
    [ 'firstname' ] // Update firstname to "Max" if profile with id 1000 already exists
);

// Update
db.update(
    'profiles',
    { updatedAt: db.raw('NOW()') }, // SET updatedAt=NOW()
    { id: 1000 } // WHERE id=1000
);

// Delete
db.delete('profiles', { id: 1000 });
```

#### Return values

All write methods (on the context as well as on transactions) resolve with an object containing `affectedRows`; `insert()` and `exec()` additionally return `insertId`:

```js
const { insertId, affectedRows } = await db.insert('profiles', { firstname: 'Max' });
const { affectedRows } = await db.update('profiles', { firstname: 'Max' }, { id: 1000 });
```

`affectedRows` only counts rows that were **actually changed**. Rows matching the `WHERE` clause that already contain the new values are not counted (the MySQL client flag `CLIENT_FOUND_ROWS` is always disabled; the `flags` option must not contain `CLIENT_FOUND_ROWS` (or `FOUND_ROWS`), otherwise an `ImplementationError` is thrown). Keep in mind that columns like `updatedAt: db.raw('NOW()')` or `ON UPDATE CURRENT_TIMESTAMP` usually change the row anyway.

For `upsert()` (`INSERT … ON DUPLICATE KEY UPDATE`), MySQL reports per row:

| Outcome                         | `affectedRows` |
| ------------------------------- | -------------- |
| new row inserted                | 1              |
| existing row updated            | 2              |
| existing row, identical values  | 0              |

When upserting multiple rows, `affectedRows` is the sum of these values. It therefore cannot be broken down into inserted and updated rows (e.g. `2` may mean two inserts or one update) – only `0` reliably means that nothing was changed.

`changedRows` is no longer returned, use `affectedRows` instead.

### Transactions

```js
const trx = await db.transaction();
try {
    await trx.update('profiles', { firstname: 'John', lastname: 'Doe' }, { userId: 1337 });
    await trx.insert('log', { userId: 1337, msg: 'Changes applied' });
    await trx.commit();
} catch (err) {
    try {
        // Ignore rollback errors
        await trx.rollback();
    } catch (ignoreErr) {
        throw err;
    }
}

// Same as above, but shorter:
await db.transaction(async (trx) => {
    await trx.update('profiles', { firstname: 'John', lastname: 'Doe' }, { userId: 1337 });
    await trx.insert('log', { userId: 1337, msg: 'Changes applied' });
});
```

## Features

- When being used as data source for resource-processor, SQL queries are optimized and only the columns needed are selected.

## License

[MIT](LICENSE)
