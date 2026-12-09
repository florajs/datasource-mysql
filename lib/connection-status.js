'use strict';

/**
 * @param {import('mysql2/promise').Pool} pool
 * @returns {{ host: string, open: number, sleeping: number, waiting: number }}
 */
function poolStatus({ pool }) {
    const count = (queue) => (typeof queue?.toArray === 'function' ? queue.toArray().length : 0);
    const sleeping = count(pool._freeConnections);

    return {
        host: pool.config.connectionConfig.host,
        open: count(pool._allConnections) - sleeping,
        sleeping,
        waiting: count(pool._connectionQueue)
    };
}

/**
 * Collect the status of all connection pools, grouped by server, database and type (primary/replica).
 * A pool registered under several types (primary without configured replica) is reported only once:
 *
 *   { default: { mydb: { primary: { host, open, sleeping, waiting }, replica: { … } } } }
 *
 * @param {Object} pools - DataSource#_pools
 * @returns {Object}
 */
module.exports = (pools) => {
    const stats = {};

    for (const [server, databases] of Object.entries(pools)) {
        stats[server] = {};

        for (const [database, typePools] of Object.entries(databases)) {
            stats[server][database] = {};
            const reported = new Set();

            for (const [type, pool] of Object.entries(typePools)) {
                if (reported.has(pool)) continue;
                reported.add(pool);
                stats[server][database][type] = poolStatus(pool);
            }
        }
    }

    return stats;
};
