'use strict';

/** read-write endpoint (MySQL Router routing to the primary) */
const PRIMARY = 'primary';
/** read-only endpoint (MySQL Router routing to the replicas) */
const REPLICA = 'replica';

/**
 * Connection type for queries (as opposed to exec/transactions, which always use the primary).
 * Without a configured replica, the replica type is served by the primary pool.
 *
 * @param {boolean} usePrimary
 * @returns {string}
 */
function queryType(usePrimary) {
    return usePrimary ? PRIMARY : REPLICA;
}

module.exports = Object.freeze({ PRIMARY, REPLICA, queryType });
