'use strict';

module.exports = Object.freeze({
    /** read-write endpoint (MySQL Router routing to the primary) */
    PRIMARY: 'primary',
    /** read-only endpoint (MySQL Router routing to the replicas) */
    REPLICA: 'replica'
});
