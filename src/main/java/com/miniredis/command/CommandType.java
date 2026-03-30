package com.miniredis.command;

/**
 * All supported Redis commands.
 * UNKNOWN is used for unrecognized commands.
 */
public enum CommandType {
    // Read commands
    GET,
    EXISTS,
    TTL,
    PTTL,
    KEYS,
    TYPE,
    STRLEN,
    MGET,

    // Write commands
    SET,
    MSET,
    DEL,
    EXPIRE,
    PEXPIRE,
    EXPIREAT,
    PERSIST,
    RENAME,
    INCR,
    INCRBY,
    DECR,
    DECRBY,
    APPEND,
    SETNX,
    GETSET,

    // Server commands
    PING,
    ECHO,
    FLUSHALL,
    FLUSHDB,
    DBSIZE,
    INFO,
    SELECT,
    COMMAND,

    // Replication commands (stretch)
    REPLCONF,
    PSYNC,

    UNKNOWN
}
