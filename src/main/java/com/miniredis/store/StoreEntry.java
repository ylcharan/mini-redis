package com.miniredis.store;

/**
 * A single entry in the key-value store.
 * Holds the value string and an optional expiration timestamp (epoch millis).
 * -1 means no expiry.
 */
public class StoreEntry {

    private volatile String value;
    private volatile long   expireAt; // -1 = no expiry

    public StoreEntry(String value, long expireAt) {
        this.value    = value;
        this.expireAt = expireAt;
    }

    public String getValue()    { return value;    }
    public long   getExpireAt() { return expireAt; }

    public void setValue(String value)    { this.value    = value;    }
    public void setExpireAt(long expireAt){ this.expireAt = expireAt; }

    /** Returns true if this entry has expired (wall clock check) */
    public boolean isExpired() {
        return expireAt != -1 && System.currentTimeMillis() > expireAt;
    }

    /** Remaining TTL in millis, or -1 if no expiry, or -2 if already expired */
    public long remainingTtlMs() {
        if (expireAt == -1) return -1;
        long remaining = expireAt - System.currentTimeMillis();
        return remaining <= 0 ? -2 : remaining;
    }
}
