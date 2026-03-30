package com.miniredis.store;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * LRU eviction policy backed by a capacity-limited LinkedHashMap.
 *
 * When the store exceeds maxSize entries, the least-recently-used key is evicted.
 * This class is <em>not</em> thread-safe on its own — callers must synchronize.
 */
public class LRUEvictionPolicy {

    private static final Logger log = LoggerFactory.getLogger(LRUEvictionPolicy.class);

    private final int                     maxSize;
    private final Map<String, Boolean>    accessOrder;

    public LRUEvictionPolicy(int maxSize) {
        this.maxSize = maxSize;
        // accessOrder=true: get() promotes the entry to MRU position
        this.accessOrder = Collections.synchronizedMap(
            new LinkedHashMap<>(maxSize, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
                    return false; // Manual eviction only
                }
            }
        );
    }

    /** Record an access (read or write) for the given key */
    public void recordAccess(String key) {
        accessOrder.put(key, Boolean.TRUE);
    }

    /** Remove a key from the LRU tracker */
    public void remove(String key) {
        accessOrder.remove(key);
    }

    /** Remove all keys from the tracker */
    public void clear() {
        accessOrder.clear();
    }

    /**
     * If the store is over capacity, return the LRU key to evict.
     * Returns null if no eviction is needed.
     */
    public String evictIfNeeded(int currentSize) {
        if (currentSize <= maxSize) return null;
        // The first entry in accessOrder is the LRU
        String lruKey = accessOrder.entrySet().iterator().next().getKey();
        accessOrder.remove(lruKey);
        log.debug("LRU eviction: removing key '{}'", lruKey);
        return lruKey;
    }

    public int getMaxSize()    { return maxSize;            }
    public int getTrackedSize(){ return accessOrder.size(); }
}
