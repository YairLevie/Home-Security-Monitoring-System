package code.cluster;

import java.time.Instant;

/**
 * One row in the gossip heartbeat table.
 * Tracks the last known heartbeat counter for a node and when we last heard from it.
 */
public class HeartbeatEntry {

    private long   counter;
    private Instant lastUpdated;

    public HeartbeatEntry(long counter, Instant lastUpdated) {
        this.counter = counter;
        this.lastUpdated = lastUpdated;
    }

    public long getCounter() { return counter; }
    public void setCounter(long counter) { this.counter = counter; }

    public Instant getLastUpdated() { return lastUpdated; }
    public void setLastUpdated(Instant lastUpdated) { this.lastUpdated = lastUpdated; }
}
