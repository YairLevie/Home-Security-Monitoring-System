package code.cluster;

/**
 * A leader election vote.
 * Each node broadcasts the candidate it currently supports plus the current epoch.
 *
 * Tiebreak rule (matches com3800/stage5 LeaderElection):
 *   A vote V1 supersedes V2 if:
 *     V1.epoch > V2.epoch, OR
 *     V1.epoch == V2.epoch AND V1.proposedLeaderId > V2.proposedLeaderId
 */
public class Vote {

    private long proposedLeaderId;  // UDP port of the candidate node (unique, totally ordered)
    private long epoch;             // monotonically increasing election round

    public Vote() {}

    public Vote(long proposedLeaderId, long epoch) {
        this.proposedLeaderId = proposedLeaderId;
        this.epoch = epoch;
    }

    /**
     * Returns true if this vote should replace {@code other} as the current best vote.
     * Matches com3800/stage5 LeaderElection.supersedesCurrentVote():
     *   higher epoch always wins; same epoch → higher nodeId wins.
     */
    public boolean supersedes(Vote other) {
        if (other == null) return true;
        if (this.epoch != other.epoch) return this.epoch > other.epoch;
        return this.proposedLeaderId > other.proposedLeaderId;
    }

    public long getProposedLeaderId() { return proposedLeaderId; }
    public void setProposedLeaderId(long proposedLeaderId) { this.proposedLeaderId = proposedLeaderId; }

    public long getEpoch() { return epoch; }
    public void setEpoch(long epoch) { this.epoch = epoch; }

    @Override
    public String toString() {
        return "Vote{leader=" + proposedLeaderId + ", epoch=" + epoch + "}";
    }
}
