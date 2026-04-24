package code.cluster;

/**
 * An election vote plus metadata about who sent it.
 * Received via UDP ELECTION message and placed on the election queue.
 */
public class ElectionNotification {

    private Vote   vote;
    private String senderId;
    private String senderUrl;   // HTTP URL of the sender (for leader broadcast callbacks)

    public ElectionNotification() {}

    public ElectionNotification(Vote vote, String senderId, String senderUrl) {
        this.vote = vote;
        this.senderId = senderId;
        this.senderUrl = senderUrl;
    }

    public Vote getVote() { return vote; }
    public void setVote(Vote vote) { this.vote = vote; }

    public String getSenderId() { return senderId; }
    public void setSenderId(String senderId) { this.senderId = senderId; }

    public String getSenderUrl() { return senderUrl; }
    public void setSenderUrl(String senderUrl) { this.senderUrl = senderUrl; }
}
