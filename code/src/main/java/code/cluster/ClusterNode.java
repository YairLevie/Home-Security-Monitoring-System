package code.cluster;

import java.net.InetSocketAddress;

/**
 * Represents a known peer node in the cluster.
 * Parsed from the CLUSTER_PEERS environment variable at startup.
 */
public class ClusterNode {

    private final String nodeId;
    private final String nodeUrl;        // HTTP URL, e.g. "http://monitoring-2:8080"
    private final InetSocketAddress udpAddress;
    private volatile boolean alive = true;

    public ClusterNode(String nodeId, String nodeUrl, InetSocketAddress udpAddress) {
        this.nodeId = nodeId;
        this.nodeUrl = nodeUrl;
        this.udpAddress = udpAddress;
    }

    public String getNodeId() { return nodeId; }
    public String getNodeUrl() { return nodeUrl; }
    public InetSocketAddress getUdpAddress() { return udpAddress; }

    public boolean isAlive() { return alive; }
    public void setAlive(boolean alive) { this.alive = alive; }

    @Override
    public String toString() {
        return "ClusterNode{id=" + nodeId + ", url=" + nodeUrl + ", alive=" + alive + "}";
    }
}
