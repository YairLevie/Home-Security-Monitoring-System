package code.cluster;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.ByteBuffer;

/**
 * Envelope for all UDP messages exchanged between cluster nodes.
 * Framing: 4-byte big-endian length prefix + UTF-8 JSON body.
 *
 * Modeled after com3800/stage5 Message.java serialization pattern.
 */
public class UDPMessage {

    private static final ObjectMapper MAPPER = new ObjectMapper().findAndRegisterModules();

    private UDPMessageType type;
    private String senderId;      // NODE_ID of the sender
    private int    senderUdpPort;
    private String payload;       // JSON-encoded body (Vote or gossip map)

    public UDPMessage() {}

    public UDPMessage(UDPMessageType type, String senderId, int senderUdpPort, String payload) {
        this.type = type;
        this.senderId = senderId;
        this.senderUdpPort = senderUdpPort;
        this.payload = payload;
    }

    // -------------------------------------------------------------------------
    // Serialization
    // -------------------------------------------------------------------------

    /** Serialize to bytes: 4-byte length + UTF-8 JSON. */
    public byte[] toBytes() throws JsonProcessingException {
        byte[] json = MAPPER.writeValueAsBytes(this);
        ByteBuffer buf = ByteBuffer.allocate(4 + json.length);
        buf.putInt(json.length);
        buf.put(json);
        return buf.array();
    }

    /** Deserialize from the raw byte array of a DatagramPacket. */
    public static UDPMessage fromBytes(byte[] data, int length) throws IOException {
        if (length < 4) throw new IOException("Packet too short");
        ByteBuffer buf = ByteBuffer.wrap(data, 0, length);
        int jsonLen = buf.getInt();
        byte[] json = new byte[jsonLen];
        buf.get(json);
        return MAPPER.readValue(json, UDPMessage.class);
    }

    // -------------------------------------------------------------------------
    // Getters / setters (needed by Jackson)
    // -------------------------------------------------------------------------

    public UDPMessageType getType() { return type; }
    public void setType(UDPMessageType type) { this.type = type; }

    public String getSenderId() { return senderId; }
    public void setSenderId(String senderId) { this.senderId = senderId; }

    public int getSenderUdpPort() { return senderUdpPort; }
    public void setSenderUdpPort(int senderUdpPort) { this.senderUdpPort = senderUdpPort; }

    public String getPayload() { return payload; }
    public void setPayload(String payload) { this.payload = payload; }
}
