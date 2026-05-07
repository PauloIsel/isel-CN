package forumpubsub;

import com.google.api.core.ApiFuture;
import com.google.cloud.Timestamp;
import com.google.cloud.firestore.Firestore;
import com.google.cloud.pubsub.v1.AckReplyConsumer;
import com.google.cloud.pubsub.v1.MessageReceiver;
import com.google.gson.Gson;
import com.google.pubsub.v1.PubsubMessage;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;


public class MessageReceiveHandler implements MessageReceiver {
    private final Firestore firestore;
    private final String receiverName;
    private final String topicName;
    private final String subscriptionName;
    private final Gson gson = new Gson();

    public MessageReceiveHandler(Firestore firestore, String receiverName, String topicName, String subscriptionName) {
        this.firestore = firestore;
        this.receiverName = receiverName;
        this.topicName = topicName;
        this.subscriptionName = subscriptionName;
    }

    @Override
    public void receiveMessage(PubsubMessage message, AckReplyConsumer consumer) {
        try {
            ForumMessage forumMessage = gson.fromJson(message.getData().toStringUtf8(), ForumMessage.class);
            if (forumMessage == null || forumMessage.getSender() == null || forumMessage.getMessage() == null) {
                throw new IllegalArgumentException("Invalid forum message payload");
            }

            if (Objects.equals(forumMessage.getSender(), receiverName)) {
                System.out.println("Received own message, ignoring.");
                consumer.ack();
                return;
            }

            System.out.printf("[%s] topic=%s sender=%s message=%s%n",
                    receiverName,
                    topicName,
                    forumMessage.getSender(),
                    forumMessage.getMessage());

            Map<String, Object> document = new HashMap<>();
            document.put("sender", forumMessage.getSender());
            document.put("message", forumMessage.getMessage());
            document.put("topic", topicName);
            document.put("receiver", receiverName);
            document.put("receivedAt", Timestamp.now());

            String documentId = subscriptionName + "_" + message.getMessageId();
            ApiFuture<?> writeFuture = firestore.collection("forum_messages")
                    .document(documentId)
                    .set(document);
            writeFuture.get();
            consumer.ack();
        } catch (Exception ex) {
            System.err.printf("Failed to process message for receiver %s on topic %s: %s%n",
                    receiverName,
                    topicName,
                    ex.getMessage());
            consumer.nack();
        }
    }
}