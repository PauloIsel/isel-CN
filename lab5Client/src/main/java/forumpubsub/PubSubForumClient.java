package forumpubsub;

import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.rpc.NotFoundException;
import com.google.api.core.ApiFuture;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.firestore.Firestore;
import com.google.cloud.firestore.FirestoreOptions;
import com.google.cloud.pubsub.v1.Publisher;
import com.google.cloud.pubsub.v1.Subscriber;
import com.google.cloud.pubsub.v1.SubscriptionAdminClient;
import com.google.cloud.pubsub.v1.SubscriptionAdminSettings;
import com.google.cloud.pubsub.v1.TopicAdminClient;
import com.google.cloud.pubsub.v1.TopicAdminSettings;
import com.google.gson.Gson;
import com.google.protobuf.ByteString;
import com.google.pubsub.v1.*;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Map;
import java.util.Scanner;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

public class PubSubForumClient {
    static String projectId;
    static final String KEY_PUBSUB = "D:\\Repositories\\isel-CN\\cn2526-t3-g05-9f9d38c0db8f.json";
    static final String KEY_FIRESTORE = "D:\\Repositories\\isel-CN\\cn2526-t3-g05-f3fe97d7b592.json";
    static Firestore db;
    static FixedCredentialsProvider pubSubCredentialsProvider;

    private static GoogleCredentials loadCredentials(String keyPath) throws IOException {
        try (InputStream serviceAccount = new FileInputStream(keyPath)) {
            return GoogleCredentials.fromStream(serviceAccount);
        }
    }

    private static TopicAdminClient createTopicAdminClient() throws IOException {
        return TopicAdminClient.create(
                TopicAdminSettings.newBuilder()
                        .setCredentialsProvider(pubSubCredentialsProvider)
                        .build());
    }

    private static SubscriptionAdminClient createSubscriptionAdminClient() throws IOException {
        return SubscriptionAdminClient.create(
                SubscriptionAdminSettings.newBuilder()
                        .setCredentialsProvider(pubSubCredentialsProvider)
                        .build());
    }

    private static String read(String msg, Scanner input) {
        System.out.println(msg);
        return input.nextLine();
    }

    private static void printMenu() {
        System.out.println();
        System.out.println("=== Pub/Sub Forum Client ===");
        System.out.println("1 - List topics");
        System.out.println("2 - Publish message");
        System.out.println("3 - Create subscription");
        System.out.println("4 - Start receiving messages");
        System.out.println("5 - Stop subscription");
        System.out.println("6 - Delete subscription");
        System.out.println("7 - Publish N messages");
        System.out.println("0 - Exit");
    }

    private static void publishMultipleMessages(
            Gson gsonMsg,
            String topicID,
            String sender,
            String baseMessage,
            int count) throws Exception {

        for (int i = 1; i <= count; i++) {
            String message = baseMessage + " [" + i + "/" + count + "]";
            String jsonMsg = gsonMsg.toJson(new ForumMessage(sender, message));
            publishMessage(topicID, jsonMsg);
        }
    }

    public static void listTopics() throws IOException {
        try (TopicAdminClient topicAdmin = createTopicAdminClient()) {
            TopicAdminClient.ListTopicsPagedResponse res = topicAdmin.listTopics(ProjectName.of(projectId));
            for (Topic top : res.iterateAll()) {
                System.out.println("Topic Name=" + top.getName());
            }
        }
    }

    public static void publishMessage(String topicID, String jsonData) throws Exception {
        TopicName topicName = TopicName.ofProjectTopicName(projectId, topicID);
        Publisher publisher = Publisher.newBuilder(topicName)
                .setCredentialsProvider(pubSubCredentialsProvider)
                .build();

        try {
            ByteString msgData = ByteString.copyFromUtf8(jsonData);
            PubsubMessage pubsubMessage = PubsubMessage.newBuilder()
                    .setData(msgData)
                    .build();
            ApiFuture<String> future = publisher.publish(pubsubMessage);
            String msgID = future.get();
            System.out.println("Message Published with ID=" + msgID);
        } finally {
            publisher.shutdown();
            try {
                publisher.awaitTermination(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public static void createSubscription(String topicID, String subscriptionID) throws IOException {
        TopicName topicName = TopicName.of(projectId, topicID);
        SubscriptionName subscriptionName = SubscriptionName.of(projectId, subscriptionID);

        try (SubscriptionAdminClient subscriptionAdminClient = createSubscriptionAdminClient()) {
            try {
                subscriptionAdminClient.getSubscription(subscriptionName);
                System.out.println("Subscription already exists: " + subscriptionID);
            } catch (NotFoundException notFoundException) {
                PushConfig pConfig = PushConfig.getDefaultInstance();
                subscriptionAdminClient.createSubscription(subscriptionName, topicName, pConfig, 10);
                System.out.println("Subscription created: " + subscriptionID + " for topic " + topicID);
            }
        }
    }

    public static void deleteSubscription(String subscriptionID) throws IOException {
        SubscriptionName subscriptionName = SubscriptionName.of(projectId, subscriptionID);
        try (SubscriptionAdminClient subscriptionAdminClient = createSubscriptionAdminClient()) {
            subscriptionAdminClient.deleteSubscription(subscriptionName);
            System.out.println("Subscription deleted: " + subscriptionID);
        }
    }

    private static void startReceivingMessages(
            Firestore firestore,
            Map<String, Subscriber> activeSubscribers,
            String topicID,
            String subscriptionID,
            String receiverName) throws IOException {

        createSubscription(topicID, subscriptionID);

        if (activeSubscribers.containsKey(subscriptionID)) {
            System.out.println("Subscription already active: " + subscriptionID);
            return;
        }

        SubscriptionName subscriptionName = SubscriptionName.of(projectId, subscriptionID);
        Subscriber subscriber = Subscriber.newBuilder(
                        String.valueOf(subscriptionName),
                        new MessageReceiveHandler(firestore, receiverName, topicID, subscriptionID))
                .setCredentialsProvider(pubSubCredentialsProvider)
                .build();

        subscriber.startAsync().awaitRunning();
        activeSubscribers.put(subscriptionID, subscriber);
        System.out.println("Subscriber started for subscription: " + subscriptionID);
    }

    private static void stopSubscription(Map<String, Subscriber> activeSubscribers, String subscriptionID) {
        Subscriber subscriber = activeSubscribers.remove(subscriptionID);
        if (subscriber == null) {
            System.out.println("No active subscriber for: " + subscriptionID);
            return;
        }

        subscriber.stopAsync();
        System.out.println("Subscriber stopped for: " + subscriptionID);
    }

    private static void shutdownAllSubscribers(Map<String, Subscriber> activeSubscribers) {
        for (String subscriptionID : activeSubscribers.keySet().toArray(new String[0])) {
            stopSubscription(activeSubscribers, subscriptionID);
        }
    }

    static void main(String[] args) throws Exception {
        final String DB_NAME = "cn-lab5";
        if (args.length < 1) {
            System.err.println("Usage: PubSubForumClient <project-id>");
            return;
        }
        projectId = args[0];

        GoogleCredentials pubSubCredentials = loadCredentials(KEY_PUBSUB);
        pubSubCredentialsProvider = FixedCredentialsProvider.create(pubSubCredentials);

        try {
            GoogleCredentials firestoreCredentials = loadCredentials(KEY_FIRESTORE);
            FirestoreOptions options = FirestoreOptions
                    .newBuilder()
                    .setDatabaseId(DB_NAME)
                    .setCredentials(firestoreCredentials)
                    .build();
            db = options.getService();
        } catch (Exception e) {
            System.err.println("Failed to initialize Firestore: " + e.getMessage());
            return;
        }

        Scanner scanInput = new Scanner(System.in);
        Map<String, Subscriber> activeSubscribers = new ConcurrentHashMap<>();
        Gson gsonMsg = new Gson();

        try {
            boolean running = true;
            while (running) {
                printMenu();
                String option = read("Choose an option:", scanInput).trim();

                try {
                    switch (option) {
                        case "1":
                            listTopics();
                            break;
                        case "2": {
                            String pubTopicName = read("Topic ID to publish to?", scanInput).trim();
                            String sender = read("Sender name?", scanInput).trim();
                            String msg = read("Message to publish?", scanInput);
                            String jsonMsg = gsonMsg.toJson(new ForumMessage(sender, msg));
                            publishMessage(pubTopicName, jsonMsg);
                            break;
                        }
                        case "3": {
                            String topicID = read("Topic ID for the subscription?", scanInput).trim();
                            String subsID = read("Subscription ID?", scanInput).trim();
                            createSubscription(topicID, subsID);
                            break;
                        }
                        case "4": {
                            String topicID = read("Topic ID to receive from?", scanInput).trim();
                            String subsID = read("Subscription ID?", scanInput).trim();
                            String receiverName = read("Receiver/app name?", scanInput).trim();
                            startReceivingMessages(db, activeSubscribers, topicID, subsID, receiverName);
                            break;
                        }
                        case "5": {
                            String subsID = read("Subscription ID to stop?", scanInput).trim();
                            stopSubscription(activeSubscribers, subsID);
                            break;
                        }
                        case "6": {
                            String subsID = read("Subscription ID to delete?", scanInput).trim();
                            stopSubscription(activeSubscribers, subsID);
                            deleteSubscription(subsID);
                            break;
                        }
                        case "7": {
                            String pubTopicName = read("Topic ID to publish to?", scanInput).trim();
                            String sender = read("Sender name?", scanInput).trim();
                            String baseMessage = read("Message to publish?", scanInput);
                            String countText = read("How many messages?", scanInput).trim();
                            int count = 1;
                            try {
                                count = Integer.parseInt(countText);
                            } catch (NumberFormatException e) {
                                System.out.println("Invalid count, defaulting to 1.");
                            }
                            if (count < 1) {
                                System.out.println("Count must be at least 1, defaulting to 1.");
                                count = 1;
                            }
                            publishMultipleMessages(gsonMsg, pubTopicName, sender, baseMessage, count);
                            break;
                        }
                        case "0":
                            running = false;
                            break;
                        default:
                            System.out.println("Invalid option: " + option);
                            break;
                    }
                } catch (Exception e) {
                    System.err.println("Operation failed: " + e.getMessage());
                }
            }
        } finally {
            shutdownAllSubscribers(activeSubscribers);
            db.close();
        }
    }
}