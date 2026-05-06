package grpcclientapp;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;
import servicestubs.*;
import forum.*;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;

import java.util.*;

public class Client {
    // generic ClientApp for Calling a grpc Service
    private static String svcIP = "localhost";
    private static int svcPort = 8000;
    private static NumbersServiceGrpc.NumbersServiceBlockingStub blockingStub;
    private static NumbersServiceGrpc.NumbersServiceStub noBlockStub;
    private static ForumGrpc.ForumBlockingStub forumBlockingStub;
    private static ForumGrpc.ForumStub forumNoBlockStub;

    private static StorageOperations cloudStorageManager;

    // Store active forum subscriptions
    private static final Map<String, ForumMessageStream> activeSubscriptions = new HashMap<>();
    private static String currentUsername = null;

    static void main(String[] args) {
        try {
            if (args.length == 2) {
                svcIP = args[0]; svcPort = Integer.parseInt(args[1]);
            }
            System.out.println("connect to " + svcIP + ":" + svcPort);

            // Initialize Google Cloud Storage
            try {
                Storage storage = StorageOptions.getDefaultInstance().getService();
                cloudStorageManager = new StorageOperations(storage);
                System.out.println("Google Cloud Storage initialized successfully");
            } catch (Exception e) {
                System.out.println("Warning: Google Cloud Storage not available. GCS features will be disabled.");
                System.out.println("Ensure GOOGLE_APPLICATION_CREDENTIALS is set to use GCS features.");
                cloudStorageManager = null;
            }

            // Channels are secure by default (via SSL/TLS).
            // For the example we disable TLS to avoid
            // needing certificates.
            ManagedChannel channel = ManagedChannelBuilder.forAddress(svcIP, svcPort)
                    // Channels are secure by default (via SSL/TLS).
                    // For the example we disable TLS to avoid
                    // needing certificates.
                    .usePlaintext()
                    .build();
            blockingStub = NumbersServiceGrpc.newBlockingStub(channel);
            noBlockStub = NumbersServiceGrpc.newStub(channel);
            forumBlockingStub = ForumGrpc.newBlockingStub(channel);
            forumNoBlockStub = ForumGrpc.newStub(channel);
            // Call service operations for example ping server
            while (true) {
                try {
                    int option = Menu();
                    switch (option) {
                        case 1:
                            isAliveCall();  break;
                        case 2:
                            getNevenNumbersSynchronousCall(); break;
                        case 3:
                            getNevenNumbersAsynchronousCall(); break;
                        case 4:
                            addSequenceOfNumbersCall(); break;
                        case 5:
                            bidirectionalStreamingCall(); break;
                        case 6:
                            getPrimeNumbersAsynchronousCall(); break;
                        case 7:
                            forumSetUsername(); break;
                        case 8:
                            forumSubscribeToTopic(); break;
                        case 9:
                            forumUnsubscribeFromTopic(); break;
                        case 10:
                            forumGetAllTopics(); break;
                        case 11:
                            forumPublishMessage(); break;
                        case 12:
                            forumUploadBlob(); break;
                        case 99:  System.exit(0);
                    }
                } catch (Exception ex) {
                    System.out.println("Execution call Error  !");
                    ex.printStackTrace();
                }
            }
        } catch (Exception ex) {
            System.out.println("Unhandled exception");
            ex.printStackTrace();
        }
    }

    static void isAliveCall() {
        //ping server
        TextMessage reply = blockingStub.isAlive(ProtoVoid.newBuilder().build());
        System.out.println("Ping server:" + reply.getTxt());
    }

    static void getNevenNumbersSynchronousCall() { // get N even numbers
        //Synchronous blocking call
        try {
            int N = Integer.parseInt(read("How many even numbers?", new Scanner(System.in)));
            IntNumber intNumber=IntNumber.newBuilder().setIntnumber(N).build();
            Iterator<IntNumber> iterator = blockingStub.getEvenNumbers(intNumber);
            while (iterator.hasNext()) {
                System.out.println("Another even number: " + iterator.next().getIntnumber());
            }
        } catch(Exception ex) {
            System.out.println("Synchronous call error: "+ex.getMessage());
        }
    }

    static void getNevenNumbersAsynchronousCall() throws InterruptedException { // get N even numbers
        // Asynchronous non-blocking call
        int N = Integer.parseInt(read("How many even numbers?", new Scanner(System.in)));
        EvenNumbersStream evenStream = new EvenNumbersStream();
        noBlockStub.getEvenNumbers(IntNumber.newBuilder().setIntnumber(N).build(), evenStream);
        while (!evenStream.isCompleted()) {
            System.out.println("Continue working until receive all even numbers");
            Thread.sleep(1000); // Simulate processing time (1 seg)
        }
    }

    static void addSequenceOfNumbersCall() {
        // Add sequence of numbers
        int N = Integer.parseInt(read("Enter N?", new Scanner(System.in)));
        StreamObserver<IntNumber> streamNumbers = noBlockStub.addSeqOfNumbers(new StreamObserver<>() {
            @Override
            public void onNext(IntNumber intNumber) {
                System.out.println("Add total: " + intNumber.getIntnumber());
            }

            @Override
            public void onError(Throwable throwable) {
                System.out.println(throwable.getMessage());
            }

            @Override
            public void onCompleted() {
                System.out.println("Add sequence completed");
            }
        });
        for (int i = 1; i <= N; i++) { // send N numbers
            streamNumbers.onNext(IntNumber.newBuilder().setIntnumber(i).build());
            System.out.println("sent number "+i);
        }
        streamNumbers.onCompleted();
        // Note that client has sent all requests, but needs synchronization
        // to terminate after get the final result
    }

    static void bidirectionalStreamingCall() {
        // bidirectional streaming - Do multiple add operations
        StreamObserver<AddOperands> streamDoAddOperations = noBlockStub.multipleAdd(new StreamObserver<>() {
            @Override
            public void onNext(AddResult addResult) {
                System.out.println("Add Result ID(" + addResult.getAddID() + ")=" + addResult.getResult());
            }
            @Override
            public void onError(Throwable throwable) {

                System.out.println("onError:"+throwable.getMessage());
            }
            @Override
            public void onCompleted() {
                System.out.println("Add operations requests completed");
            }
        });
        // Do a sequence of 20 add operations
        for (int i = 0; i < 20; i++) {
            int x = new Random().nextInt(10) + 1;
            int y = new Random().nextInt(10) + 1;
            System.out.println("Call to operation:(" + "ID" + i + "," + x + "," + y + ")");
            AddOperands oper = AddOperands.newBuilder()
                    .setAddID("ID" + i).setOp1(x).setOp2(y)
                    .build();
            streamDoAddOperations.onNext(oper);
        }
        streamDoAddOperations.onCompleted();
        // Note that client has sent all requests, but needs synchronization
        // to terminate after get all results
    }

    static void getPrimeNumbersAsynchronousCall() throws InterruptedException { // get prime numbers from [1, 500]. 5 calls in intervals of 100 asynchronous non-blocking call with IntervalNumbers in the request
        // Asynchronous non-blocking call
        PrimeNumbersStream primeStream = new PrimeNumbersStream();
        for (int i = 0; i < 5; i++) {
            int start = i * 100 + 1;
            int end = (i + 1) * 100;
            System.out.println("Request prime numbers from " + start + " to " + end);
            noBlockStub.findPrimes(IntervalNumbers.newBuilder().setStart(start).setEnd(end).build(), primeStream);
            Thread.sleep(1000); // Simulate processing time (1 seg)
        }
        while (!primeStream.isCompleted()) {
//            System.out.println("Continue working until receive all prime numbers");
            Thread.sleep(1000); // Simulate processing time (1 seg)
        }
    }


    private static int Menu() {
        int op;
        Scanner scan = new Scanner(System.in);
        do {
            System.out.println();
            System.out.println("    MENU");
            System.out.println(" 1 - Case Unary call: server isAlive");
            System.out.println(" 2 - Case server stream: get N even numbers: Synchronous call");
            System.out.println(" 3 - Case server stream: get N even numbers: Asynchronous call");
            System.out.println(" 4 - Case client stream: add sequence of numbers between 1 and N");
            System.out.println(" 5 - Case bidirectional streaming (client and server): multiple add operations)");
            System.out.println(" 6 - Case server stream: get prime numbers from [1, 500]: Asynchronous call");
            System.out.println(" --- FORUM ---");
            System.out.println(" 7 - Forum: Set Username");
            System.out.println(" 8 - Forum: Subscribe to Topic (server streaming)");
            System.out.println(" 9 - Forum: Unsubscribe from Topic");
            System.out.println("10 - Forum: Get All Topics");
            System.out.println("11 - Forum: Publish Message to Topic");
            System.out.println("12 - Forum: Upload Blob to GCS (before publishing)");
            System.out.println("99 - Exit");
            System.out.println();
            System.out.println("Choose an Option?");
            op = scan.nextInt();
        } while (!((op >= 1 && op <= 12) || op == 99));
        return op;
    }

    private static String read(String msg, Scanner input) {
        System.out.println(msg);
        return input.nextLine();
    }

    // ======== FORUM METHODS ========

    static void forumSetUsername() {
        Scanner scan = new Scanner(System.in);
        System.out.print("Enter your username: ");
        currentUsername = scan.nextLine();
        System.out.println("Username set to: " + currentUsername);
    }

    static void forumSubscribeToTopic() throws InterruptedException {
        if (currentUsername == null || currentUsername.isEmpty()) {
            System.out.println("Error: Please set a username first (option 7)");
            return;
        }

        Scanner scan = new Scanner(System.in);
        System.out.print("Enter topic name to subscribe: ");
        String topicName = scan.nextLine();

        if (topicName == null || topicName.isEmpty()) {
            System.out.println("Error: Topic name cannot be empty");
            return;
        }

        // Check if already subscribed
        if (activeSubscriptions.containsKey(topicName)) {
            System.out.println("Error: Already subscribed to topic '" + topicName + "'");
            return;
        }

        // Create stream observer for this subscription
        ForumMessageStream messageStream = new ForumMessageStream(cloudStorageManager);
        activeSubscriptions.put(topicName, messageStream);

        // Subscribe to topic (server streaming)
        SubscribeUnSubscribe request = SubscribeUnSubscribe.newBuilder()
                .setUsrName(currentUsername)
                .setTopicName(topicName)
                .build();

        System.out.println("Subscribing to topic '" + topicName + "'...");
        forumNoBlockStub.topicSubscribe(request, messageStream);
        System.out.println("Subscribed to topic '" + topicName + "' (messages will appear below)");
    }

    static void forumUnsubscribeFromTopic() {
        if (currentUsername == null || currentUsername.isEmpty()) {
            System.out.println("Error: Please set a username first (option 7)");
            return;
        }

        Scanner scan = new Scanner(System.in);
        System.out.print("Enter topic name to unsubscribe: ");
        String topicName = scan.nextLine();

        if (topicName == null || topicName.isEmpty()) {
            System.out.println("Error: Topic name cannot be empty");
            return;
        }

        // Check if subscribed
        if (!activeSubscriptions.containsKey(topicName)) {
            System.out.println("Error: Not subscribed to topic '" + topicName + "'");
            return;
        }

        SubscribeUnSubscribe request = SubscribeUnSubscribe.newBuilder()
                .setUsrName(currentUsername)
                .setTopicName(topicName)
                .build();

        try {
            forumBlockingStub.topicUnSubscribe(request);
            activeSubscriptions.remove(topicName);
            System.out.println("Unsubscribed from topic '" + topicName + "'");
        } catch (Exception e) {
            System.out.println("Error unsubscribing: " + e.getMessage());
        }
    }

    static void forumGetAllTopics() {
        try {
            com.google.protobuf.Empty request = com.google.protobuf.Empty.newBuilder().build();
            ExistingTopics topics = forumBlockingStub.getAllTopics(request);

            System.out.println("\n=== Available Topics ===");
            if (topics.getTopicNameList().isEmpty()) {
                System.out.println("No topics available");
            } else {
                for (String topicName : topics.getTopicNameList()) {
                    boolean isSubscribed = activeSubscriptions.containsKey(topicName);
                    String subscriptionStatus = isSubscribed ? " [SUBSCRIBED]" : "";
                    System.out.println("  - " + topicName + subscriptionStatus);
                }
            }
            System.out.println("=========================\n");
        } catch (Exception e) {
            System.out.println("Error retrieving topics: " + e.getMessage());
        }
    }

    static void forumPublishMessage() {
        if (currentUsername == null || currentUsername.isEmpty()) {
            System.out.println("Error: Please set a username first (option 7)");
            return;
        }

        Scanner scan = new Scanner(System.in);
        System.out.print("Enter topic name: ");
        String topicName = scan.nextLine();

        if (topicName == null || topicName.isEmpty()) {
            System.out.println("Error: Topic name cannot be empty");
            return;
        }

        System.out.print("Enter your message: ");
        String message = scan.nextLine();

        if (message == null || message.isEmpty()) {
            System.out.println("Error: Message cannot be empty");
            return;
        }

        ForumMessage forumMessage = ForumMessage.newBuilder()
                .setFromUser(currentUsername)
                .setTopicName(topicName)
                .setTxtMsg(message)
                .build();

        try {
            com.google.protobuf.Empty response = forumBlockingStub.publishMessage(forumMessage);
            System.out.println("Message published to topic '" + topicName + "'");
        } catch (Exception e) {
            System.out.println("Error publishing message: " + e.getMessage());
        }
    }

    static void forumUploadBlob() {
        if (cloudStorageManager == null) {
            System.out.println("Error: Google Cloud Storage not initialized. Cannot upload blob.");
            System.out.println("Ensure GOOGLE_APPLICATION_CREDENTIALS environment variable is set.");
            return;
        }

        try {
            System.out.println("Uploading blob...");
            cloudStorageManager.uploadBlobToBucketWithPublicAccess();
        } catch (Exception e) {
            System.out.println("Error uploading blob: " + e.getMessage());
        }
    }
}
