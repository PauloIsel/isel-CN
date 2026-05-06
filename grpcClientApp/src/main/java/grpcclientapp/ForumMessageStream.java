package grpcclientapp;

import io.grpc.stub.StreamObserver;
import forum.ForumMessage;

public class ForumMessageStream implements StreamObserver<ForumMessage> {
    StorageOperations storageManager;
    boolean completed = false;
    boolean error = false;

    public ForumMessageStream(StorageOperations storageManager) {
        this.storageManager = storageManager;
    }

    @Override
    public void onNext(ForumMessage message) {
        String fullMessage = message.getTxtMsg();
        String bucketName = null;
        String blobName = null;
        if (fullMessage.contains(";")) {
            String[] parts = fullMessage.split(";");
            if (parts.length >= 3) {
                bucketName = parts[1].trim();
                blobName = parts[2].trim();
            }
        }

        System.out.println("\n[" + message.getFromUser() + "] on [" + message.getTopicName() + "]: " + fullMessage);

        if (bucketName != null && !bucketName.isEmpty() && !blobName.isEmpty()) {
            System.out.println("Blob reference found: gs://" + bucketName + "/" + blobName);
            downloadBlobFromMessage(bucketName, blobName);
        }
    }

    private void downloadBlobFromMessage(String bucketName, String blobName) {
        try {
            String localFilePath = "C:\\Users\\Admin\\Desktop\\CN\\grpcClientApp\\download-blobs\\" + blobName;
            System.out.println("Downloading blob...");
            storageManager.downloadBlobFromBucket(bucketName, blobName, localFilePath);
        } catch (Exception e) {
            System.out.println("Error downloading blob: " + e.getMessage());
            e.printStackTrace();
        }
    }

    @Override
    public void onError(Throwable throwable) {
        System.out.println("Error receiving messages: " + throwable.getMessage());
        error = true;
        completed = true;
    }

    @Override
    public void onCompleted() {
        System.out.println("Subscription completed (unsubscribed from topic)");
        completed = true;
    }

    public boolean isCompleted() {
        return completed;
    }

    public boolean hasError() {
        return error;
    }
}

