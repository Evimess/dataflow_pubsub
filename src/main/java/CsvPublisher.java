import com.google.api.core.ApiFuture;
import com.google.cloud.pubsub.v1.Publisher;
import com.google.protobuf.ByteString;
import com.google.pubsub.v1.PubsubMessage;
import com.google.pubsub.v1.TopicName;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;

import java.io.File;
import java.io.FileReader;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

public class CsvPublisher {

    public static void main(String[] args) throws Exception {
        Properties config = loadConfig("config.properties");
        String PROJECT_ID = config.getProperty("projectId");
        String TOPIC_ID = config.getProperty("topicId");
        String SOURCE_FOLDER = config.getProperty("sourceFolder");
        
        System.out.println("Target Project: " + PROJECT_ID);
        System.out.println("Target Topic: " + TOPIC_ID);
        System.out.println("Source Folder: " + SOURCE_FOLDER);

        TopicName topicName = TopicName.of(PROJECT_ID, TOPIC_ID);
        Publisher publisher = null;

        try {
            publisher = Publisher.newBuilder(topicName).build();
            File folder = new File(SOURCE_FOLDER);
            File[] files = folder.listFiles((dir, name) -> name.endsWith(".csv"));

            if (files == null || files.length == 0) {
                System.out.println("No CSV files found in " + SOURCE_FOLDER);
                return;
            }
            File[] sample = new File[1];
            sample[0] = files[0];
            int totalMessages = 0;
            List<ApiFuture<String>> futures = new ArrayList<>();

            for (File file : sample) {
                System.out.println("Processing file: " + file.getName());
                
                try (FileReader reader = new FileReader(file);
                     CSVParser csvParser = new CSVParser(reader, CSVFormat.DEFAULT.withFirstRecordAsHeader())) {

                    for (CSVRecord record : csvParser) {
                        try {
                            String date = record.get(0);
                            String tradingClass = record.get(1);
                            String time = record.get(2);
                            String infoString = record.get(3);

                            String payload = String.format(
                                "{\"date\":\"%s\", \"tradingClass\":\"%s\", \"time\":\"%s\", \"info\":%s}", 
                                date, tradingClass, time, infoString
                            );

                            ByteString data = ByteString.copyFromUtf8(payload);
                            PubsubMessage pubsubMessage = PubsubMessage.newBuilder().setData(data).build();
                            
                            // Add to the list of things to wait for
                            futures.add(publisher.publish(pubsubMessage));
                            totalMessages++;

                            if (totalMessages % 1000 == 0) {
                                System.out.println("Queued " + totalMessages + " messages...");
                            }
                        } catch (Exception rowEx) {
                            // Skip bad rows but don't stop
                            continue;
                        }
                    }
                } catch (Exception e) {
                    System.err.println("Error reading file " + file.getName() + ": " + e.getMessage());
                }
            }
            
            System.out.println("All messages queued. Now uploading " + totalMessages + " messages to Cloud...");
            
            // --- CRITICAL FIX: WAIT FOR UPLOAD ---
            // We loop through every future to ensure it actually succeeded.
            // If we don't do this, the program exits before sending.
            int successCount = 0;
            for (ApiFuture<String> future : futures) {
                try {
                    future.get(); // This BLOCKS until the message is sent
                    successCount++;
                } catch (Exception e) {
                    System.err.println("Error sending message: " + e.getMessage());
                }
            }
            System.out.println("Successfully published " + successCount + " / " + totalMessages + " messages.");
            // -------------------------------------

        } finally {
            if (publisher != null) {
                publisher.shutdown();
                // Wait up to 1 minute for the connection to close cleanly
                publisher.awaitTermination(1, TimeUnit.MINUTES);
            }
        }
    }

    private static Properties loadConfig(String filename) {
        Properties props = new Properties();
        // Try loading from classpath
        try (InputStream input = CsvPublisher.class.getClassLoader().getResourceAsStream(filename)) {
            if (input == null) {
                // If classpath fails, try local file system (useful if running from IDE root)
                throw new RuntimeException("Sorry, unable to find " + filename);
            }
            props.load(input);
            return props;
        } catch (IOException ex) {
            throw new RuntimeException("Error loading configuration", ex);
        }
    }
}