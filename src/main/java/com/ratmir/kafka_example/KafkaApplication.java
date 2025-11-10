package com.ratmir.kafka_example;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

@Slf4j
@SpringBootApplication
public class KafkaApplication {

	private static final String TOPIC = "sandbox";

	public static void main(String[] args) {
		SpringApplication.run(KafkaApplication.class, args);
	}

	@Bean
	CommandLineRunner commandLineRunner(KafkaTemplate<String, String> kafkaTemplate) {
		return args -> {

			new Thread(() -> {
				for (int i = 0; i < 1000; i++) {
                    SendResult<String, String> sendResult = null;
                    try {
                        sendResult = kafkaTemplate.send(TOPIC, 0, "key-0", "Message from partition-0").get();
                    } catch (InterruptedException | ExecutionException e) {
                        throw new RuntimeException(e);
                    }
                    log.info("Sent result: {}", sendResult);

                    try {
                        Thread.sleep(3000);
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                }
			}).start();

			new Thread(() -> {
				for (int i = 0; i < 1000; i++) {
                    SendResult<String, String> sendResult = null;
                    try {
                        sendResult = kafkaTemplate.send(TOPIC, 1, "key-1", "Message from partition-1").get();
                    } catch (InterruptedException | ExecutionException e) {
                        throw new RuntimeException(e);
                    }
                    log.info("Sent result: {}", sendResult);

					try {
						Thread.sleep(5000);
					} catch (InterruptedException e) {
						throw new RuntimeException(e);
					}
				}
			}).start();

			new Thread(() -> {
				for (int i = 0; i < 1000; i++) {
                    SendResult<String, String> sendResult = null;
                    try {
                        sendResult = kafkaTemplate.send(TOPIC, 2, "key-2", "Message from partition-2").get();
                    } catch (InterruptedException | ExecutionException e) {
                        throw new RuntimeException(e);
                    }
                    log.info("Sent result: {}", sendResult);

					try {
						Thread.sleep(7000);
					} catch (InterruptedException e) {
						throw new RuntimeException(e);
					}
				}
			}).start();
		};
	}
}
