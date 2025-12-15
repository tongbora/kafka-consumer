package com.tongbora.kafkaconsumer;

import com.tongbora.kafkaconsumer.domain.UserEvent;
import org.springframework.stereotype.Component;

@Component
public class KafkaListener {

    @org.springframework.kafka.annotation.KafkaListener(topics = "user-topic", groupId = "my-group")
    public void listener(UserEvent message) {
        if (message == null) {
            System.out.println("Received null payload");
            return;
        }
        System.out.println("Received message: " + message.getName());
    }
}