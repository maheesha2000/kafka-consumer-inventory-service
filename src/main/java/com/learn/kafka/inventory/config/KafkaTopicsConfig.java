package com.learn.kafka.inventory.config;

import com.learn.kafka.inventory.event.Topics;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declares topics so Spring's KafkaAdmin creates them on startup if they do not exist.
 * Every service declares the topics it uses, so start order does not matter.
 *
 * The broker has auto.create.topics.enable=false on purpose: in real clusters topics are
 * created deliberately, with a chosen partition count, not by whoever writes first.
 */
@Configuration(proxyBeanMethods = false)
public class KafkaTopicsConfig {

    @Bean
    NewTopic ordersTopic(@Value("${app.topics.partitions:3}") int partitions,
                         @Value("${app.topics.replicas:1}") short replicas) {
        return TopicBuilder.name(Topics.ORDERS).partitions(partitions).replicas(replicas).build();
    }

    /** The DLT needs at least as many partitions: failed records keep their partition number. */
    @Bean
    NewTopic ordersDltTopic(@Value("${app.topics.partitions:3}") int partitions,
                            @Value("${app.topics.replicas:1}") short replicas) {
        return TopicBuilder.name(Topics.ORDERS_DLT).partitions(partitions).replicas(replicas).build();
    }
}
