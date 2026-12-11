package com.learn.kafka.inventory;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ContainerCustomizer;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;

@Configuration(proxyBeanMethods = false)
public class KafkaErrorHandlingConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaErrorHandlingConfig.class);

    /**
     * BLOCKING retries: the failing record is retried in place (same partition, same thread),
     * so records behind it WAIT. Ordering is kept, but one bad record slows the partition.
     * After the retries the record is published to orders-dlt and the consumer moves on.
     *
     * Spring Boot picks up this bean and applies it to every @KafkaListener.
     */
    @Bean
    DefaultErrorHandler errorHandler(ProducerFactory<Object, Object> producerFactory,
                                     @Value("${app.retry.interval-ms:1000}") long intervalMs,
                                     @Value("${app.retry.max-attempts:3}") long maxRetries) {
        // Records that failed JSON deserialization only have raw bytes, so they need a
        // byte[] serializer. Everything else is re-serialized as JSON.
        KafkaTemplate<Object, Object> jsonTemplate = new KafkaTemplate<>(producerFactory);
        KafkaTemplate<Object, Object> bytesTemplate = new KafkaTemplate<>(producerFactory,
                Map.of(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class));
        Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
        templates.put(byte[].class, bytesTemplate);
        templates.put(Object.class, jsonTemplate);

        var recoverer = new DeadLetterPublishingRecoverer(templates);
        var handler = new DefaultErrorHandler(recoverer, new FixedBackOff(intervalMs, maxRetries));

        // Retrying bad data is pointless: skip the retries and go straight to the DLT.
        // (DeserializationException is already in Spring's not-retryable list.)
        handler.addNotRetryableExceptions(InvalidOrderException.class);
        handler.setRetryListeners((record, ex, attempt) ->
                log.warn("Retry {} for partition={} offset={}: {}", attempt, record.partition(), record.offset(),
                        rootMessage(ex)));
        return handler;
    }

    /** Logs every rebalance, so you can watch partitions move between consumers. */
    @Bean
    ContainerCustomizer<Object, Object, ConcurrentMessageListenerContainer<Object, Object>> rebalanceLogger() {
        return container -> container.getContainerProperties().setConsumerRebalanceListener(
                new ConsumerAwareRebalanceListener() {
                    @Override
                    public void onPartitionsRevokedBeforeCommit(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
                        if (!partitions.isEmpty()) {
                            log.info("REBALANCE [{}] revoked {}", container.getListenerId(), partitions);
                        }
                    }

                    @Override
                    public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
                        log.info("REBALANCE [{}] assigned {}", container.getListenerId(), partitions);
                    }
                });
    }

    private static String rootMessage(Throwable ex) {
        Throwable t = ex;
        while (t.getCause() != null) {
            t = t.getCause();
        }
        return t.getMessage();
    }
}
