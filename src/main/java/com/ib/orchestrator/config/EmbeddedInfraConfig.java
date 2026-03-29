package com.ib.orchestrator.config;

import io.confluent.kafka.schemaregistry.rest.SchemaRegistryConfig;
import io.confluent.kafka.schemaregistry.rest.SchemaRegistryRestApplication;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaZKBroker;
import org.springframework.beans.factory.DisposableBean;
import java.util.Properties;

import jakarta.annotation.PostConstruct;

@Configuration
@Profile("local-statemachine")
public class EmbeddedInfraConfig implements DisposableBean {

    private EmbeddedKafkaBroker kafkaBroker;
    private org.eclipse.jetty.server.Server schemaRegistryServer;

    @PostConstruct
    public void startEmbeddedServices() throws Exception {
        System.out.println("Starting Embedded Kafka, Zookeeper, and Schema Registry...");

        // 1. Start Embedded Kafka & Zookeeper
        System.setProperty("spring.kafka.bootstrap-servers", "localhost:9092");
        kafkaBroker = new EmbeddedKafkaZKBroker(1, true, 4)
                .kafkaPorts(9092)
                .zkPort(2181);
        kafkaBroker.afterPropertiesSet();
        
        System.out.println("Embedded Kafka started on localhost:9092.");

        // 2. Start Confluent Schema Registry
        Properties props = new Properties();
        props.put(SchemaRegistryConfig.LISTENERS_CONFIG, "http://0.0.0.0:8084");
        props.put(SchemaRegistryConfig.KAFKASTORE_BOOTSTRAP_SERVERS_CONFIG, "PLAINTEXT://localhost:9092");
        props.put(SchemaRegistryConfig.KAFKASTORE_TOPIC_CONFIG, "_schemas");
        props.put(SchemaRegistryConfig.HOST_NAME_CONFIG, "localhost");

        SchemaRegistryConfig config = new SchemaRegistryConfig(props);
        SchemaRegistryRestApplication schemaRegistryApp = new SchemaRegistryRestApplication(config);
        schemaRegistryServer = schemaRegistryApp.createServer();
        schemaRegistryServer.start();
        
        System.out.println("Embedded Schema Registry started on http://localhost:8084");
    }

    @Override
    public void destroy() throws Exception {
        if (schemaRegistryServer != null) {
            schemaRegistryServer.stop();
        }
        if (kafkaBroker != null) {
            kafkaBroker.destroy();
        }
    }

    // --- Automatically create topics on startup ---

    @Bean
    public NewTopic startReq() {
        return TopicBuilder.name("dev-ib-platform-start-orchestrator-request-country").partitions(4).replicas(1).build();
    }
    @Bean
    public NewTopic resumeReq() {
        return TopicBuilder.name("dev-ib-platform-resume-orchestrator-request-country").partitions(4).replicas(1).build();
    }
    @Bean
    public NewTopic deliveryReq() {
        return TopicBuilder.name("dev-ib-platform-delivery-orchestrator-request-country").partitions(4).replicas(1).build();
    }
    @Bean
    public NewTopic initReq() {
        return TopicBuilder.name("dev-ib-platform-init-orchestrator-request-country").partitions(4).replicas(1).build();
    }
    @Bean
    public NewTopic startRes() {
        return TopicBuilder.name("dev-ib-platform-start-orchestrator-response-country").partitions(2).replicas(1).build();
    }
    @Bean
    public NewTopic resumeRes() {
        return TopicBuilder.name("dev-ib-platform-resume-orchestrator-response-country").partitions(2).replicas(1).build();
    }
    @Bean
    public NewTopic deliveryRes() {
        return TopicBuilder.name("dev-ib-platform-delivery-orchestrator-response-country").partitions(3).replicas(1).build();
    }
    @Bean
    public NewTopic initRes() {
        return TopicBuilder.name("dev-ib-platform-init-orchestrator-response-country").partitions(3).replicas(1).build();
    }
    @Bean
    public NewTopic eventTracing() {
        return TopicBuilder.name("dev-ib-platform-event-tracing-country").partitions(5).replicas(1).build();
    }
}
