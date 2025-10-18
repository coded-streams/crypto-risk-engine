package com.codedstreams.riskengine.function;


import com.codedstreams.cryptorisk.contracts.schemas.RiskAlert;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroSerializationSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class AlertSink {
    private static final Logger log = LoggerFactory.getLogger(AlertSink.class);
    private final ParameterTool params;

    public AlertSink(ParameterTool params) {
        this.params = params;
    }

    public KafkaSink<RiskAlert> createKafkaSink() {
        String topic = params.get("kafka.topic.alerts", "risk-alerts");
        String bootstrapServers = params.get("kafka.bootstrap.servers", "kafka-01:29092");
        String schemaRegistryUrl = params.get("schema.registry.url", "http://schemaregistry0-01:8081");

        return KafkaSink.<RiskAlert>builder()
                .setBootstrapServers(bootstrapServers)
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(topic)
                                .setValueSerializationSchema(
                                        ConfluentRegistryAvroSerializationSchema.forSpecific(
                                                RiskAlert.class,
                                                topic + "-value",
                                                schemaRegistryUrl
                                        )
                                )
                                .build()
                )
                .build();
    }
}