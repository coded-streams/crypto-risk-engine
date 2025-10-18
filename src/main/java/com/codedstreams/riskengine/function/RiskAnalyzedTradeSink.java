package com.codedstreams.riskengine.function;


import com.codedstreams.cryptorisk.contracts.schemas.RiskAnalyzedTrade;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroSerializationSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RiskAnalyzedTradeSink {
    private static final Logger log = LoggerFactory.getLogger(RiskAnalyzedTradeSink.class);
    private final ParameterTool params;

    public RiskAnalyzedTradeSink(ParameterTool params) {
        this.params = params;
    }

    public KafkaSink<RiskAnalyzedTrade> createKafkaSink() {
        String topic = params.get("kafka.topic.analyzed.trades", "risk-analyzed-trades");
        String bootstrapServers = params.get("kafka.bootstrap.servers", "kafka-01:29092");
        String schemaRegistryUrl = params.get("schema.registry.url", "http://schemaregistry0-01:8081");

        log.info("Creating RiskAnalyzedTrade sink for topic: {}", topic);

        return KafkaSink.<RiskAnalyzedTrade>builder()
                .setBootstrapServers(bootstrapServers)
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(topic)
                                .setValueSerializationSchema(
                                        ConfluentRegistryAvroSerializationSchema.forSpecific(
                                                RiskAnalyzedTrade.class,
                                                topic + "-value",
                                                schemaRegistryUrl
                                        )
                                )
                                .build()
                )
                .build();
    }
}
