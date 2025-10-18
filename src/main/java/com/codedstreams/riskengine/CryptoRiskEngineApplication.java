package com.codedstreams.riskengine;

import com.codedstreams.cryptorisk.contracts.schemas.CryptoTrade;
import com.codedstreams.cryptorisk.contracts.schemas.RiskAlert;
import com.codedstreams.cryptorisk.contracts.schemas.RiskAnalyzedTrade;
import com.codedstreams.riskengine.config.FlinkConfig;
import com.codedstreams.riskengine.config.MinioConfig;
import com.codedstreams.riskengine.function.TradeRiskAnalyzer;
import com.codedstreams.riskengine.function.RiskAlertFunction;
import com.codedstreams.riskengine.function.AlertSink;
import com.codedstreams.riskengine.function.RiskAnalyzedTradeSink;
import com.codedstreams.riskengine.pattern.*;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.cep.CEP;
import org.apache.flink.cep.PatternStream;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Map;

public class CryptoRiskEngineApplication {

    private static final Logger log = LoggerFactory.getLogger(CryptoRiskEngineApplication.class);

    public static void main(String[] args) throws Exception {
        // Parse parameters
        final ParameterTool params = ParameterTool.fromArgs(args);

        log.info("Starting Crypto Risk Control Engine...");

        // Setup Minio buckets for checkpointing
        MinioConfig.setupMinioBuckets(params);

        // Create Flink execution environment
        StreamExecutionEnvironment env = FlinkConfig.createExecutionEnvironment(params);

//        FlinkConfig.configureCheckpointing(env, params);
//        FlinkConfig.configureStateBackend(env, params);
//
//        // Verify MinIO configuration
//        verifyMinioConfiguration();
        String checkpointPath = params.get("checkpoint.path", "file:///tmp/flink-checkpoints");
        env.getCheckpointConfig().setCheckpointStorage(checkpointPath);

        // Rest of your configuration...
        log.info("Configured LOCAL checkpointing with path: {}", checkpointPath);

        // Create trade stream from Kafka with Avro deserialization
        DataStream<CryptoTrade> tradeStream = createTradeStream(env, params);

        // Apply real-time risk analysis to every trade
        SingleOutputStreamOperator<RiskAnalyzedTrade> analyzedTrades = tradeStream
                .keyBy(trade -> trade.getUserId().toString())
                .process(new TradeRiskAnalyzer());

        // Apply CEP patterns for complex event detection
        applyRiskPatterns(analyzedTrades, params);

        // Send analyzed trades to Kafka for downstream consumption
        analyzedTrades.sinkTo(new RiskAnalyzedTradeSink(params).createKafkaSink());

        // Execute the job
        env.execute("Crypto Trading Risk Control Engine");

        log.info("Risk Control Engine started successfully");
    }

    private static DataStream<CryptoTrade> createTradeStream(
            StreamExecutionEnvironment env, ParameterTool params) {

        String topic = params.get("kafka.topic.trades", "crypto-trades");
        String groupId = params.get("kafka.group.id", "risk-control-engine");
        String schemaRegistryUrl = params.get("schema.registry.url", "http://schemaregistry0-01:8081");

        KafkaSource<CryptoTrade> source = KafkaSource.<CryptoTrade>builder()
                .setBootstrapServers(params.get("kafka.bootstrap.servers", "kafka-01:29092"))
                .setTopics(topic)
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(
                        ConfluentRegistryAvroDeserializationSchema.forSpecific(
                                CryptoTrade.class,
                                schemaRegistryUrl
                        )
                )
                .build();

        return env.fromSource(
                source,
                WatermarkStrategy.<CryptoTrade>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                        .withTimestampAssigner((event, timestamp) -> event.getTimestamp()),
                "Kafka Trade Source"
        ).keyBy(trade -> trade.getUserId().toString());
    }

    private static void applyRiskPatterns(DataStream<RiskAnalyzedTrade> analyzedTrades, ParameterTool params) {
        // Extract the original trade for CEP pattern matching
        DataStream<CryptoTrade> tradeStreamForCEP = analyzedTrades
                .map(analyzedTrade -> analyzedTrade.getOriginalTrade())
                .returns(CryptoTrade.class);

        // Volume Spike Detection
        PatternStream<CryptoTrade> volumeSpikeStream = CEP.pattern(
                tradeStreamForCEP.keyBy(trade -> trade.getUserId().toString()),
                VolumeSpikePattern.detectVolumeSpike(
                        Time.minutes(params.getInt("volume.spike.window.minutes", 2)),
                        params.getDouble("volume.spike.threshold", 1.5)
                )
        );

        // Wash Trading Detection
        PatternStream<CryptoTrade> washTradingStream = CEP.pattern(
                tradeStreamForCEP.keyBy(trade -> trade.getUserId().toString()),
                WashTradingPattern.detectWashTrading(
                        Time.minutes(params.getInt("wash.trading.window.minutes", 1)),
                        params.getDouble("wash.trading.quantity.tolerance", 0.1)
                )
        );

        // Large Order Detection
        PatternStream<CryptoTrade> largeOrderStream = CEP.pattern(
                tradeStreamForCEP.keyBy(trade -> trade.getUserId().toString()),
                LargeOrderPattern.detectLargeOrders(getSymbolThresholds(params))
        );

        // Flash Crash Detection
        PatternStream<CryptoTrade> flashCrashStream = CEP.pattern(
                tradeStreamForCEP.keyBy(trade -> trade.getSymbol().toString()),
                FlashCrashPattern.detectFlashCrash(
                        Time.minutes(params.getInt("flash.crash.window.minutes", 5))
                )
        );

        // Process all pattern matches
        DataStream<RiskAlert> volumeAlerts = volumeSpikeStream
                .process(new RiskAlertFunction("VOLUME_SPIKE"));

        DataStream<RiskAlert> washTradingAlerts = washTradingStream
                .process(new RiskAlertFunction("WASH_TRADING"));

        DataStream<RiskAlert> largeOrderAlerts = largeOrderStream
                .process(new RiskAlertFunction("LARGE_ORDER"));

        DataStream<RiskAlert> flashCrashAlerts = flashCrashStream
                .process(new RiskAlertFunction("FLASH_CRASH"));

        // Combine all alerts
        DataStream<RiskAlert> allAlerts = volumeAlerts
                .union(washTradingAlerts, largeOrderAlerts, flashCrashAlerts);

        // Send alerts to Kafka
        allAlerts.sinkTo(new AlertSink(params).createKafkaSink());

        // Print for debugging (remove in production)
        if (params.getBoolean("debug.print.alerts", false)) {
            allAlerts.print();
        }

        if (params.getBoolean("debug.print.analyzed.trades", false)) {
            analyzedTrades.print();
        }
    }

    private static Map<String, Double> getSymbolThresholds(ParameterTool params) {
        return Map.of(
                "BTC/USDT", params.getDouble("threshold.btc", 500000.0),
                "ETH/USDT", params.getDouble("threshold.eth", 250000.0),
                "SOL/USDT", params.getDouble("threshold.sol", 100000.0),
                "ADA/USDT", params.getDouble("threshold.ada", 50000.0),
                "DOT/USDT", params.getDouble("threshold.dot", 75000.0)
        );
    }

    private static void verifyMinioConfiguration() {
        try {
            log.info("=== Verifying MinIO Configuration ===");
            log.info("s3.endpoint: {}", System.getProperty("s3.endpoint"));
            log.info("s3.access-key: {}", System.getProperty("s3.access-key"));
            log.info("s3.path-style-access: {}", System.getProperty("s3.path-style-access"));
            log.info("MinIO configuration verified");
        } catch (Exception e) {
            log.error("MinIO configuration verification failed", e);
        }
    }
}