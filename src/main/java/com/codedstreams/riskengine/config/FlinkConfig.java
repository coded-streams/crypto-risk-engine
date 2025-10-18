package com.codedstreams.riskengine.config;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.contrib.streaming.state.RocksDBStateBackend;
import org.apache.flink.runtime.state.StateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class FlinkConfig {

    private static final Logger log = LoggerFactory.getLogger(FlinkConfig.class);

    public static StreamExecutionEnvironment createExecutionEnvironment(ParameterTool params) {
        // CONFIGURE MINIO FOR FLINK S3 FILESYSTEM - THIS IS CRITICAL
        configureMinioForFlink(params);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(params.getInt("parallelism", 2));
        return env;
    }

    private static void configureMinioForFlink(ParameterTool params) {
        try {
            String endpoint = params.get("minio.endpoint", "http://minio:9000");
            String accessKey = params.get("minio.access.key", "minio");
            String secretKey = params.get("minio.secret.key", "minio123");

            // Set system properties for Flink S3 filesystem
            System.setProperty("s3.endpoint", endpoint);
            System.setProperty("s3.path-style-access", "true");
            System.setProperty("s3.access-key", accessKey);
            System.setProperty("s3.secret-key", secretKey);

            // Also set AWS properties to prevent AWS credential chain
            System.setProperty("aws.accessKeyId", accessKey);
            System.setProperty("aws.secretAccessKey", secretKey);

            log.info("=== Flink S3 Configuration for MinIO ===");
            log.info("S3 Endpoint: {}", endpoint);
            log.info("S3 Access Key: {}", accessKey);
            log.info("S3 Path Style Access: true");

            // Test configuration
            testS3Configuration();

        } catch (Exception e) {
            log.error("Failed to configure Flink for MinIO", e);
            throw new RuntimeException("Flink MinIO configuration failed", e);
        }
    }

    private static void testS3Configuration() {
        try {
            // Test if S3 filesystem can be initialized
            org.apache.flink.core.fs.Path testPath = new org.apache.flink.core.fs.Path("s3://flink-checkpoints/test");
            org.apache.flink.core.fs.FileSystem fs = testPath.getFileSystem();
            log.info("✅ S3 Filesystem configured successfully: {}", fs.getClass().getName());
        } catch (Exception e) {
            log.error("❌ S3 Filesystem configuration failed", e);
            throw new RuntimeException("S3 filesystem test failed - check MinIO configuration", e);
        }
    }

    public static void configureCheckpointing(StreamExecutionEnvironment env, ParameterTool params) {
        long checkpointInterval = params.getLong("checkpoint.interval.ms", 30000L);
        env.enableCheckpointing(checkpointInterval);

        env.getCheckpointConfig().setCheckpointingMode(
                CheckpointingMode.valueOf(params.get("checkpoint.mode", "EXACTLY_ONCE"))
        );

        String checkpointPath = params.get("checkpoint.path", "s3://flink-checkpoints/risk-engine");
        env.getCheckpointConfig().setCheckpointStorage(checkpointPath);

        env.getCheckpointConfig().setCheckpointTimeout(
                params.getLong("checkpoint.timeout.ms", 600000L)
        );

        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(
                params.getLong("checkpoint.min-pause.ms", 5000L)
        );

        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        env.getCheckpointConfig().setTolerableCheckpointFailureNumber(2);

        log.info("Configured checkpointing with path: {}", checkpointPath);
    }

    public static void configureStateBackend(StreamExecutionEnvironment env, ParameterTool params) throws Exception {
        boolean useRocksDB = params.getBoolean("state.backend.rocksdb", true);

        if (useRocksDB) {
            String stateBackendPath = params.get("state.backend.path", "s3://flink-state/risk-engine");

            RocksDBStateBackend rocksDBStateBackend = new RocksDBStateBackend(stateBackendPath, true);
            env.setStateBackend((StateBackend) rocksDBStateBackend);

            log.info("Configured RocksDB state backend with path: {}", stateBackendPath);
        }
    }
}