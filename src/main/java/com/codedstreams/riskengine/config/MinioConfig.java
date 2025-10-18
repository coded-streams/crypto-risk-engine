package com.codedstreams.riskengine.config;

import io.minio.BucketExistsArgs;
import io.minio.MakeBucketArgs;
import io.minio.MinioClient;
import org.apache.flink.api.java.utils.ParameterTool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class MinioConfig {
    private static final Logger log = LoggerFactory.getLogger(MinioConfig.class);

    public static void setupMinioBuckets(ParameterTool params) {
        try {
            MinioClient minioClient = createMinioClient(params);

            // Create checkpoint bucket
            String checkpointBucket = params.get("minio.checkpoint.bucket", "flink-checkpoints");
            ensureBucketExists(minioClient, checkpointBucket);

            // Create state bucket
            String stateBucket = params.get("minio.state.bucket", "flink-state");
            ensureBucketExists(minioClient, stateBucket);

            log.info("Minio buckets configured successfully");

        } catch (Exception e) {
            log.error("Failed to setup Minio buckets", e);
            throw new RuntimeException("Minio configuration failed", e);
        }
    }

    private static MinioClient createMinioClient(ParameterTool params) {
        return MinioClient.builder()
                .endpoint(params.get("minio.endpoint", "http://minio:9000"))
                .credentials(
                        params.get("minio.access.key", "minio"),
                        params.get("minio.secret.key", "minio123")
                )
                .build();
    }

    private static void ensureBucketExists(MinioClient minioClient, String bucketName) throws Exception {
        boolean exists = minioClient.bucketExists(BucketExistsArgs.builder()
                .bucket(bucketName)
                .build());

        if (!exists) {
            minioClient.makeBucket(MakeBucketArgs.builder()
                    .bucket(bucketName)
                    .build());
            log.info("Created Minio bucket: {}", bucketName);
        } else {
            log.info("Minio bucket already exists: {}", bucketName);
        }
    }
}
