package com.codedstreams.riskengine.function;

import com.codedstreams.cryptorisk.contracts.schemas.CryptoTrade;
import com.codedstreams.cryptorisk.contracts.schemas.RiskAlert;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.cep.functions.PatternProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.UUID;

public class RiskAlertFunction extends PatternProcessFunction<CryptoTrade, RiskAlert> {
    private static final Logger log = LoggerFactory.getLogger(RiskAlertFunction.class);

    private final String patternType;

    public RiskAlertFunction(String patternType) {
        this.patternType = patternType;
    }

    @Override
    public void processMatch(
            Map<String, List<CryptoTrade>> pattern,
            Context ctx,
            Collector<RiskAlert> out) throws Exception {

        try {
            RiskAlert alert = createRiskAlert(pattern);
            out.collect(alert);
            log.warn("Risk Alert Generated: {} for user: {}", patternType, extractUserId(pattern));
        } catch (Exception e) {
            log.error("Error creating risk alert for pattern: {}", patternType, e);
            // You can also send to side output for failed alerts
            ctx.output(getSideOutputTag(), pattern);
        }
    }

    private RiskAlert createRiskAlert(Map<String, List<CryptoTrade>> pattern) {
        String userId = extractUserId(pattern);

        return RiskAlert.newBuilder()
                .setAlertId(UUID.randomUUID().toString())
                .setTimestamp(System.currentTimeMillis())
                .setSeverity(com.codedstreams.cryptorisk.contracts.schemas.AlertSeverity.HIGH)
                .setPatternType(patternType)
                .setUserId(userId)
                .setCustomerId("CUST_" + userId)
                .setDescription(generateAlertDescription(pattern))
                .setRecommendedAction(generateRecommendedAction())
                .setTriggeredEvents(extractEventDetails(pattern))
                .setAcknowledged(false)
                .setMetadata(generateMetadata(pattern))
                .build();
    }

    private String extractUserId(Map<String, List<CryptoTrade>> pattern) {
        if (pattern != null && !pattern.isEmpty()) {
            List<CryptoTrade> events = pattern.values().iterator().next();
            if (events != null && !events.isEmpty()) {
                return events.get(0).getUserId().toString();
            }
        }
        return "UNKNOWN_USER";
    }

    private String generateAlertDescription(Map<String, List<CryptoTrade>> pattern) {
        switch (patternType) {
            case "VOLUME_SPIKE":
                return "User exhibited abnormal trading volume spike within short period";
            case "WASH_TRADING":
                return "Potential wash trading detected with rapid buy-sell cycles";
            case "LARGE_ORDER":
                return "Unusually large order detected exceeding risk thresholds";
            case "FLASH_CRASH":
                return "Potential flash crash pattern detected with rapid price movements";
            default:
                return "Suspicious trading pattern detected";
        }
    }

    private String generateRecommendedAction() {
        switch (patternType) {
            case "VOLUME_SPIKE":
                return "Temporarily limit user's trading limits and require manual review";
            case "WASH_TRADING":
                return "Freeze account for investigation and report to compliance";
            case "LARGE_ORDER":
                return "Review order legitimacy and consider partial execution";
            case "FLASH_CRASH":
                return "Monitor market closely and consider circuit breaker activation";
            default:
                return "Review user activity and apply appropriate risk controls";
        }
    }

    private Map<CharSequence, CharSequence> extractEventDetails(Map<String, List<CryptoTrade>> pattern) {
        Map<CharSequence, CharSequence> details = new java.util.HashMap<>();

        pattern.forEach((key, events) -> {
            if (events != null && !events.isEmpty()) {
                CryptoTrade event = events.get(0);
                details.put(key, String.format("Trade %s: %s %s %.2f @ %.2f",
                        event.getTradeId(), event.getSide(), event.getSymbol(),
                        event.getQuantity(), event.getPrice()));
            }
        });

        return details;
    }

    private Map<CharSequence, CharSequence> generateMetadata(Map<String, List<CryptoTrade>> pattern) {
        Map<CharSequence, CharSequence> metadata = new java.util.HashMap<>();
        metadata.put("pattern_detected_at", java.time.Instant.now().toString());
        metadata.put("events_count", String.valueOf(pattern.values().stream().mapToInt(List::size).sum()));
        metadata.put("engine_version", "1.0.0");
        return metadata;
    }

    // Side output for failed pattern processing
    public OutputTag<Map<String, List<CryptoTrade>>> getSideOutputTag() {
        return new OutputTag<Map<String, List<CryptoTrade>>>("failed-alerts") {};
    }

    // For type information
    public static TypeInformation<RiskAlert> getOutputType() {
        return TypeInformation.of(RiskAlert.class);
    }
}