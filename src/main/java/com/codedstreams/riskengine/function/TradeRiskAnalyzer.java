package com.codedstreams.riskengine.function;

import com.codedstreams.cryptorisk.contracts.schemas.*;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;

public class TradeRiskAnalyzer extends KeyedProcessFunction<String, CryptoTrade, RiskAnalyzedTrade> {
    private static final Logger log = LoggerFactory.getLogger(TradeRiskAnalyzer.class);

    private transient ValueState<UserTradingProfile> userProfileState;
    private transient ValueState<Map<String, Double>> symbolVolumeState;

    @Override
    public void open(Configuration parameters) {
        ValueStateDescriptor<UserTradingProfile> profileDescriptor =
                new ValueStateDescriptor<>("userTradingProfile", UserTradingProfile.class);
        userProfileState = getRuntimeContext().getState(profileDescriptor);

        // Fixed: Use TypeInformation for generic Map type
        ValueStateDescriptor<Map<String, Double>> volumeDescriptor =
                new ValueStateDescriptor<>(
                        "symbolVolumeState",
                        TypeInformation.of(new TypeHint<Map<String, Double>>() {})
                );
        symbolVolumeState = getRuntimeContext().getState(volumeDescriptor);
    }

    @Override
    public void processElement(
            CryptoTrade trade,
            Context ctx,
            Collector<RiskAnalyzedTrade> out) throws Exception {

        long startTime = System.currentTimeMillis();

        try {
            // Update user profile
            UserTradingProfile profile = updateUserProfile(trade);

            // Perform comprehensive risk analysis
            RiskAnalyzedTrade analyzedTrade = analyzeTradeRisk(trade, profile, startTime);

            out.collect(analyzedTrade);

            log.debug("Risk analysis completed for trade {} in {}ms",
                    trade.getTradeId(), System.currentTimeMillis() - startTime);

        } catch (Exception e) {
            log.error("Error analyzing trade risk for trade: {}", trade.getTradeId(), e);
            // Emit a fallback analyzed trade with error indication
            out.collect(createErrorAnalyzedTrade(trade, e.getMessage(), startTime));
        }
    }

    private UserTradingProfile updateUserProfile(CryptoTrade trade) throws Exception {
        UserTradingProfile current = userProfileState.value();
        if (current == null) {
            current = UserTradingProfile.newBuilder()
                    .setUserId(trade.getUserId())
                    .setDailyTradeCount(0)
                    .setTotalDailyVolume(0.0)
                    .setAverageTradeSize(0.0)
                    .setRiskTier(RiskTier.LOW)
                    .setIsNewUser(true)
                    .setPreviousViolations(0)
                    .build();
        }

        // Update profile with new trade
        UserTradingProfile updated = UserTradingProfile.newBuilder()
                .setUserId(current.getUserId())
                .setDailyTradeCount(current.getDailyTradeCount() + 1)
                .setTotalDailyVolume(current.getTotalDailyVolume() + trade.getNotional())
                .setAverageTradeSize(calculateAverageTradeSize(current, trade))
                .setRiskTier(calculateRiskTier(current))
                .setIsNewUser(current.getIsNewUser())
                .setPreviousViolations(current.getPreviousViolations())
                .build();

        userProfileState.update(updated);
        return updated;
    }

    private RiskAnalyzedTrade analyzeTradeRisk(CryptoTrade trade, UserTradingProfile profile, long startTime) {
        VolumeAnalysis volumeAnalysis = analyzeVolume(trade, profile);
        BehavioralAnalysis behavioralAnalysis = analyzeBehavior(trade, profile);
        MarketImpactAnalysis marketImpactAnalysis = analyzeMarketImpact(trade);

        List<CharSequence> triggeredPatterns = detectTriggeredPatterns(trade, volumeAnalysis, behavioralAnalysis, marketImpactAnalysis);
        List<ComplianceFlag> complianceFlags = checkCompliance(trade, profile);
        List<RiskMitigationAction> mitigationActions = determineMitigationActions(triggeredPatterns, complianceFlags);

        double riskScore = calculateOverallRiskScore(volumeAnalysis, behavioralAnalysis, marketImpactAnalysis);
        RiskLevel finalRiskLevel = determineRiskLevel(riskScore);

        return RiskAnalyzedTrade.newBuilder()
                .setOriginalTrade(trade)
                .setAnalysisTimestamp(System.currentTimeMillis())
                .setRiskScore(riskScore)
                .setFinalRiskLevel(finalRiskLevel)
                .setTriggeredPatterns(triggeredPatterns)
                .setVolumeAnalysis(volumeAnalysis)
                .setBehavioralAnalysis(behavioralAnalysis)
                .setMarketImpactAnalysis(marketImpactAnalysis)
                .setUserRiskProfile(profile)
                .setComplianceFlags(complianceFlags)
                .setRiskMitigationActions(mitigationActions)
                .setAnalyticsMetadata(createAnalyticsMetadata(startTime))
                .setAdditionalContext(createAdditionalContext(trade))
                .build();
    }

    private RiskAnalyzedTrade createErrorAnalyzedTrade(CryptoTrade trade, String errorMessage, long startTime) {
        return RiskAnalyzedTrade.newBuilder()
                .setOriginalTrade(trade)
                .setAnalysisTimestamp(System.currentTimeMillis())
                .setRiskScore(1.0) // Maximum risk score for errors
                .setFinalRiskLevel(RiskLevel.CRITICAL)
                .setTriggeredPatterns(Arrays.asList("ANALYSIS_ERROR"))
                .setVolumeAnalysis(VolumeAnalysis.newBuilder()
                        .setIsVolumeSpike(false)
                        .setVolumePercentile(0.0)
                        .setNotionalAmount(trade.getNotional())
                        .setSymbolVolumeZScore(0.0)
                        .build())
                .setBehavioralAnalysis(BehavioralAnalysis.newBuilder()
                        .setIsWashTrading(false)
                        .setIsSpoofing(false)
                        .setIsFrontRunning(false)
                        .setTradingVelocity(0.0)
                        .setCancelToFillRatio(0.0)
                        .build())
                .setMarketImpactAnalysis(MarketImpactAnalysis.newBuilder()
                        .setIsLargeOrder(false)
                        .setMarketImpactScore(0.0)
                        .setLiquidityConsumption(0.0)
                        .setPriceSlippage(0.0)
                        .setIsFlashCrashContributor(false)
                        .build())
                .setUserRiskProfile(UserTradingProfile.newBuilder()
                        .setUserId(trade.getUserId())
                        .setTotalDailyVolume(0.0)
                        .setDailyTradeCount(0)
                        .setAverageTradeSize(0.0)
                        .setRiskTier(RiskTier.LOW)
                        .setIsNewUser(true)
                        .setPreviousViolations(0)
                        .build())
                .setComplianceFlags(Arrays.asList(ComplianceFlag.AML_CHECK_FAILED))
                .setRiskMitigationActions(Arrays.asList(RiskMitigationAction.MANUAL_REVIEW_REQUIRED))
                .setAnalyticsMetadata(createErrorAnalyticsMetadata(startTime, errorMessage))
                .setAdditionalContext(createErrorContext(errorMessage))
                .build();
    }

    private VolumeAnalysis analyzeVolume(CryptoTrade trade, UserTradingProfile profile) {
        double volumePercentile = calculateVolumePercentile(trade, profile);
        double symbolZScore = calculateSymbolVolumeZScore(trade);
        boolean isVolumeSpike = volumePercentile > 0.95 || symbolZScore > 2.0;

        return VolumeAnalysis.newBuilder()
                .setIsVolumeSpike(isVolumeSpike)
                .setVolumePercentile(volumePercentile)
                .setNotionalAmount(trade.getNotional())
                .setSymbolVolumeZScore(symbolZScore)
                .build();
    }

    private BehavioralAnalysis analyzeBehavior(CryptoTrade trade, UserTradingProfile profile) {
        double tradingVelocity = calculateTradingVelocity(profile);
        double cancelToFillRatio = calculateCancelToFillRatio(profile);
        boolean isWashTrading = detectWashTradingPattern(trade, profile);
        boolean isSpoofing = detectSpoofingPattern(trade);

        return BehavioralAnalysis.newBuilder()
                .setIsWashTrading(isWashTrading)
                .setIsSpoofing(isSpoofing)
                .setIsFrontRunning(detectFrontRunning(trade))
                .setTradingVelocity(tradingVelocity)
                .setCancelToFillRatio(cancelToFillRatio)
                .build();
    }

    private MarketImpactAnalysis analyzeMarketImpact(CryptoTrade trade) {
        boolean isLargeOrder = trade.getNotional() > getSymbolThreshold(trade.getSymbol().toString());
        double marketImpactScore = calculateMarketImpact(trade);
        double liquidityConsumption = calculateLiquidityConsumption(trade);
        boolean isFlashCrashContributor = detectFlashCrashContribution(trade);

        return MarketImpactAnalysis.newBuilder()
                .setIsLargeOrder(isLargeOrder)
                .setMarketImpactScore(marketImpactScore)
                .setLiquidityConsumption(liquidityConsumption)
                .setPriceSlippage(calculatePriceSlippage(trade))
                .setIsFlashCrashContributor(isFlashCrashContributor)
                .build();
    }

    // Helper methods for calculations
    private double calculateVolumePercentile(CryptoTrade trade, UserTradingProfile profile) {
        if (profile.getAverageTradeSize() == 0) return 0.5;
        double ratio = trade.getNotional() / profile.getAverageTradeSize();
        return Math.min(1.0, ratio / 10.0);
    }

    private double calculateSymbolVolumeZScore(CryptoTrade trade) {
        // Simplified z-score calculation based on symbol
        Map<String, Double> symbolMeans = Map.of(
                "BTC/USDT", 50000.0,
                "ETH/USDT", 25000.0,
                "SOL/USDT", 10000.0
        );
        Map<String, Double> symbolStdDevs = Map.of(
                "BTC/USDT", 25000.0,
                "ETH/USDT", 15000.0,
                "SOL/USDT", 5000.0
        );

        String symbol = trade.getSymbol().toString();
        double mean = symbolMeans.getOrDefault(symbol, 10000.0);
        double stdDev = symbolStdDevs.getOrDefault(symbol, 5000.0);

        return (trade.getNotional() - mean) / stdDev;
    }

    private double calculateTradingVelocity(UserTradingProfile profile) {
        // Assuming 8-hour trading day for calculation
        return profile.getDailyTradeCount() / 8.0;
    }

    private List<CharSequence> detectTriggeredPatterns(CryptoTrade trade, VolumeAnalysis volume,
                                                       BehavioralAnalysis behavior, MarketImpactAnalysis market) {
        List<CharSequence> patterns = new ArrayList<>();
        if (volume.getIsVolumeSpike()) patterns.add("VOLUME_SPIKE");
        if (behavior.getIsWashTrading()) patterns.add("WASH_TRADING");
        if (behavior.getIsSpoofing()) patterns.add("SPOOFING");
        if (behavior.getIsFrontRunning()) patterns.add("FRONT_RUNNING");
        if (market.getIsLargeOrder()) patterns.add("LARGE_ORDER");
        if (market.getIsFlashCrashContributor()) patterns.add("FLASH_CRASH_CONTRIBUTOR");
        return patterns;
    }

    private List<ComplianceFlag> checkCompliance(CryptoTrade trade, UserTradingProfile profile) {
        List<ComplianceFlag> flags = new ArrayList<>();
        flags.add(ComplianceFlag.SANCTIONS_CHECK_PASSED);
        flags.add(ComplianceFlag.AML_CHECK_PASSED);

        if (profile.getIsNewUser()) {
            flags.add(ComplianceFlag.KYC_VERIFIED);
        }
        if (trade.getNotional() > 10000) {
            flags.add(ComplianceFlag.TAX_REPORTING_REQUIRED);
        }
        if (isRestrictedGeography(trade)) {
            flags.add(ComplianceFlag.GEO_RESTRICTED);
        }
        return flags;
    }

    private List<RiskMitigationAction> determineMitigationActions(List<CharSequence> patterns,
                                                                  List<ComplianceFlag> flags) {
        List<RiskMitigationAction> actions = new ArrayList<>();

        if (!patterns.isEmpty()) {
            actions.add(RiskMitigationAction.ALERT_ONLY);
        }
        if (patterns.contains("LARGE_ORDER") || patterns.contains("VOLUME_SPIKE")) {
            actions.add(RiskMitigationAction.MANUAL_REVIEW_REQUIRED);
        }
        if (patterns.contains("WASH_TRADING") || patterns.contains("SPOOFING")) {
            actions.add(RiskMitigationAction.TRADING_SUSPENSION);
        }
        if (flags.contains(ComplianceFlag.GEO_RESTRICTED)) {
            actions.add(RiskMitigationAction.COMPLIANCE_REVIEW);
        }

        return actions.isEmpty() ? Arrays.asList(RiskMitigationAction.NONE) : actions;
    }

    private double calculateOverallRiskScore(VolumeAnalysis volume, BehavioralAnalysis behavior,
                                             MarketImpactAnalysis market) {
        double score = 0.0;

        if (volume.getIsVolumeSpike()) score += 0.3;
        if (behavior.getIsWashTrading()) score += 0.4;
        if (behavior.getIsSpoofing()) score += 0.5;
        if (behavior.getIsFrontRunning()) score += 0.6;
        if (market.getIsLargeOrder()) score += 0.2;
        if (market.getIsFlashCrashContributor()) score += 0.7;

        // Add volume z-score contribution
        score += Math.min(0.3, Math.abs(volume.getSymbolVolumeZScore()) * 0.1);

        return Math.min(1.0, score);
    }

    private RiskLevel determineRiskLevel(double riskScore) {
        if (riskScore >= 0.7) return RiskLevel.CRITICAL;
        if (riskScore >= 0.5) return RiskLevel.HIGH;
        if (riskScore >= 0.3) return RiskLevel.MEDIUM;
        return RiskLevel.LOW;
    }

    private AnalyticsMetadata createAnalyticsMetadata(long startTime) {
        long processingLatency = System.currentTimeMillis() - startTime;

        return AnalyticsMetadata.newBuilder()
                .setCepEngineVersion("1.0.0")
                .setModelVersion("1.2.0")
                .setProcessingLatencyMs(processingLatency)
                .setWindowSizeMinutes(60)
                .setConfidenceScore(0.85)
                .setCorrelationId(UUID.randomUUID().toString())
                .build();
    }

    private AnalyticsMetadata createErrorAnalyticsMetadata(long startTime, String errorMessage) {
        long processingLatency = System.currentTimeMillis() - startTime;

        return AnalyticsMetadata.newBuilder()
                .setCepEngineVersion("1.0.0")
                .setModelVersion("1.2.0")
                .setProcessingLatencyMs(processingLatency)
                .setWindowSizeMinutes(60)
                .setConfidenceScore(0.0)
                .setCorrelationId("ERROR-" + UUID.randomUUID().toString())
                .build();
    }

    private Map<CharSequence, CharSequence> createAdditionalContext(CryptoTrade trade) {
        Map<CharSequence, CharSequence> context = new HashMap<>();
        context.put("analysis_timestamp_iso", java.time.Instant.now().toString());
        context.put("symbol_category", getSymbolCategory(trade.getSymbol().toString()));
        context.put("trade_currency", trade.getQuoteAsset().toString());
        context.put("exchange", trade.getExchange().toString());
        return context;
    }

    private Map<CharSequence, CharSequence> createErrorContext(String errorMessage) {
        Map<CharSequence, CharSequence> context = new HashMap<>();
        context.put("analysis_timestamp_iso", java.time.Instant.now().toString());
        context.put("error_message", errorMessage);
        context.put("analysis_status", "FAILED");
        return context;
    }

    // Additional helper methods
    private double calculateAverageTradeSize(UserTradingProfile current, CryptoTrade newTrade) {
        long totalTrades = current.getDailyTradeCount() + 1;
        double totalVolume = current.getTotalDailyVolume() + newTrade.getNotional();
        return totalVolume / totalTrades;
    }

    private RiskTier calculateRiskTier(UserTradingProfile profile) {
        if (profile.getPreviousViolations() > 5) return RiskTier.RESTRICTED;
        if (profile.getPreviousViolations() > 2) return RiskTier.HIGH;
        if (profile.getDailyTradeCount() > 100) return RiskTier.MEDIUM;
        return RiskTier.LOW;
    }

    private double getSymbolThreshold(String symbol) {
        Map<String, Double> thresholds = Map.of(
                "BTC/USDT", 500000.0,
                "ETH/USDT", 250000.0,
                "SOL/USDT", 100000.0
        );
        return thresholds.getOrDefault(symbol, 50000.0);
    }

    private String getSymbolCategory(String symbol) {
        if (symbol.contains("BTC")) return "MAJOR";
        if (symbol.contains("ETH")) return "MAJOR";
        return "MINOR";
    }

    // Pattern detection methods (simplified implementations)
    private boolean detectWashTradingPattern(CryptoTrade trade, UserTradingProfile profile) {
        // Simplified wash trading detection
        return profile.getDailyTradeCount() > 50 &&
                trade.getNotional() < 1000 &&
                Math.random() < 0.05; // 5% chance for demo
    }

    private boolean detectSpoofingPattern(CryptoTrade trade) {
        // Simplified spoofing detection
        return trade.getOrderType() == OrderType.LIMIT &&
                trade.getNotional() > 50000 &&
                Math.random() < 0.03; // 3% chance for demo
    }

    private boolean detectFrontRunning(CryptoTrade trade) {
        return Math.random() < 0.01; // 1% chance for demo
    }

    private boolean detectFlashCrashContribution(CryptoTrade trade) {
        return trade.getSide() == TradeSide.SELL &&
                trade.getNotional() > 100000 &&
                Math.random() < 0.02; // 2% chance for demo
    }

    private boolean isRestrictedGeography(CryptoTrade trade) {
        // Simplified geography check
        return Math.random() < 0.01; // 1% chance for demo
    }

    private double calculateMarketImpact(CryptoTrade trade) {
        return Math.min(1.0, trade.getNotional() / 1000000.0);
    }

    private double calculateLiquidityConsumption(CryptoTrade trade) {
        return Math.min(1.0, trade.getNotional() / 500000.0);
    }

    private double calculatePriceSlippage(CryptoTrade trade) {
        return trade.getOrderType() == OrderType.MARKET ? 0.001 : 0.0;
    }

    private double calculateCancelToFillRatio(UserTradingProfile profile) {
        return profile.getDailyTradeCount() > 0 ? 0.1 : 0.0; // Simplified
    }
}