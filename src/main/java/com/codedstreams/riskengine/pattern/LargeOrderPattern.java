package com.codedstreams.riskengine.pattern;

import com.codedstreams.cryptorisk.contracts.schemas.CryptoTrade;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.pattern.conditions.SimpleCondition;

import java.util.Map;

public class LargeOrderPattern {

    public static Pattern<CryptoTrade, ?> detectLargeOrders(Map<String, Double> symbolThresholds) {
        return Pattern.<CryptoTrade>begin("largeTrade")
                .where(new SimpleCondition<CryptoTrade>() {
                    @Override
                    public boolean filter(CryptoTrade trade) {
                        String symbol = trade.getSymbol().toString();
                        Double threshold = symbolThresholds.get(symbol);
                        if (threshold == null) {
                            threshold = 50000.0; // Default threshold
                        }
                        return trade.getNotional() >= threshold;
                    }
                });
    }
}
