package com.codedstreams.riskengine.pattern;

import com.codedstreams.cryptorisk.contracts.schemas.CryptoTrade;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.pattern.conditions.SimpleCondition;
import org.apache.flink.streaming.api.windowing.time.Time;

public class FlashCrashPattern {

    public static Pattern<CryptoTrade, ?> detectFlashCrash(Time timeWindow) {
        return Pattern.<CryptoTrade>begin("priceDrop")
                .where(new SimpleCondition<CryptoTrade>() {
                    @Override
                    public boolean filter(CryptoTrade trade) {
                        return trade.getSide() == com.codedstreams.cryptorisk.contracts.schemas.TradeSide.SELL;
                    }
                })
                .timesOrMore(10) // Multiple sell orders
                .consecutive()
                .within(timeWindow);
    }
}
