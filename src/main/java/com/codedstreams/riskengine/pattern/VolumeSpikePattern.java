package com.codedstreams.riskengine.pattern;

import com.codedstreams.cryptorisk.contracts.schemas.CryptoTrade;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.pattern.conditions.IterativeCondition;
import org.apache.flink.cep.pattern.conditions.SimpleCondition;
import org.apache.flink.streaming.api.windowing.time.Time;

public class VolumeSpikePattern {

    public static Pattern<CryptoTrade, ?> detectVolumeSpike(Time timeWindow, double threshold) {
        return Pattern.<CryptoTrade>begin("firstTrade")
                .where(new SimpleCondition<CryptoTrade>() {
                    @Override
                    public boolean filter(CryptoTrade trade) {
                        return trade.getNotional() > 1000; // Minimum $1000 trade
                    }
                })
                .next("secondTrade")
                .where(new IterativeCondition<CryptoTrade>() {
                    @Override
                    public boolean filter(CryptoTrade secondTrade, Context<CryptoTrade> ctx) throws Exception {
                        for (CryptoTrade firstTrade : ctx.getEventsForPattern("firstTrade")) {
                            return firstTrade.getUserId().equals(secondTrade.getUserId()) &&
                                    secondTrade.getNotional() > firstTrade.getNotional() * threshold;
                        }
                        return false;
                    }
                })
                .next("thirdTrade")
                .where(new IterativeCondition<CryptoTrade>() {
                    @Override
                    public boolean filter(CryptoTrade thirdTrade, Context<CryptoTrade> ctx) throws Exception {
                        for (CryptoTrade secondTrade : ctx.getEventsForPattern("secondTrade")) {
                            return secondTrade.getUserId().equals(thirdTrade.getUserId()) &&
                                    thirdTrade.getNotional() > secondTrade.getNotional() * threshold;
                        }
                        return false;
                    }
                })
                .within(timeWindow);
    }
}

