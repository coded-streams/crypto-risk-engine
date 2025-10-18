package com.codedstreams.riskengine.pattern;

import com.codedstreams.cryptorisk.contracts.schemas.CryptoTrade;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.pattern.conditions.IterativeCondition;
import org.apache.flink.cep.pattern.conditions.SimpleCondition;
import org.apache.flink.streaming.api.windowing.time.Time;

public class WashTradingPattern {

    public static Pattern<CryptoTrade, ?> detectWashTrading(Time timeWindow, double quantityTolerance) {
        return Pattern.<CryptoTrade>begin("buy")
                .where(new SimpleCondition<CryptoTrade>() {
                    @Override
                    public boolean filter(CryptoTrade trade) {
                        return trade.getSide() == com.codedstreams.cryptorisk.contracts.schemas.TradeSide.BUY;
                    }
                })
                .next("sell")
                .where(new IterativeCondition<CryptoTrade>() {
                    @Override
                    public boolean filter(CryptoTrade sell, Context<CryptoTrade> ctx) throws Exception {
                        for (CryptoTrade buy : ctx.getEventsForPattern("buy")) {
                            return buy.getUserId().equals(sell.getUserId()) &&
                                    sell.getSide() == com.codedstreams.cryptorisk.contracts.schemas.TradeSide.SELL &&
                                    Math.abs(buy.getQuantity() - sell.getQuantity()) / buy.getQuantity() < quantityTolerance;
                        }
                        return false;
                    }
                })
                .next("buyAgain")
                .where(new IterativeCondition<CryptoTrade>() {
                    @Override
                    public boolean filter(CryptoTrade buy2, Context<CryptoTrade> ctx) throws Exception {
                        for (CryptoTrade sell : ctx.getEventsForPattern("sell")) {
                            return sell.getUserId().equals(buy2.getUserId()) &&
                                    buy2.getSide() == com.codedstreams.cryptorisk.contracts.schemas.TradeSide.BUY &&
                                    Math.abs(sell.getQuantity() - buy2.getQuantity()) / sell.getQuantity() < quantityTolerance;
                        }
                        return false;
                    }
                })
                .within(timeWindow);
    }
}
