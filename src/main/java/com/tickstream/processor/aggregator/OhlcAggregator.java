package com.tickstream.processor.aggregator;

import org.apache.flink.api.common.functions.AggregateFunction;

import java.util.Locale;

public class OhlcAggregator implements AggregateFunction<String, double[],String> {
    @Override
    public double[] createAccumulator(){
        return new double[]{0.0,Double.MIN_VALUE,Double.MAX_VALUE,0.0,0.0};
    }

    @Override
    public double[] add(String tick, double[] acc) {
        try {
            String[] parts = tick.split(",");
            double price = Double.parseDouble(parts[0]);
            double vol = Double.parseDouble(parts[1]);

            if (acc[0] == 0.0) acc[0] = price; // Lock Open price
            acc[1] = Math.max(acc[1], price);  // High
            acc[2] = Math.min(acc[2], price);  // Low
            acc[3] = price;                    // Close
            acc[4] += vol;                     // Volume
        } catch (Exception ignored) { } // Poison pill protection
        return acc;
    }

    @Override
    public String getResult(double[] acc) {
        // Formats data natively into InfluxDB Line Protocol
        return String.format(Locale.US, "ohlc,symbol=BTC-USD open=%f,high=%f,low=%f,close=%f,volume=%f",
                acc[0], acc[1], acc[2], acc[3], acc[4]);
    }

    @Override
    public double[] merge(double[] a, double[] b) {
        return a; // Not used for this simple processing time window
    }
}
