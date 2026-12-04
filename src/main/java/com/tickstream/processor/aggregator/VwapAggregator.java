package com.tickstream.processor.aggregator;

import org.apache.flink.api.common.functions.AggregateFunction;

import java.util.Locale;

public class VwapAggregator implements AggregateFunction<String, double[], String> {
    @Override
    public double[] createAccumulator() {
        // [Cumulative Dollar Volume (Price * Vol), Cumulative Volume]
        return new double[]{0.0, 0.0};
    }

    @Override
    public double[] add(String tick, double[] acc) {
        try {
            String[] parts = tick.split(",");
            double price = Double.parseDouble(parts[0]);
            double vol = Double.parseDouble(parts[1]);

            acc[0] += (price * vol);
            acc[1] += vol;
        } catch (Exception ignored) { }
        return acc;
    }

    @Override
    public String getResult(double[] acc) {
        double vwap = acc[1] > 0 ? acc[0] / acc[1] : 0.0;
        // Formats data natively into InfluxDB Line Protocol
        return String.format(Locale.US, "vwap,symbol=BTC-USD vwap=%f", vwap);
    }

    @Override
    public double[] merge(double[] a, double[] b) {
        return a;
    }
}