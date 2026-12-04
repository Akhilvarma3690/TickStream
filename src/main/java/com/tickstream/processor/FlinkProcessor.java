package com.tickstream.processor;
import java.util.Locale;
import com.influxdb.client.InfluxDBClient;
import com.influxdb.client.InfluxDBClientFactory;
import com.influxdb.client.WriteApiBlocking;
import com.influxdb.client.domain.WritePrecision;
import com.tickstream.processor.aggregator.OhlcAggregator;
import com.tickstream.processor.aggregator.VwapAggregator;
import com.tickstream.processor.sink.InfluxDbSink;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.windowing.assigners.SlidingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.triggers.CountTrigger;

public class FlinkProcessor {
    public static void main(String[] args) throws Exception{
        //Initialize Flink execution Environment
        StreamExecutionEnvironment env= StreamExecutionEnvironment.getExecutionEnvironment();
        // Configure modern kafka source
        KafkaSource<String> source= KafkaSource.<String>builder()
                .setBootstrapServers("kafka:29092")
                .setTopics("market-ticks")
                .setGroupId("flink-trading-engine")
                .setStartingOffsets(OffsetsInitializer.earliest())
                //SimpleStringSchema reads just value (price,volume,timestamp)
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();
        //create unbounded datastream
        DataStream<String> ticks= env.fromSource(source, WatermarkStrategy.noWatermarks(),"Kafka Source");

        // topology 1 : 1 min OHLC (Tumbling window)
        ticks.keyBy(value -> "BTC-USD")
                .window(TumblingProcessingTimeWindows.of(Time.minutes(1)))
                .trigger(CountTrigger.of(1))//forces flink to emit on every single tick
                .aggregate(new OhlcAggregator())
                .addSink(new InfluxDbSink())
                .name("InfluxDB-OHLC-Sink");
        //topology 2 : 5-min VWAP (Hopping/sliding window)
        ticks.keyBy(value-> "BTC-USD")
                .window(SlidingProcessingTimeWindows.of(Time.minutes(5),Time.minutes(1)))
                .trigger(CountTrigger.of(1))
                .aggregate(new VwapAggregator())
                .addSink(new InfluxDbSink())
                .name("InfluxDB-VWAP-Sink");
        //submit dag for execution
        env.execute("TickStream Flink Engine (InfluxDB)");

    }

}
