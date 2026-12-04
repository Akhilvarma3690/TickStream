package com.tickstream.processor.sink;

import com.influxdb.client.InfluxDBClient;
import com.influxdb.client.InfluxDBClientFactory;
import com.influxdb.client.WriteApiBlocking;
import com.influxdb.client.domain.WritePrecision;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;

public class InfluxDbSink extends RichSinkFunction<String> {
    private transient InfluxDBClient influxDBClient;
    private transient WriteApiBlocking writeApi;

    @Override
    public void open(Configuration parameters) {
        // Connects using the internal Docker DNS name "influxdb" and the tokens from docker-compose.yml
        influxDBClient = InfluxDBClientFactory.create(
                "http://influxdb:8086",
                "super-secret-auth-token".toCharArray(),
                "tickstream",
                "market_data"
        );
        writeApi = influxDBClient.getWriteApiBlocking();
    }

    @Override
    public void invoke(String lineProtocol, Context context) {
        // InfluxDB auto-assigns the ingestion timestamp if omitted in the payload
        writeApi.writeRecord(WritePrecision.MS, lineProtocol);
    }

    @Override
    public void close() {
        if (influxDBClient != null) {
            influxDBClient.close();
        }
    }
}
