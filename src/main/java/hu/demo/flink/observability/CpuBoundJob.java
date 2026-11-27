package hu.demo.flink.observability;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

/**
 * Demo 01: CPU-Bound Contention.
 *
 * <p>Alternates between 30 seconds of heavy SHA-256 hashing and 30 seconds of light work,
 * producing a clean square-wave pattern to correlate logical {@code busyTimeMsPerSecond}
 * and throughput against physical container/host CPU utilization and CFS throttling.
 */
public class CpuBoundJob {

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);

        DataGeneratorSource<Long> source = new DataGeneratorSource<>(
                index -> index,
                Long.MAX_VALUE,
                RateLimiterStrategy.perSecond(2_000),
                Types.LONG
        );

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "Synthetic-Source")
                .map(new PeriodicCpuBurnMapper())
                .name("CPU_Burn_Operator")
                .disableChaining() // Isolates operator metrics from the source task
                .sinkTo(new DiscardingSink<>())
                .name("Discarding_Sink");

        env.execute("Demo-01-CPU-Bound");
    }

    public static class PeriodicCpuBurnMapper extends RichMapFunction<Long, String> {
        private transient Counter processedRecords;

        @Override
        public void open(OpenContext openContext) {
            this.processedRecords = getRuntimeContext()
                    .getMetricGroup()
                    .addGroup("observability_demo")
                    .counter("cpu_burn_processed_records");
        }

        @Override
        public String map(Long value) throws Exception {
            this.processedRecords.inc();

            // 30s high CPU load followed by 30s low CPU load
            boolean highLoadPhase = ((System.currentTimeMillis() / 1000) % 60) < 30;
            int iterations = highLoadPhase ? 4_000 : 50;

            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = Long.toString(value).getBytes(StandardCharsets.UTF_8);
            for (int i = 0; i < iterations; i++) {
                hash = digest.digest(hash);
            }
            return "hash-" + value;
        }
    }
}
