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

/**
 * Demo 01: CPU-Bound Contention.
 *
 * <p>Alternates between 60 seconds of sustained CPU saturation (2 ms of active floating-point
 * work per record) and 60 seconds of light work. The 120-second period exceeds Flink's default
 * 60-second rolling window for {@code busyTimeMsPerSecond}, allowing the Web UI to swing cleanly
 * between ~100% and ~0% in sync with physical container CPU utilization.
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
        private static final long HIGH_LOAD_WORK_NANOS = 2_000_000L; // 2 ms pure CPU work per record
        private transient Counter processedRecords;

        @Override
        public void open(OpenContext openContext) {
            this.processedRecords = getRuntimeContext()
                    .getMetricGroup()
                    .addGroup("observability_demo")
                    .counter("cpu_burn_processed_records");
        }

        @Override
        public String map(Long value) {
            this.processedRecords.inc();

            // 60s high CPU load followed by 60s low CPU load (120s full period)
            boolean highLoadPhase = ((System.currentTimeMillis() / 1000) % 120) < 60;
            double acc = value;

            if (highLoadPhase) {
                long deadline = System.nanoTime() + HIGH_LOAD_WORK_NANOS;
                while (System.nanoTime() < deadline) {
                    for (int i = 0; i < 500; i++) {
                        acc = Math.sin(acc) * Math.cos(acc) + 1.0;
                    }
                }
            } else {
                acc = Math.sin(acc);
            }

            // Include acc in output so the JVM JIT compiler cannot optimize away the loop
            return "val-" + value + "-" + Double.doubleToRawLongBits(acc);
        }
    }
}