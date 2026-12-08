package hu.demo.flink.observability;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Demo 02: Downstream I/O Bottleneck & Backpressure.
 *
 * <p>Simulates an intermittently slow external sink (e.g., database or HTTP API) using the
 * Flink 2.x SinkV2 API. Alternates between 60 seconds of slow blocking I/O and 60 seconds of
 * fast writes (120-second period) so Flink's default 60-second rolling window for
 * {@code backPressuredTimeMsPerSecond} and {@code busyTimeMsPerSecond} swings cleanly between
 * ~0% and ~100% while physical CPU utilization on the TaskManager remains near zero.
 */
public class BackpressureIoJob {

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);

        DataGeneratorSource<Long> source = new DataGeneratorSource<>(
                index -> index,
                Long.MAX_VALUE,
                RateLimiterStrategy.perSecond(5_000),
                Types.LONG
        );

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "Fast-Source")
                .map((MapFunction<Long, String>) value -> "event-" + value)
                .name("Fast_Upstream_Mapper")
                .disableChaining()
                .sinkTo(new SimulatedSlowIoSink())
                .name("Slow_External_IO_Sink")
                .disableChaining(); // Enforces a network buffer boundary for backpressure visibility

        env.execute("Demo-02-Backpressure-IO");
    }

    public static class SimulatedSlowIoSink implements Sink<String> {
        private static final long serialVersionUID = 1L;

        @Override
        public SinkWriter<String> createWriter(WriterInitContext context) {
            return new SinkWriter<>() {
                @Override
                public void write(String element, Context writeContext) throws InterruptedException {
                    // Alternates between 60s of slow blocking I/O and 60s of fast writes (120s full period)
                    boolean slowPhase = ((System.currentTimeMillis() / 1000) % 120) < 60;
                    if (slowPhase) {
                        Thread.sleep(5); // Caps sink throughput at ~200 rec/s per subtask
                    }
                }

                @Override
                public void flush(boolean endOfInput) {
                    // No-op for synthetic sink
                }

                @Override
                public void close() {
                    // No-op for synthetic sink
                }
            };
        }
    }
}