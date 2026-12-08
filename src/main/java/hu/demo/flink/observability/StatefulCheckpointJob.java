package hu.demo.flink.observability;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.util.Collector;

import java.util.Arrays;

/**
 * Demo 04: Stateful Memory Growth, Checkpointing & GC Pressure.
 *
 * <p>Accumulates 1 KB byte arrays at 100 records/s in keyed {@link ListState} and resets state
 * every 60 seconds per key. Peak state stays around ~3 MB per subtask (~6 MB total), safely under
 * Flink's default 5 MB per-subtask {@code JobManagerCheckpointStorage} limit while still producing
 * a clear sawtooth pattern in checkpoint size, duration, and JVM heap metrics.
 */
public class StatefulCheckpointJob {

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);

        // Trigger a checkpoint every 15 seconds to generate periodic state-snapshot I/O
        env.enableCheckpointing(15_000L);

        DataGeneratorSource<Long> source = new DataGeneratorSource<>(
                index -> index,
                Long.MAX_VALUE,
                RateLimiterStrategy.perSecond(100),
                Types.LONG
        );

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "Stateful-Source")
                .keyBy(value -> value % 100) // 100 distinct keys
                .process(new SawtoothStateAccumulator())
                .name("State_Accumulator_Operator")
                .disableChaining()
                .sinkTo(new DiscardingSink<>())
                .name("Discarding_Sink");

        env.execute("Demo-04-Stateful-Memory-GC");
    }

    public static class SawtoothStateAccumulator extends KeyedProcessFunction<Long, Long, String> {
        private transient ListState<byte[]> payloadState;
        private transient ValueState<Long> lastEpochState;

        @Override
        public void open(OpenContext openContext) {
            payloadState = getRuntimeContext().getListState(
                    new ListStateDescriptor<>("sawtooth-payload-state", byte[].class)
            );
            lastEpochState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("last-epoch", Types.LONG)
            );
        }

        @Override
        public void processElement(Long value, Context ctx, Collector<String> out) throws Exception {
            // Reset each key's state at the start of every 60-second cycle
            long currentEpoch = System.currentTimeMillis() / 60_000L;
            Long lastEpoch = lastEpochState.value();

            if (lastEpoch == null || currentEpoch > lastEpoch) {
                payloadState.clear();
                lastEpochState.update(currentEpoch);
            }

            // Allocate 1 KB per record (~3 MB/subtask peak over a 60s cycle)
            byte[] payload = new byte[1_024];
            Arrays.fill(payload, (byte) (value % 127));
            payloadState.add(payload);

            out.collect("stored-" + value);
        }
    }
}