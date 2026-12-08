package hu.demo.flink.observability;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

/**
 * Demo 03: Data Skew & Asymmetric Physical Load.
 *
 * <p>Routes 90% of generated events to a single hot key, saturating one subtask and its
 * underlying TaskManager host while sibling subtasks/nodes remain nearly idle. Demonstrates
 * why structural mapping (Subtask -> TaskManager -> Host) is essential beyond cluster averages.
 */
public class DataSkewJob {

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(4); // Run across at least 2 TaskManagers to observe host-level skew

        DataGeneratorSource<Tuple2<String, Long>> source = new DataGeneratorSource<>(
                index -> {
                    // 90% of records target a single hot key
                    String key = (index % 10 < 9) ? "hot-key-0" : "cold-key-" + (index % 20);
                    return Tuple2.of(key, index);
                },
                Long.MAX_VALUE,
                RateLimiterStrategy.perSecond(4_000),
                Types.TUPLE(Types.STRING, Types.LONG)
        );

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "Skewed-Source")
                .keyBy(tuple -> tuple.f0)
                .map(new HeavyKeyedProcessor())
                .name("Skewed_Keyed_Operator")
                .disableChaining()
                .sinkTo(new DiscardingSink<>())
                .name("Discarding_Sink");

        env.execute("Demo-03-Data-Skew");
    }

    public static class HeavyKeyedProcessor implements MapFunction<Tuple2<String, Long>, String> {
        @Override
        public String map(Tuple2<String, Long> value) throws Exception {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] data = value.f1.toString().getBytes(StandardCharsets.UTF_8);
            for (int i = 0; i < 800; i++) {
                data = digest.digest(data);
            }
            return value.f0;
        }
    }
}
