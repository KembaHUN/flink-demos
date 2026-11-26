package hu.demo.flink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.connector.datagen.source.GeneratorFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class EvenNumberFilter {
    public static void main(String[] args) throws Exception {
        // 1. Set up the execution environment
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 2. Define the source: generate 10 random numbers per second between 1 and 100
        GeneratorFunction<Long, Long> generatorFunction =
                index -> (long) (Math.random() * 100) + 1;

        DataGeneratorSource<Long> generatorSource = new DataGeneratorSource<>(
                generatorFunction,
                Long.MAX_VALUE,
                RateLimiterStrategy.perSecond(10),
                Types.LONG
        );

        DataStream<Long> numbers = env.fromSource(
                generatorSource,
                WatermarkStrategy.noWatermarks(),
                "Random Number Generator"
        );

        // 3. Apply transformations: filter for even numbers
        DataStream<Long> evenNumbers = numbers.filter(new FilterFunction<Long>() {
            @Override
            public boolean filter(Long value) {
                return value % 2 == 0;
            }
        });

        // 4. Define the sink: print to standard out
        evenNumbers.print();

        // 5. Execute the program
        env.execute("Stateless Even Number Filter");
    }
}