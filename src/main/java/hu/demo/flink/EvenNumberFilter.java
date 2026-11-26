package hu.demo.flink;

import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.datagen.DataGeneratorSource;
import org.apache.flink.streaming.api.functions.source.datagen.RandomGenerator;

public class EvenNumberFilter {
    public static void main(String[] args) throws Exception {
        // 1. Set up the execution environment
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 2. Define the source: generate random numbers between 1 and 100
        DataGeneratorSource<Long> generatorSource = new DataGeneratorSource<>(
                new RandomGenerator<Long>() {
                    @Override
                    public Long next() {
                        return (long) (Math.random() * 100) + 1;
                    }
                },
                10, // records per second
                null
        );

        DataStream<Long> numbers = env.addSource(generatorSource)
                .returns(Long.class);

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