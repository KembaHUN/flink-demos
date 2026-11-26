package hu.demo.flink;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.util.Collector;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

public class WindowedWordCount {
    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Automatically choose host.docker.internal in Docker or fall back to localhost
        String host = Files.exists(Path.of("/.dockerenv")) ? "host.docker.internal" : "localhost";

        // Connect to a socket on port 9999
        DataStream<String> text = env.socketTextStream(host, 9999);

        DataStream<Tuple2<String, Integer>> counts = text
                // Split sentences into words
                .flatMap(new Splitter())
                // Group by the word (the 0th field of the tuple)
                .keyBy(value -> value.f0)
                // Create 10-second tumbling windows
                .window(TumblingProcessingTimeWindows.of(Duration.ofSeconds(10)))
                // Sum the counts (the 1st field of the tuple)
                .sum(1);

        counts.print();

        env.execute("Windowed WordCount");
    }

    public static class Splitter implements FlatMapFunction<String, Tuple2<String, Integer>> {
        @Override
        public void flatMap(String sentence, Collector<Tuple2<String, Integer>> out) {
            for (String word : sentence.split(" ")) {
                out.collect(new Tuple2<>(word, 1));
            }
        }
    }
}