package mk.finki.rnmp;

import mk.finki.rnmp.functions.AlertFunction;
import mk.finki.rnmp.functions.LateRecordLogger;
import mk.finki.rnmp.functions.PmAggregate;
import mk.finki.rnmp.functions.WindowResultFunction;
import mk.finki.rnmp.model.Alert;
import mk.finki.rnmp.model.SensorReading;
import mk.finki.rnmp.model.WindowStats;
import mk.finki.rnmp.serde.JsonSerializer;
import mk.finki.rnmp.serde.KeySerializer;
import mk.finki.rnmp.serde.SensorReadingDeserializer;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.util.OutputTag;
import org.apache.flink.util.ParameterTool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

public class SensorStreamJob {
    private static final Logger LOG = LoggerFactory.getLogger(SensorStreamJob.class);

    static final OutputTag<SensorReading> LATE_TAG = new OutputTag<>("late-readings") {
    };

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);

        String offset = params.get("offset", "earliest").toLowerCase();
        if (!offset.equals("earliest") && !offset.equals("latest")) {
            throw new IllegalArgumentException("--offset must be earliest or latest, got " + offset);
        }
        String bootstrap = params.get("bootstrap", "localhost:9092");
        String inputTopic = params.get("input-topic", "sensor-raw");
        String analyticsTopic = params.get("analytics-topic", "sensor-analytics");
        String alertsTopic = params.get("alerts-topic", "sensor-alerts");
        String runId = params.get("run-id", offset);
        String groupId = params.get("group-id", "rnmp-hw1-flink-" + runId);
        long watermarkSec = params.getLong("watermark-sec", 60);
        long idleSec = params.getLong("idle-sec", 30);
        long windowMin = params.getLong("window-min", 10);
        double threshold = params.getDouble("pm25-threshold", 35.0);
        long highMin = params.getLong("high-min", 15);
        long offlineMin = params.getLong("offline-min", 30);
        int parallelism = params.getInt("parallelism", 4);
        long checkpointMs = params.getLong("checkpoint-ms", 0);
        boolean webUi = params.has("web-ui");

        StreamExecutionEnvironment env;
        if (webUi) {
            Configuration conf = new Configuration();
            conf.set(RestOptions.PORT, params.getInt("web-ui-port", 8081));
            env = StreamExecutionEnvironment.createLocalEnvironmentWithWebUI(conf);
        } else {
            env = StreamExecutionEnvironment.getExecutionEnvironment();
        }
        env.setParallelism(parallelism);
        env.getConfig().setGlobalJobParameters(params);
        if (checkpointMs > 0) {
            env.enableCheckpointing(checkpointMs);
        }

        LOG.info("Starting job: run_id={} offset={} bootstrap={} watermark={}s idle={}s window={}min parallelism={}",
                runId, offset, bootstrap, watermarkSec, idleSec, windowMin, parallelism);

        KafkaSource<SensorReading> source = KafkaSource.<SensorReading>builder()
                .setBootstrapServers(bootstrap)
                .setTopics(inputTopic)
                .setGroupId(groupId)
                .setStartingOffsets(offset.equals("earliest") ? OffsetsInitializer.earliest() : OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SensorReadingDeserializer())
                .build();

        WatermarkStrategy<SensorReading> watermarks = WatermarkStrategy
                .<SensorReading>forBoundedOutOfOrderness(Duration.ofSeconds(watermarkSec))
                .withTimestampAssigner((reading, recordTs) -> reading.ts)
                .withIdleness(Duration.ofSeconds(idleSec));

        DataStream<SensorReading> readings = env
                .fromSource(source, watermarks, "kafka-" + inputTopic)
                .uid("kafka-source")
                .filter(r -> !r.isFlushMarker())
                .name("drop-flush-marker")
                .uid("drop-flush-marker");

        SingleOutputStreamOperator<WindowStats> analytics = readings
                .filter(SensorReading::hasValidPm25)
                .name("valid-pm25")
                .uid("valid-pm25")
                .keyBy(r -> r.sensorId)
                .window(TumblingEventTimeWindows.of(Duration.ofMinutes(windowMin)))
                .sideOutputLateData(LATE_TAG)
                .aggregate(new PmAggregate(), new WindowResultFunction(runId))
                .name("window-" + windowMin + "min-stats")
                .uid("window-stats");

        analytics.getSideOutput(LATE_TAG)
                .map(new LateRecordLogger())
                .name("log-late-records")
                .uid("log-late-records")
                .sinkTo(new DiscardingSink<>())
                .name("late-records-discard");

        SingleOutputStreamOperator<Alert> alerts = readings
                .keyBy(r -> r.sensorId)
                .process(new AlertFunction(runId, threshold,
                        Duration.ofMinutes(highMin).toMillis(),
                        Duration.ofMinutes(offlineMin).toMillis()))
                .name("alert-detector")
                .uid("alert-detector");

        analytics.sinkTo(kafkaSink(bootstrap, analyticsTopic, (WindowStats s) -> s.sensorId))
                .name("kafka-" + analyticsTopic);
        alerts.sinkTo(kafkaSink(bootstrap, alertsTopic, (Alert a) -> a.sensorId))
                .name("kafka-" + alertsTopic);

        env.execute("RNMP HW1 sensor stream (" + runId + ", offset=" + offset + ")");
    }

    private static <T> KafkaSink<T> kafkaSink(String bootstrap, String topic, KeySerializer.SerializableKey<T> key) {
        return KafkaSink.<T>builder()
                .setBootstrapServers(bootstrap)
                .setRecordSerializer(KafkaRecordSerializationSchema.<T>builder()
                        .setTopic(topic)
                        .setKeySerializationSchema(new KeySerializer<>(key))
                        .setValueSerializationSchema(new JsonSerializer<>())
                        .build())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
    }
}
