package mk.finki.rnmp.functions;

import mk.finki.rnmp.model.SensorReading;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.metrics.Counter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;

public class LateRecordLogger extends RichMapFunction<SensorReading, String> {
    private static final Logger LOG = LoggerFactory.getLogger(LateRecordLogger.class);
    private transient Counter lateCounter;
    private transient long seen;

    @Override
    public void open(OpenContext openContext) {
        lateCounter = getRuntimeContext().getMetricGroup().counter("lateRecords");
    }

    @Override
    public String map(SensorReading r) {
        lateCounter.inc();
        seen++;
        String line = "LATE record sensor_id=" + r.sensorId + " event_time=" + Instant.ofEpochMilli(r.ts)
                + " pm25=" + r.p2 + " (late records in this subtask: " + seen + ")";
        LOG.warn(line);
        return line;
    }
}
