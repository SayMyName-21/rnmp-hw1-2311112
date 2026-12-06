package mk.finki.rnmp.functions;

import mk.finki.rnmp.model.Alert;
import mk.finki.rnmp.model.SensorReading;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.util.ArrayList;
import java.util.List;

public class AlertFunction extends KeyedProcessFunction<String, SensorReading, Alert> {

    private final String runId;
    private final double pm25Threshold;
    private final long highDurationMs;
    private final long offlineAfterMs;

    private transient MapState<Long, List<SensorReading>> buffer;
    private transient ValueState<Long> lastSeen;
    private transient ValueState<Long> offlineTimer;
    private transient ValueState<Boolean> offline;
    private transient ValueState<Long> highSince;
    private transient ValueState<Long> highTimer;
    private transient ValueState<Double> highPeak;
    private transient ValueState<Double> lastPm25;
    private transient Counter lateDropped;

    public AlertFunction(String runId, double pm25Threshold, long highDurationMs, long offlineAfterMs) {
        this.runId = runId;
        this.pm25Threshold = pm25Threshold;
        this.highDurationMs = highDurationMs;
        this.offlineAfterMs = offlineAfterMs;
    }

    @Override
    public void open(OpenContext openContext) {
        buffer = getRuntimeContext().getMapState(new MapStateDescriptor<>(
                "buffer", Types.LONG, Types.LIST(TypeInformation.of(SensorReading.class))));
        lastSeen = getRuntimeContext().getState(new ValueStateDescriptor<>("lastSeen", Types.LONG));
        offlineTimer = getRuntimeContext().getState(new ValueStateDescriptor<>("offlineTimer", Types.LONG));
        offline = getRuntimeContext().getState(new ValueStateDescriptor<>("offline", Types.BOOLEAN));
        highSince = getRuntimeContext().getState(new ValueStateDescriptor<>("highSince", Types.LONG));
        highTimer = getRuntimeContext().getState(new ValueStateDescriptor<>("highTimer", Types.LONG));
        highPeak = getRuntimeContext().getState(new ValueStateDescriptor<>("highPeak", Types.DOUBLE));
        lastPm25 = getRuntimeContext().getState(new ValueStateDescriptor<>("lastPm25", Types.DOUBLE));
        lateDropped = getRuntimeContext().getMetricGroup().counter("alertLateDropped");
    }

    @Override
    public void processElement(SensorReading r, Context ctx, Collector<Alert> out) throws Exception {
        if (r.ts <= ctx.timerService().currentWatermark()) {
            lateDropped.inc();
            return;
        }
        List<SensorReading> atTs = buffer.get(r.ts);
        if (atTs == null) {
            atTs = new ArrayList<>();
        }
        atTs.add(r);
        buffer.put(r.ts, atTs);
        ctx.timerService().registerEventTimeTimer(r.ts);
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<Alert> out) throws Exception {
        List<SensorReading> due = buffer.get(timestamp);
        if (due != null) {
            buffer.remove(timestamp);
            for (SensorReading r : due) {
                handleReading(r, ctx, out);
            }
        }
        Long ot = offlineTimer.value();
        if (ot != null && ot == timestamp) {
            fireOffline(timestamp, ctx, out);
        }
        Long ht = highTimer.value();
        if (ht != null && ht == timestamp) {
            fireHighPollution(timestamp, ctx, out);
        }
    }

    private void handleReading(SensorReading r, Context ctx, Collector<Alert> out) throws Exception {
        Long previous = lastSeen.value();
        if (Boolean.TRUE.equals(offline.value())) {
            Alert a = Alert.of(r.sensorId, Alert.RECOVERED, r.ts);
            a.lastSeen = previous;
            a.durationMin = previous == null ? null : minutes(r.ts - previous);
            a.pm25 = r.hasValidPm25() ? r.p2 : null;
            a.message = "Sensor is reporting again after " + a.durationMin + " min without data";
            emit(a, out);
            offline.clear();
        }

        long newOfflineTimer = r.ts + offlineAfterMs;
        Long oldOfflineTimer = offlineTimer.value();
        if (oldOfflineTimer != null && oldOfflineTimer != newOfflineTimer) {
            cancelTimer(oldOfflineTimer, highTimer.value(), ctx);
        }
        ctx.timerService().registerEventTimeTimer(newOfflineTimer);
        offlineTimer.update(newOfflineTimer);
        lastSeen.update(previous == null ? r.ts : Math.max(previous, r.ts));

        if (!r.hasValidPm25()) {
            return;
        }
        lastPm25.update(r.p2);

        if (r.p2 > pm25Threshold) {
            if (highSince.value() == null) {
                long t = r.ts + highDurationMs;
                highSince.update(r.ts);
                highPeak.update(r.p2);
                highTimer.update(t);
                ctx.timerService().registerEventTimeTimer(t);
            } else {
                Double peak = highPeak.value();
                highPeak.update(peak == null ? r.p2 : Math.max(peak, r.p2));
            }
        } else {
            resetHighPollution(ctx);
        }
    }

    private void fireHighPollution(long timestamp, OnTimerContext ctx, Collector<Alert> out) throws Exception {
        Long since = highSince.value();
        Alert a = Alert.of(ctx.getCurrentKey(), Alert.HIGH_POLLUTION_SUSTAINED, timestamp);
        a.since = since;
        a.durationMin = since == null ? null : minutes(timestamp - since);
        a.pm25 = lastPm25.value();
        a.maxPm25 = highPeak.value();
        a.threshold = pm25Threshold;
        a.lastSeen = lastSeen.value();
        a.message = "PM2.5 above " + pm25Threshold + " ug/m3 for " + a.durationMin + " min";
        emit(a, out);
        highTimer.clear();
    }

    private void fireOffline(long timestamp, OnTimerContext ctx, Collector<Alert> out) throws Exception {
        Alert a = Alert.of(ctx.getCurrentKey(), Alert.SENSOR_OFFLINE, timestamp);
        a.lastSeen = lastSeen.value();
        a.durationMin = minutes(offlineAfterMs);
        a.pm25 = lastPm25.value();
        a.message = "No reading for " + a.durationMin + " min";
        emit(a, out);
        offline.update(true);
        offlineTimer.clear();
        resetHighPollution(ctx);
    }

    private void resetHighPollution(Context ctx) throws Exception {
        Long t = highTimer.value();
        if (t != null) {
            cancelTimer(t, offlineTimer.value(), ctx);
        }
        highTimer.clear();
        highSince.clear();
        highPeak.clear();
    }

    private void cancelTimer(long t, Long otherAlertTimer, Context ctx) throws Exception {
        if (buffer.contains(t) || (otherAlertTimer != null && otherAlertTimer == t)) {
            return;
        }
        ctx.timerService().deleteEventTimeTimer(t);
    }

    private void emit(Alert a, Collector<Alert> out) {
        a.processedAt = System.currentTimeMillis();
        a.runId = runId;
        out.collect(a);
    }

    private static double minutes(long ms) {
        return Math.round(ms / 600.0) / 100.0;
    }
}
