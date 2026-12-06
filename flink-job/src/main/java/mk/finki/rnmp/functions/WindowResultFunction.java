package mk.finki.rnmp.functions;

import mk.finki.rnmp.model.AqiCategory;
import mk.finki.rnmp.model.PmAccumulator;
import mk.finki.rnmp.model.WindowStats;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

public class WindowResultFunction extends ProcessWindowFunction<PmAccumulator, WindowStats, String, TimeWindow> {

    private final String runId;

    public WindowResultFunction(String runId) {
        this.runId = runId;
    }

    @Override
    public void process(String sensorId, Context ctx, Iterable<PmAccumulator> accs, Collector<WindowStats> out) {
        PmAccumulator acc = accs.iterator().next();
        if (acc.count == 0) {
            return;
        }
        WindowStats s = new WindowStats();
        s.sensorId = sensorId;
        s.windowStart = ctx.window().getStart();
        s.windowEnd = ctx.window().getEnd();
        s.count = acc.count;
        s.avgPm25 = round(acc.sumPm25 / acc.count);
        s.minPm25 = round(acc.minPm25);
        s.maxPm25 = round(acc.maxPm25);
        s.avgPm10 = acc.countPm10 == 0 ? null : round(acc.sumPm10 / acc.countPm10);
        s.aqiCategory = AqiCategory.forPm25(s.avgPm25);
        s.lat = acc.lat;
        s.lon = acc.lon;
        s.processedAt = System.currentTimeMillis();
        s.runId = runId;
        out.collect(s);
    }

    static double round(double v) {
        return Math.round(v * 100.0) / 100.0;
    }
}
