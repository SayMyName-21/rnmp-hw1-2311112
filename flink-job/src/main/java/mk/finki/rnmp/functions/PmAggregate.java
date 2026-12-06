package mk.finki.rnmp.functions;

import mk.finki.rnmp.model.PmAccumulator;
import mk.finki.rnmp.model.SensorReading;
import org.apache.flink.api.common.functions.AggregateFunction;

public class PmAggregate implements AggregateFunction<SensorReading, PmAccumulator, PmAccumulator> {

    @Override
    public PmAccumulator createAccumulator() {
        return new PmAccumulator();
    }

    @Override
    public PmAccumulator add(SensorReading r, PmAccumulator acc) {
        acc.count++;
        acc.sumPm25 += r.p2;
        acc.minPm25 = Math.min(acc.minPm25, r.p2);
        acc.maxPm25 = Math.max(acc.maxPm25, r.p2);
        if (r.hasValidPm10()) {
            acc.countPm10++;
            acc.sumPm10 += r.p1;
        }
        if (r.lat != null && r.lon != null) {
            acc.lat = r.lat;
            acc.lon = r.lon;
        }
        return acc;
    }

    @Override
    public PmAccumulator getResult(PmAccumulator acc) {
        return acc;
    }

    @Override
    public PmAccumulator merge(PmAccumulator a, PmAccumulator b) {
        PmAccumulator m = new PmAccumulator();
        m.count = a.count + b.count;
        m.sumPm25 = a.sumPm25 + b.sumPm25;
        m.minPm25 = Math.min(a.minPm25, b.minPm25);
        m.maxPm25 = Math.max(a.maxPm25, b.maxPm25);
        m.countPm10 = a.countPm10 + b.countPm10;
        m.sumPm10 = a.sumPm10 + b.sumPm10;
        m.lat = b.lat != null ? b.lat : a.lat;
        m.lon = b.lon != null ? b.lon : a.lon;
        return m;
    }
}
