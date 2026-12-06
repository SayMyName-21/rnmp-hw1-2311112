package mk.finki.rnmp.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public class SensorReading {
    public static final String FLUSH_SENSOR_ID = "__FLUSH__";

    @JsonProperty("sensor_id")
    public String sensorId;
    @JsonProperty("ts")
    public long ts;
    @JsonProperty("p1")
    public Double p1;
    @JsonProperty("p2")
    public Double p2;
    @JsonProperty("p0")
    public Double p0;
    @JsonProperty("lat")
    public Double lat;
    @JsonProperty("lon")
    public Double lon;
    @JsonProperty("flush")
    public boolean flush;

    public SensorReading() {
    }

    public boolean isFlushMarker() {
        return flush || FLUSH_SENSOR_ID.equals(sensorId);
    }

    public boolean hasValidPm25() {
        return p2 != null && !p2.isNaN() && p2 >= 0 && p2 <= 1000;
    }

    public boolean hasValidPm10() {
        return p1 != null && !p1.isNaN() && p1 >= 0 && p1 <= 2000;
    }

    @Override
    public String toString() {
        return "SensorReading{sensor_id=" + sensorId + ", ts=" + ts + ", p1=" + p1 + ", p2=" + p2 + ", p0=" + p0 + "}";
    }
}
