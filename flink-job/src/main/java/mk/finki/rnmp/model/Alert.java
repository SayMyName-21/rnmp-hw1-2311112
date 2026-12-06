package mk.finki.rnmp.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonInclude(JsonInclude.Include.NON_NULL)
public class Alert {
    public static final String HIGH_POLLUTION_SUSTAINED = "HIGH_POLLUTION_SUSTAINED";
    public static final String SENSOR_OFFLINE = "SENSOR_OFFLINE";
    public static final String RECOVERED = "RECOVERED";

    @JsonProperty("sensor_id")
    public String sensorId;
    @JsonProperty("alert_type")
    public String alertType;
    @JsonProperty("ts")
    public long ts;
    @JsonProperty("since")
    public Long since;
    @JsonProperty("last_seen")
    public Long lastSeen;
    @JsonProperty("duration_min")
    public Double durationMin;
    @JsonProperty("pm25")
    public Double pm25;
    @JsonProperty("max_pm25")
    public Double maxPm25;
    @JsonProperty("threshold")
    public Double threshold;
    @JsonProperty("message")
    public String message;
    @JsonProperty("processed_at")
    public long processedAt;
    @JsonProperty("run_id")
    public String runId;

    public Alert() {
    }

    public static Alert of(String sensorId, String type, long ts) {
        Alert a = new Alert();
        a.sensorId = sensorId;
        a.alertType = type;
        a.ts = ts;
        return a;
    }
}
