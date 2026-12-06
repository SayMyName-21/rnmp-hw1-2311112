package mk.finki.rnmp.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonInclude(JsonInclude.Include.NON_NULL)
public class WindowStats {
    @JsonProperty("sensor_id")
    public String sensorId;
    @JsonProperty("window_start")
    public long windowStart;
    @JsonProperty("window_end")
    public long windowEnd;
    @JsonProperty("count")
    public long count;
    @JsonProperty("avg_pm25")
    public Double avgPm25;
    @JsonProperty("min_pm25")
    public Double minPm25;
    @JsonProperty("max_pm25")
    public Double maxPm25;
    @JsonProperty("avg_pm10")
    public Double avgPm10;
    @JsonProperty("aqi_category")
    public String aqiCategory;
    @JsonProperty("lat")
    public Double lat;
    @JsonProperty("lon")
    public Double lon;
    @JsonProperty("processed_at")
    public long processedAt;
    @JsonProperty("run_id")
    public String runId;

    public WindowStats() {
    }
}
