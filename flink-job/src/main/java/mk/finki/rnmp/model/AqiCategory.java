package mk.finki.rnmp.model;

public final class AqiCategory {
    private AqiCategory() {
    }

    public static String forPm25(Double pm25) {
        if (pm25 == null || pm25.isNaN()) {
            return "UNKNOWN";
        }
        if (pm25 <= 9.0) {
            return "GOOD";
        }
        if (pm25 <= 35.4) {
            return "MODERATE";
        }
        if (pm25 <= 55.4) {
            return "UNHEALTHY_FOR_SENSITIVE_GROUPS";
        }
        if (pm25 <= 125.4) {
            return "UNHEALTHY";
        }
        if (pm25 <= 225.4) {
            return "VERY_UNHEALTHY";
        }
        return "HAZARDOUS";
    }
}
