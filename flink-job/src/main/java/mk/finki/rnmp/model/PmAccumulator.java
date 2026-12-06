package mk.finki.rnmp.model;

public class PmAccumulator {
    public long count;
    public double sumPm25;
    public double minPm25 = Double.POSITIVE_INFINITY;
    public double maxPm25 = Double.NEGATIVE_INFINITY;
    public long countPm10;
    public double sumPm10;
    public Double lat;
    public Double lon;

    public PmAccumulator() {
    }
}
