package it.unipi.cloud.yelp;

import org.apache.hadoop.io.Writable;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

public class RestaurantStatsWritable implements Writable {
    private double avgStars;
    private long reviewCount;
    private String name;
    private String city;
    private String state;
    private String businessId;

    public RestaurantStatsWritable() {}

    public RestaurantStatsWritable(double avgStars, long reviewCount, String name, String city, String state, String businessId) {
        this.avgStars = avgStars;
        this.reviewCount = reviewCount;
        this.name = clean(name);
        this.city = clean(city);
        this.state = clean(state);
        this.businessId = clean(businessId);
    }

    private static String clean(String s) { return s == null ? "" : s.replace('\t', ' ').replace('\n', ' '); }

    public double getAvgStars() { return avgStars; }
    public long getReviewCount() { return reviewCount; }
    public String getName() { return name; }
    public String getCity() { return city; }
    public String getState() { return state; }
    public String getBusinessId() { return businessId; }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeDouble(avgStars);
        out.writeLong(reviewCount);
        out.writeUTF(name);
        out.writeUTF(city);
        out.writeUTF(state);
        out.writeUTF(businessId);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        avgStars = in.readDouble();
        reviewCount = in.readLong();
        name = in.readUTF();
        city = in.readUTF();
        state = in.readUTF();
        businessId = in.readUTF();
    }

    @Override
    public String toString() {
        return String.format(java.util.Locale.US, "%.4f\t%d\t%s\t%s\t%s\t%s", avgStars, reviewCount, name, city, state, businessId);
    }
}
