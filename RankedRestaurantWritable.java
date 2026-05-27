package it.unipi.cloud.yelp;

import org.apache.hadoop.io.WritableComparable;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

public class RankedRestaurantWritable implements WritableComparable<RankedRestaurantWritable> {
    private double avgStars;
    private long reviewCount;
    private String name;
    private String city;
    private String state;
    private String businessId;

    public RankedRestaurantWritable() {}

    public RankedRestaurantWritable(double avgStars, long reviewCount, String name, String city, String state, String businessId) {
        this.avgStars = avgStars;
        this.reviewCount = reviewCount;
        this.name = name == null ? "" : name;
        this.city = city == null ? "" : city;
        this.state = state == null ? "" : state;
        this.businessId = businessId == null ? "" : businessId;
    }

    @Override
    public int compareTo(RankedRestaurantWritable other) {
        int c = -Double.compare(this.avgStars, other.avgStars);       // higher rating first
        if (c != 0) return c;
        c = -Long.compare(this.reviewCount, other.reviewCount);       // more reviews first
        if (c != 0) return c;
        c = this.name.compareTo(other.name);
        if (c != 0) return c;
        return this.businessId.compareTo(other.businessId);
    }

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
