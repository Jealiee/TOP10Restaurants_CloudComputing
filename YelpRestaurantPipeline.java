package it.unipi.cloud.yelp;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

public class YelpRestaurantPipeline extends Configured implements Tool {
    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 4) {
            System.err.println("Usage: YelpRestaurantPipeline <business_input> <review_input> <temp_output> <final_output> [topN=10] [minReviews=1] [reducers=2]");
            return 2;
        }
        Path businessInput = new Path(args[0]);
        Path reviewInput = new Path(args[1]);
        Path tempOutput = new Path(args[2]);
        Path finalOutput = new Path(args[3]);
        int topN = args.length >= 5 ? Integer.parseInt(args[4]) : 10;
        long minReviews = args.length >= 6 ? Long.parseLong(args[5]) : 1;
        int reducers = args.length >= 7 ? Integer.parseInt(args[6]) : 2;

        Configuration conf = getConf();
        conf.setInt("yelp.top.n", topN);
        conf.setLong("yelp.min.reviews", minReviews);

        FileSystem fs = FileSystem.get(conf);
        fs.delete(tempOutput, true);
        fs.delete(finalOutput, true);

        Job job1 = BusinessReviewAggregationJob.configure(conf, businessInput, reviewInput, tempOutput, reducers);
        if (!job1.waitForCompletion(true)) return 1;

        Job job2 = TopRestaurantsJob.configure(conf, tempOutput, finalOutput);
        return job2.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        int exitCode = ToolRunner.run(new YelpRestaurantPipeline(), args);
        System.exit(exitCode);
    }
}
