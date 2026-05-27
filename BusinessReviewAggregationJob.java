package it.unipi.cloud.yelp;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.IOException;

public class BusinessReviewAggregationJob {

    public static class JoinMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final ObjectMapper mapper = new ObjectMapper();
        private final Text outKey = new Text();
        private final Text outValue = new Text();
        private boolean isBusinessFile;

        @Override
        protected void setup(Context context) {
            String fileName = ((FileSplit) context.getInputSplit()).getPath().getName().toLowerCase();
            isBusinessFile = fileName.contains("business");
        }

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            try {
                JsonNode root = mapper.readTree(value.toString());
                JsonNode idNode = root.get("business_id");
                if (idNode == null || idNode.asText().isEmpty()) return;
                String businessId = idNode.asText();
                outKey.set(businessId);

                if (isBusinessFile) {
                    String categories = text(root, "categories").toLowerCase();
                    if (!categories.contains("restaurants")) return;
                    String name = text(root, "name");
                    String city = text(root, "city");
                    String state = text(root, "state");
                    outValue.set("B\t" + safe(name) + "\t" + safe(city) + "\t" + safe(state));
                } else {
                    JsonNode starsNode = root.get("stars");
                    if (starsNode == null || !starsNode.isNumber()) return;
                    outValue.set("R\t" + starsNode.asDouble());
                }
                context.write(outKey, outValue);
            } catch (Exception ignored) {
                context.getCounter("YELP", "MALFORMED_JSON_LINES").increment(1);
            }
        }

        private static String text(JsonNode root, String field) {
            JsonNode n = root.get(field);
            return n == null || n.isNull() ? "" : n.asText();
        }
        private static String safe(String s) { return s == null ? "" : s.replace('\t', ' ').replace('\n', ' '); }
    }

    public static class AggregationReducer extends Reducer<Text, Text, Text, RestaurantStatsWritable> {
        private long minReviews;

        @Override
        protected void setup(Context context) {
            minReviews = context.getConfiguration().getLong("yelp.min.reviews", 1);
        }

        @Override
        protected void reduce(Text businessId, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            String name = null, city = "", state = "";
            double sum = 0.0;
            long count = 0;

            for (Text v : values) {
                String[] parts = v.toString().split("\t", -1);
                if (parts[0].equals("B")) {
                    name = parts.length > 1 ? parts[1] : "";
                    city = parts.length > 2 ? parts[2] : "";
                    state = parts.length > 3 ? parts[3] : "";
                } else if (parts[0].equals("R") && parts.length > 1) {
                    sum += Double.parseDouble(parts[1]);
                    count++;
                }
            }

            if (name != null && count >= minReviews) {
                double avg = sum / count;
                context.write(businessId, new RestaurantStatsWritable(avg, count, name, city, state, businessId.toString()));
            }
        }
    }

    public static Job configure(Configuration conf, Path businessInput, Path reviewInput, Path output, int reducers) throws IOException {
        Job job = Job.getInstance(conf, "Yelp Job 1 - join businesses with reviews and compute averages");
        job.setJarByClass(BusinessReviewAggregationJob.class);
        job.setMapperClass(JoinMapper.class);
        job.setReducerClass(AggregationReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(RestaurantStatsWritable.class);
        job.setNumReduceTasks(reducers);
        FileInputFormat.addInputPath(job, businessInput);
        FileInputFormat.addInputPath(job, reviewInput);
        FileOutputFormat.setOutputPath(job, output);
        return job;
    }
}
