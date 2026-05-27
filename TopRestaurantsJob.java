package it.unipi.cloud.yelp;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.IOException;
import java.util.TreeSet;

public class TopRestaurantsJob {

    public static class LocalTopNMapper extends Mapper<LongWritable, Text, NullWritable, RankedRestaurantWritable> {
        private int topN;
        private final TreeSet<RankedRestaurantWritable> localTop = new TreeSet<>();

        @Override
        protected void setup(Context context) {
            topN = context.getConfiguration().getInt("yelp.top.n", 10);
        }

        @Override
        protected void map(LongWritable key, Text value, Context context) {
            String[] p = value.toString().split("\t", -1);
            if (p.length < 7) return;
            try {
                String businessId = p[0];
                double avgStars = Double.parseDouble(p[1]);
                long count = Long.parseLong(p[2]);
                RankedRestaurantWritable r = new RankedRestaurantWritable(avgStars, count, p[3], p[4], p[5], businessId);
                localTop.add(r);
                while (localTop.size() > topN) localTop.pollLast();
            } catch (Exception ignored) {}
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            for (RankedRestaurantWritable r : localTop) context.write(NullWritable.get(), r);
        }
    }

    public static class GlobalTopNReducer extends Reducer<NullWritable, RankedRestaurantWritable, Text, Text> {
        private int topN;
        private final TreeSet<RankedRestaurantWritable> globalTop = new TreeSet<>();

        @Override
        protected void setup(Context context) {
            topN = context.getConfiguration().getInt("yelp.top.n", 10);
        }

        @Override
        protected void reduce(NullWritable key, Iterable<RankedRestaurantWritable> values, Context context) {
            for (RankedRestaurantWritable v : values) {
                RankedRestaurantWritable copy = new RankedRestaurantWritable(
                        parseDouble(v.toString(), 0), parseLong(v.toString(), 1),
                        field(v.toString(), 2), field(v.toString(), 3), field(v.toString(), 4), field(v.toString(), 5));
                globalTop.add(copy);
                while (globalTop.size() > topN) globalTop.pollLast();
            }
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            int rank = 1;
            context.write(new Text("rank"), new Text("avg_stars\treview_count\tname\tcity\tstate\tbusiness_id"));
            for (RankedRestaurantWritable r : globalTop) {
                context.write(new Text(String.valueOf(rank++)), new Text(r.toString()));
            }
        }

        private static String field(String s, int i) { String[] p = s.split("\t", -1); return p.length > i ? p[i] : ""; }
        private static double parseDouble(String s, int i) { try { return Double.parseDouble(field(s, i)); } catch(Exception e){ return 0; } }
        private static long parseLong(String s, int i) { try { return Long.parseLong(field(s, i)); } catch(Exception e){ return 0; } }
    }

    public static Job configure(Configuration conf, Path input, Path output) throws IOException {
        Job job = Job.getInstance(conf, "Yelp Job 2 - global top restaurants ranking");
        job.setJarByClass(TopRestaurantsJob.class);
        job.setMapperClass(LocalTopNMapper.class);
        job.setReducerClass(GlobalTopNReducer.class);
        job.setMapOutputKeyClass(NullWritable.class);
        job.setMapOutputValueClass(RankedRestaurantWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setNumReduceTasks(1);
        FileInputFormat.addInputPath(job, input);
        FileOutputFormat.setOutputPath(job, output);
        return job;
    }
}
