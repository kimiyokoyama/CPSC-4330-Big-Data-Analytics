package edu.seattleu;

// Standard Hadoop Imports
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.io.Text;

// Java Imports
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Locale;

import javax.naming.Context;

/**
 * Library Search Engine 
 * 
 * Name: Kimi Yokoyama
 * Class: CPSC 4330 - Big Data Analytics
 * Assignment Name: #1 Building a Simple Search Engine
 *
 * Input:  YEAR<TAB>TITLE<TAB>TEXT
 * Output:      keyword<TAB>[year:title, year:title, ...]  (year descending)
 *
 * JOBS:
 *   Job 1: Tokenize + deduplicate + sort by (word asc, year desc, title asc)
 *   Job 2: Group by word and build final list string
 */

public class LibrarySearchEngine {

    public static class WordYearTitleKey implements WritableComparable<WordYearTitleKey> {
        private Text word = new Text();
        private IntWritable yearDesc = new IntWritable(); // store negative year for descending
        private Text title = new Text();

        public WordYearTitleKey() {}

        public WordYearTitleKey(String w, int year, String t) {
            this.word.set(w);
            this.yearDesc.set(-year); // negative makes ascending sort become year descending
            this.title.set(t);
        }

        public Text getWord() { return word; }
        public int getYear() { return -yearDesc.get(); } // convert back
        public Text getTitle() { return title; }

        @Override
        public void write(DataOutput out) throws IOException {
            word.write(out);
            yearDesc.write(out);
            title.write(out);
        }

        @Override
        public void readFields(DataInput in) throws IOException {
            word.readFields(in);
            yearDesc.readFields(in);
            title.readFields(in);
        }

        @Override
        public int compareTo(WordYearTitleKey other) {
            int c = this.word.compareTo(other.word);
            if (c != 0) return c;

            c = this.yearDesc.compareTo(other.yearDesc); // already negative => year descending
            if (c != 0) return c;

            return this.title.compareTo(other.title);
        }

        @Override
        public int hashCode() {
            int result = word.hashCode();
            result = 163 * result + yearDesc.hashCode();
            result = 163 * result + title.hashCode();
            return result;
        }

        @Override
        public boolean equals(Object o) {
            if (!(o instanceof WordYearTitleKey)) return false;
            WordYearTitleKey other = (WordYearTitleKey) o;
            return word.equals(other.word) && yearDesc.equals(other.yearDesc) && title.equals(other.title);
        }
    }

    // ----------------------------
    // Job 1 Mapper: emit unique doc refs as composite keys -> (WordYearTitleKey, NullWritable)
    // ----------------------------
    public static class Job1Mapper extends Mapper<LongWritable, Text, WordYearTitleKey, NullWritable> {
        private final WordYearTitleKey outKey = new WordYearTitleKey();

        @Override
        public void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String[] parts = value.toString().split("\t", 3);
            if (parts.length < 3) return;

            int year;
            try {
                year = Integer.parseInt(parts[0].trim());
            } catch (NumberFormatException e) {
                return;
            }

            String title = parts[1].trim();
            String text = parts[2];

            String[] tokens = text.toLowerCase(Locale.ROOT).split("\\W+");
            for (String w : tokens) {
                if (w.isEmpty()) continue;

                // set fields (reuse key object)
                outKey.word.set(w);
                outKey.yearDesc.set(-year);
                outKey.title.set(title);

                context.write(outKey, NullWritable.get());
            }
        }
    }

    // Job 1 Combiner: 
    public static class Job1Combiner extends Reducer<WordYearTitleKey, NullWritable, WordYearTitleKey, NullWritable> {
        @Override
        public void reduce(WordYearTitleKey key, Iterable<NullWritable> values, Context context)
                throws IOException, InterruptedException {
            context.write(key, NullWritable.get());
        }
    }

    // ----------------------------
    // Job 1 Partitioner: partition only by word
    // ----------------------------
    public static class WordOnlyPartitioner extends Partitioner<WordYearTitleKey, NullWritable> {
        @Override
        public int getPartition(WordYearTitleKey key, NullWritable value, int numReduceTasks) {
            return (key.getWord().hashCode() & Integer.MAX_VALUE) % numReduceTasks;
        }
    }

    // ----------------------------
    // Job 1 Reducer: emit "word \t year:title" once per unique composite key
    // Because the key includes yearDesc, reducer sees keys already sorted by year desc.
    // ----------------------------
    public static class Job1Reducer extends Reducer<WordYearTitleKey, NullWritable, Text, Text> {
        private final Text outWord = new Text();
        private final Text outDoc = new Text();

        @Override
        public void reduce(WordYearTitleKey key, Iterable<NullWritable> values, Context context)
                throws IOException, InterruptedException {

            outWord.set(key.getWord());
            outDoc.set(key.getYear() + ":" + key.getTitle().toString());
            context.write(outWord, outDoc);
        }
    }

    // ----------------------------
    // Job 2 Mapper: input line from Job 1: word \t year:title; output: (word, year:title)
    // ----------------------------
    public static class Job2Mapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text outWord = new Text();
        private final Text outDoc = new Text();

        @Override
        public void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String[] parts = value.toString().split("\t", 2);
            if (parts.length < 2) return;

            outWord.set(parts[0]);
            outDoc.set(parts[1]);
            context.write(outWord, outDoc);
        }
    }

    // ----------------------------
    // Job 2 Reducer: build final list of top 3 per word, values already in year-desc order 
    // ----------------------------
    public static class Job2Reducer extends Reducer<Text, Text, Text, Text> {

        // store top 3 using a small priority queue
        private static class Entry {
            Text word;
            Text list;
            int count;

            Entry(Text w, Text l, int c) {
                word = new Text(w);
                list = new Text(l);
                count = c;
            }
        }

        private java.util.PriorityQueue<Entry> top3 =
                new java.util.PriorityQueue<>(3, (a, b) -> Integer.compare(a.count, b.count));

        @Override
        public void reduce(Text word, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            StringBuilder sb = new StringBuilder();
            sb.append("[");

            int count = 0;
            boolean first = true;

            for (Text v : values) {
                if (!first) sb.append(", ");
                first = false;
                sb.append(v.toString());
                count++;
            }

            sb.append("]");

            Entry e = new Entry(word, new Text(sb.toString()), count);

            top3.add(e);
            if (top3.size() > 3) {
                top3.poll(); // remove smallest
            }
        }

        @Override
        protected void cleanup(Context context)
                throws IOException, InterruptedException {

            // output remaining top 3 (largest first)
            java.util.List<Entry> results = new java.util.ArrayList<>(top3);
            results.sort((a, b) -> Integer.compare(b.count, a.count));

            for (Entry e : results) {
                context.write(e.word, e.list);
            }
        }
    }


    // ----------------------------
    // Driver: runs 2 jobs where args -> <input> <temp_out> <final_out>
    // ----------------------------
    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("Usage: LibrarySearchEngine <input> <temp_out> <final_out>");
            System.exit(2);
        }

        Configuration conf = new Configuration();

        // JOB 1
        Job job1 = Job.getInstance(conf, "library-index-job1");
        job1.setJarByClass(LibrarySearchEngine.class);

        FileInputFormat.addInputPath(job1, new Path(args[0]));
        FileOutputFormat.setOutputPath(job1, new Path(args[1]));

        job1.setMapperClass(Job1Mapper.class);
        job1.setCombinerClass(Job1Combiner.class);
        job1.setPartitionerClass(WordOnlyPartitioner.class);
        job1.setReducerClass(Job1Reducer.class);

        job1.setMapOutputKeyClass(WordYearTitleKey.class);
        job1.setMapOutputValueClass(NullWritable.class);

        job1.setOutputKeyClass(Text.class);
        job1.setOutputValueClass(Text.class);

        if (!job1.waitForCompletion(true)) {
            System.exit(1);
        }

        // JOB 2
        Job job2 = Job.getInstance(conf, "library-index-job2");
        job2.setJarByClass(LibrarySearchEngine.class);

        FileInputFormat.addInputPath(job2, new Path(args[1]));
        FileOutputFormat.setOutputPath(job2, new Path(args[2]));

        job2.setMapperClass(Job2Mapper.class);
        job2.setReducerClass(Job2Reducer.class);

        job2.setMapOutputKeyClass(Text.class);
        job2.setMapOutputValueClass(Text.class);

        job2.setOutputKeyClass(Text.class);
        job2.setOutputValueClass(Text.class);

        System.exit(job2.waitForCompletion(true) ? 0 : 1);
    }
}
