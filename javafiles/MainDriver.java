import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;

import org.apache.hadoop.io.Text;

import org.apache.hadoop.mapreduce.Job;

import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class MainDriver {

    public static void main(String[] args)
            throws Exception {

        Configuration conf =
                new Configuration();

        // ====================================
        // MAIN ANALYTICS JOB
        // ====================================

        Job job1 =
                Job.getInstance(
                        conf,
                        "Bank Analytics"
                );

        job1.setJarByClass(MainDriver.class);

        job1.setMapperClass(
                AvgTxnMapper.class
        );

        job1.setReducerClass(
                AvgTxnReducer.class
        );

        job1.setOutputKeyClass(Text.class);
        job1.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(
                job1,
                new Path(args[0])
        );

        FileOutputFormat.setOutputPath(
                job1,
                new Path(args[1])
        );

        boolean success =
                job1.waitForCompletion(true);

        // ====================================
        // TOP N JOB
        // ====================================

        Job job2 =
                Job.getInstance(
                        conf,
                        "Top N Customers"
                );

        job2.setJarByClass(MainDriver.class);

        job2.setMapperClass(
                AvgTxnMapper.class
        );

        job2.setReducerClass(
                TopNReducer.class
        );

        job2.setOutputKeyClass(Text.class);
        job2.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(
                job2,
                new Path(args[0])
        );

        FileOutputFormat.setOutputPath(
                job2,
                new Path(args[2])
        );

        System.exit(
                job2.waitForCompletion(true)
                        ? 0 : 1
        );
    }
}