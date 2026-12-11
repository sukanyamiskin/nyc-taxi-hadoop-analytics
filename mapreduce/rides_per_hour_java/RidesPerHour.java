import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * DRIVER: sets up the job and sends it to Hadoop (YARN).
 * Usage:  hadoop jar rides-per-hour.jar RidesPerHour <input folder> <output folder>
 */
public class RidesPerHour {
    public static void main(String[] args) throws Exception {
        Job job = Job.getInstance(new Configuration(), "Rides per hour (Java)");
        job.setJarByClass(RidesPerHour.class);

        job.setMapperClass(RidesMapper.class);
        job.setCombinerClass(RidesReducer.class);    // runs the reducer early on each mapper's output
        job.setReducerClass(RidesReducer.class);

        job.setOutputKeyClass(Text.class);           // key   = hour, e.g. "18"
        job.setOutputValueClass(IntWritable.class);  // value = number of rides

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
