import java.io.IOException;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * MAPPER: "Which hour of the day has the most taxi rides?"
 *
 * Hadoop gives this class one block of the data. It reads it line by line
 * (one line = one ride) and, for every ride, outputs:   <hour>  1
 * e.g. a ride picked up at 18:42 becomes  ("18", 1).
 * It doesn't add anything up; that's the reducer's job.
 */
public class RidesMapper extends Mapper<LongWritable, Text, Text, IntWritable> {

    private static final IntWritable ONE = new IntWritable(1);
    private final Text hour = new Text();

    @Override
    protected void map(LongWritable offset, Text line, Context context)
            throws IOException, InterruptedException {
        String[] fields = line.toString().trim().split(",");
        if (fields.length < 2) {
            return;                                  // skip broken lines
        }
        String pickup = fields[1];                   // e.g. "2024-01-01 18:42:55.000000"
        if (pickup.length() < 13) {
            return;                                  // too short to contain an hour
        }
        String h = pickup.substring(11, 13);         // characters 11-12 -> "18"
        if (h.chars().allMatch(Character::isDigit)) {
            hour.set(h);
            context.write(hour, ONE);                // output: ("18", 1)
        }
    }
}
