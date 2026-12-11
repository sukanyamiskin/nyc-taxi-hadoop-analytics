import java.io.IOException;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * REDUCER: adds up the 1s for each hour.
 *
 * Between map and reduce, Hadoop SORTS and GROUPS all mapper output by key
 * (the "shuffle"), so this method is called once per hour with all its 1s:
 *     reduce("18", [1, 1, 1, ...])
 *
 * Output:  <hour>  TAB  <total rides>
 */
public class RidesReducer extends Reducer<Text, IntWritable, Text, IntWritable> {

    private final IntWritable total = new IntWritable();

    @Override
    protected void reduce(Text hour, Iterable<IntWritable> counts, Context context)
            throws IOException, InterruptedException {
        int sum = 0;
        for (IntWritable c : counts) {
            sum += c.get();                          // add up the 1s (or partial totals from the combiner)
        }
        total.set(sum);
        context.write(hour, total);                  // output: ("18", 1456754)
    }
}
