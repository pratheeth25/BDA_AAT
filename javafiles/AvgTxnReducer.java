import java.io.IOException;

import org.apache.hadoop.io.Text;

import org.apache.hadoop.mapreduce.Reducer;

public class AvgTxnReducer
        extends Reducer<Text, Text, Text, Text> {

    public void reduce(
            Text key,
            Iterable<Text> values,
            Context context)
            throws IOException, InterruptedException {

        String k = key.toString();

        // ======================================
        // AVERAGE TRANSACTION
        // ======================================

        if (k.startsWith("AVG|")) {

            double sum = 0;
            int count = 0;

            for (Text val : values) {
                sum += Double.parseDouble(val.toString());
                count++;
            }

            double avg = sum / count;

            String pretty =
                    String.format(
                            "Average Transaction = %.2f",
                            avg
                    );

            context.write(
                    new Text(
                            k.replace("AVG|", "")
                    ),
                    new Text(pretty)
            );
        }

        // ======================================
        // MONTHLY TRANSACTION COUNT
        // ======================================

        else if (k.startsWith("MONTH|")) {

            int total = 0;

            for (Text val : values) {
                total += Integer.parseInt(val.toString());
            }

            String pretty =
                    String.format(
                            "Total Transactions = %d",
                            total
                    );

            context.write(
                    new Text(
                            k.replace("MONTH|", "")
                    ),
                    new Text(pretty)
            );
        }

        // ======================================
        // ACCOUNT TYPE ANALYSIS
        // ======================================

        else if (k.startsWith("TYPE|")) {

            double sum = 0;
            int count = 0;

            for (Text val : values) {
                sum += Double.parseDouble(val.toString());
                count++;
            }

            double avg = sum / count;

            String pretty =
                    String.format(
                            "Transactions=%d | Average=%.2f | Total=%.2f",
                            count,
                            avg,
                            sum
                    );

            context.write(
                    new Text(
                            k.replace("TYPE|", "")
                    ),
                    new Text(pretty)
            );
        }
    }
}