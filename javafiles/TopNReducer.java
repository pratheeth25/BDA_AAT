import java.io.IOException;
import java.util.TreeMap;

import org.apache.hadoop.io.Text;

import org.apache.hadoop.mapreduce.Reducer;

public class TopNReducer
        extends Reducer<Text, Text, Text, Text> {

    private TreeMap<Double, String> topMap =
            new TreeMap<Double, String>();

    public void reduce(
            Text key,
            Iterable<Text> values,
            Context context)
            throws IOException, InterruptedException {

        String k = key.toString();

        if (!k.startsWith("TOPN|")) {
            return;
        }

        double total = 0;

        for (Text val : values) {
            total += Double.parseDouble(val.toString());
        }

        String customer =
                k.replace("TOPN|", "");

        topMap.put(total, customer);

        if (topMap.size() > 5) {
            topMap.remove(topMap.firstKey());
        }
    }

    protected void cleanup(Context context)
            throws IOException, InterruptedException {

        context.write(
                new Text("===== TOP 5 HIGHEST SPENDING CUSTOMERS ====="),
                new Text("")
        );

        for (Double amount :
                topMap.descendingKeySet()) {

            String pretty =
                    String.format(
                            "Total Spending = %.2f",
                            amount
                    );

            context.write(
                    new Text(topMap.get(amount)),
                    new Text(pretty)
            );
        }
    }
}