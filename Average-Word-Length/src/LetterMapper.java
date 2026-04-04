package stubs;
import java.io.IOException;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class LetterMapper extends Mapper<LongWritable, Text, Text, IntWritable> {

  @Override
  public void map(LongWritable key, Text value, Context context)
      throws IOException, InterruptedException {

	// Split the input line into tokens (words separated by whitespace)
	    String[] tokens = value.toString().split("\\s+");

	    for (String token : tokens) {

	        if (token.length() == 0) continue;

	        // Find first letter or digit
	        int i = 0;
	        while (i < token.length() && !Character.isLetterOrDigit(token.charAt(i))) {
	            i++;
	        }

	        if (i == token.length()) continue; // no letter/digit found

	        char first = token.charAt(i);

	        // Count only letters/digits for word length
	        int len = 0;
	        for (int j = 0; j < token.length(); j++) {
	            if (Character.isLetterOrDigit(token.charAt(j))) {
	                len++;
	            }
	        }

	        if (len == 0) continue;

	        context.write(
	            new Text(String.valueOf(first)),
	            new IntWritable(len)
	        );

	    }
  }
}
