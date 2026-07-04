package com.lab.a2;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;
import java.io.IOException;
import java.text.SimpleDateFormat;

public class CleanMapper extends Mapper<LongWritable, Text, NullWritable, Text> {
    private MultipleOutputs<NullWritable, Text> mos;
    private SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd");
    private int totalColumns = 0; // 用于判断列数，可根据实际情况调整
    @Override
    protected void setup(Context context) {
        mos = new MultipleOutputs<>(context);
    }
    @Override
    protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString();
        if (line.startsWith("station_id")) {
            return;
        }
        String[] fields = line.split(",");
        if (fields.length < 4) {
            writeRejected(line, "fewer_columns");
            return;
        }
        String date = fields[1].trim();
        String cls = fields[3].trim();
        boolean dateValid = false;
        try {
            sdf.parse(date);
            dateValid = true;
        } catch (Exception e) {
            dateValid = false;
        }
        if (dateValid && !cls.isEmpty()) {
            mos.write("cleaned", NullWritable.get(), new Text(line), "clean");
        } else {
            String reason = "";
            if (!dateValid) reason = "invalid_date";
            if (cls.isEmpty()) reason += (reason.isEmpty() ? "" : ",") + "empty_class";
            writeRejected(line, reason);
        }
    }

    private void writeRejected(String line, String reason) throws IOException, InterruptedException {
        mos.write("rejected", NullWritable.get(), new Text(line), "reject");
    }
    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        if (mos != null) {
            mos.close();
        }
    }
}
