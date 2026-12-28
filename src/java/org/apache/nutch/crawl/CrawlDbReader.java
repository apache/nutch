/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.nutch.crawl;

import java.io.Closeable;
import java.io.DataOutputStream;
import java.io.File;
import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.net.MalformedURLException;
import java.net.URL;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Random;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.commons.jexl3.JexlScript;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.BytesWritable;
import org.apache.hadoop.io.FloatWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.MapFile;
import org.apache.hadoop.io.SequenceFile;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.io.compress.CompressionCodec;
import org.apache.hadoop.io.compress.GzipCodec;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.RecordWriter;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.TaskAttemptContext;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.MapFileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.SequenceFileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.mapreduce.lib.partition.HashPartitioner;
import org.apache.hadoop.util.ReflectionUtils;
import org.apache.hadoop.util.StringUtils;
import org.apache.hadoop.util.ToolRunner;
import org.apache.nutch.util.AbstractChecker;
import org.apache.nutch.util.JexlUtil;
import org.apache.nutch.util.NutchConfiguration;
import org.apache.nutch.util.NutchJob;
import org.apache.nutch.util.SegmentReaderUtil;
import org.apache.nutch.util.StringUtil;
import org.apache.nutch.util.TimingUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.core.JsonGenerationException;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.json.JsonWriteFeature;
import com.fasterxml.jackson.core.util.MinimalPrettyPrinter;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectWriter;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.tdunning.math.stats.MergingDigest;
import com.tdunning.math.stats.TDigest;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Read utility for the CrawlDB.
 */
public class CrawlDbReader extends AbstractChecker implements Closeable {

  private static final Logger LOG = LoggerFactory
      .getLogger(MethodHandles.lookup().lookupClass());

  /** Statistics key: number of entries with a NaN score */
  private static final String SCORE_NAN = "scNaN";

  /** Statistics key: number of entries with an infinite score */
  private static final String SCORE_INFINITE = "scInf";

  private MapFile.Reader[] readers = null;

  protected String crawlDb;

  private long lastModified = 0;

  private void openReaders(String crawlDb, Configuration config)
      throws IOException {
    Path crawlDbPath = new Path(crawlDb, CrawlDb.CURRENT_NAME);

    FileStatus stat = crawlDbPath.getFileSystem(config)
        .getFileStatus(crawlDbPath);
    long lastModified = stat.getModificationTime();

    synchronized (this) {
      if (readers != null) {
        if (this.lastModified == lastModified) {
          // CrawlDB not modified, reuse readers
          return;
        } else {
          // CrawlDB modified, close and re-open readers
          closeReaders();
        }
      }

      this.lastModified = lastModified;
      readers = MapFileOutputFormat.getReaders(crawlDbPath, config);
    }
  }

  private void closeReaders() {
    if (readers == null)
      return;
    for (int i = 0; i < readers.length; i++) {
      try {
        readers[i].close();
      } catch (Exception e) {

      }
    }
    readers = null;
  }

  @SuppressWarnings("serial")
  public static class JsonIndenter extends MinimalPrettyPrinter {

    @Override
    public void writeObjectFieldValueSeparator(JsonGenerator jg)
        throws IOException, JsonGenerationException {
      jg.writeRaw(": ");
    }

    @Override
    public void writeObjectEntrySeparator(JsonGenerator jg)
        throws IOException, JsonGenerationException {
      jg.writeRaw(", ");
    }
  }

  public static class CrawlDatumCsvOutputFormat
      extends FileOutputFormat<Text, CrawlDatum> {
    protected static class LineRecordWriter
        extends RecordWriter<Text, CrawlDatum> {
      private DataOutputStream out;

      public LineRecordWriter(DataOutputStream out) {
        this.out = out;
        try {
          out.write(
              "Url,Status code,Status name,Fetch Time,Modified Time,Retries since fetch,Retry interval seconds,Retry interval days,Score,Signature,Metadata\n"
                  .getBytes(UTF_8));
        } catch (IOException e) {
          LOG.error("Failed to write header line", e);
        }
      }

      @Override
      public synchronized void write(Text key, CrawlDatum value)
          throws IOException {
        out.writeByte('"');
        out.write(key.getBytes(), 0, key.getLength());
        out.writeByte('"');
        out.writeByte(',');
        out.write(Integer.toString(value.getStatus()).getBytes(UTF_8));
        out.writeByte(',');
        out.writeByte('"');
        out.write(CrawlDatum.getStatusName(value.getStatus()).getBytes(UTF_8));
        out.writeByte('"');
        out.writeByte(',');
        out.write(new Date(value.getFetchTime()).toString().getBytes(UTF_8));
        out.writeByte(',');
        out.write(new Date(value.getModifiedTime()).toString().getBytes(UTF_8));
        out.writeByte(',');
        out.write(
            Integer.toString(value.getRetriesSinceFetch()).getBytes(UTF_8));
        out.writeByte(',');
        out.write(Float.toString(value.getFetchInterval()).getBytes(UTF_8));
        out.writeByte(',');
        out.write(Float
            .toString(
                (value.getFetchInterval() / FetchSchedule.SECONDS_PER_DAY))
            .getBytes(UTF_8));
        out.writeByte(',');
        out.write(Float.toString(value.getScore()).getBytes(UTF_8));
        out.writeByte(',');
        out.writeByte('"');
        out.write(value.getSignature() != null
            ? StringUtil.toHexString(value.getSignature()).getBytes(UTF_8)
            : "null".getBytes(UTF_8));
        out.writeByte('"');
        out.writeByte(',');
        out.writeByte('"');
        if (value.getMetaData() != null) {
          for (Entry<Writable, Writable> e : value.getMetaData().entrySet()) {
            out.write(e.getKey().toString().getBytes(UTF_8));
            out.writeByte(':');
            out.write(e.getValue().toString().getBytes(UTF_8));
            out.write("|||".getBytes(UTF_8));
          }
        }
        out.writeByte('"');

        out.writeByte('\n');
      }

      @Override
      public synchronized void close(TaskAttemptContext context)
          throws IOException {
        out.close();
      }
    }

    @Override
    public RecordWriter<Text, CrawlDatum> getRecordWriter(
        TaskAttemptContext context) throws IOException {
      Configuration conf = context.getConfiguration();
      boolean isCompressed = FileOutputFormat.getCompressOutput(context);
      CompressionCodec codec = null;
      String extension = "";
      if (isCompressed) {
        Class<? extends CompressionCodec> codecClass = getOutputCompressorClass(
            context, GzipCodec.class);
        codec = ReflectionUtils.newInstance(codecClass, conf);
        extension = codec.getDefaultExtension();
      }
      Path file = getDefaultWorkFile(context, extension);
      FileSystem fs = file.getFileSystem(conf);
      FSDataOutputStream fileOut = fs.create(file, false);
      if (isCompressed) {
        return new LineRecordWriter(
            new DataOutputStream(codec.createOutputStream(fileOut)));
      } else {
        return new LineRecordWriter(fileOut);
      }
    }
  }

  public static class CrawlDatumJsonOutputFormat
      extends FileOutputFormat<Text, CrawlDatum> {
    protected static class LineRecordWriter
        extends RecordWriter<Text, CrawlDatum> {
      private DataOutputStream out;
      private ObjectMapper jsonMapper = new ObjectMapper();
      private ObjectWriter jsonWriter;

      public LineRecordWriter(DataOutputStream out) {
        this.out = out;
        jsonMapper.getFactory().configure(
            JsonWriteFeature.ESCAPE_NON_ASCII.mappedFeature(), true);
        SimpleModule module = new SimpleModule();
        module.addSerializer(Writable.class, new WritableSerializer());
        jsonMapper.registerModule(module);
        jsonWriter = jsonMapper.writer(new JsonIndenter());
      }

      @Override
      public synchronized void write(Text key, CrawlDatum value)
          throws IOException {
        Map<String, Object> data = new LinkedHashMap<String, Object>();
        data.put("url", key.toString());
        data.put("statusCode", value.getStatus());
        data.put("statusName", CrawlDatum.getStatusName(value.getStatus()));
        data.put("fetchTime", new Date(value.getFetchTime()).toString());
        data.put("modifiedTime", new Date(value.getModifiedTime()).toString());
        data.put("retriesSinceFetch", value.getRetriesSinceFetch());
        data.put("retryIntervalSeconds", value.getFetchInterval());
        data.put("retryIntervalDays", (value.getFetchInterval() / FetchSchedule.SECONDS_PER_DAY));
        data.put("score", value.getScore());
        data.put("signature",
            (value.getSignature() != null
                ? StringUtil.toHexString(value.getSignature())
                : "null"));
        Map<String, Object> metaData = null;
        if (value.getMetaData() != null) {
          metaData = new LinkedHashMap<String, Object>();
          for (Entry<Writable, Writable> e : value.getMetaData().entrySet()) {
            metaData.put(e.getKey().toString(), e.getValue());
          }
        }
        if (metaData != null) {
          data.put("metadata", metaData);
        } else {
          data.put("metadata", "");
        }
        out.write(jsonWriter.writeValueAsBytes(data));
        out.writeByte('\n');
      }

      @Override
      public synchronized void close(TaskAttemptContext context)
          throws IOException {
        out.close();
      }
    }

    @Override
    public RecordWriter<Text, CrawlDatum> getRecordWriter(
        TaskAttemptContext context) throws IOException {
      Configuration conf = context.getConfiguration();
      boolean isCompressed = FileOutputFormat.getCompressOutput(context);
      CompressionCodec codec = null;
      String extension = "";
      if (isCompressed) {
        Class<? extends CompressionCodec> codecClass = getOutputCompressorClass(
            context, GzipCodec.class);
        codec = ReflectionUtils.newInstance(codecClass, conf);
        extension = codec.getDefaultExtension();
      }
      Path file = getDefaultWorkFile(context, extension);
      FileSystem fs = file.getFileSystem(conf);
      FSDataOutputStream fileOut = fs.create(file, false);
      if (isCompressed) {
        return new LineRecordWriter(
            new DataOutputStream(codec.createOutputStream(fileOut)));
      } else {
        return new LineRecordWriter(fileOut);
      }
    }

    public static class WritableSerializer extends JsonSerializer<Writable> {
      @Override
      public void serialize(Writable obj, JsonGenerator jgen,
          SerializerProvider provider) throws IOException {
        if (obj instanceof org.apache.hadoop.io.NullWritable) {
          jgen.writeNull();
        } else if (obj instanceof org.apache.hadoop.io.BooleanWritable) {
          jgen.writeBoolean(((org.apache.hadoop.io.BooleanWritable) obj).get());
        } else if (obj instanceof org.apache.hadoop.io.IntWritable) {
          jgen.writeNumber(((org.apache.hadoop.io.IntWritable) obj).get());
        } else if (obj instanceof org.apache.hadoop.io.VIntWritable) {
          jgen.writeNumber(((org.apache.hadoop.io.VIntWritable) obj).get());
        } else if (obj instanceof org.apache.hadoop.io.LongWritable) {
          jgen.writeNumber(((org.apache.hadoop.io.LongWritable) obj).get());
        } else if (obj instanceof org.apache.hadoop.io.VLongWritable) {
          jgen.writeNumber(((org.apache.hadoop.io.VLongWritable) obj).get());
        } else if (obj instanceof org.apache.hadoop.io.ByteWritable) {
          jgen.writeNumber(((org.apache.hadoop.io.ByteWritable) obj).get());
        } else if (obj instanceof org.apache.hadoop.io.FloatWritable) {
          jgen.writeNumber(((org.apache.hadoop.io.FloatWritable) obj).get());
        } else if (obj instanceof org.apache.hadoop.io.DoubleWritable) {
          jgen.writeNumber(((org.apache.hadoop.io.DoubleWritable) obj).get());
        } else if (obj instanceof org.apache.hadoop.io.BytesWritable) {
          jgen.writeBinary(
              ((org.apache.hadoop.io.BytesWritable) obj).getBytes(), 0,
              ((org.apache.hadoop.io.BytesWritable) obj).getLength());
        } else {
          jgen.writeString(obj.toString());
        }
      }
    }
  }

  public static class CrawlDbStatMapper
      extends Mapper<Text, CrawlDatum, Text, NutchWritable> {
    NutchWritable COUNT_1 = new NutchWritable(new LongWritable(1));
    private boolean sort = false;

    @Override
    public void setup(
        Mapper<Text, CrawlDatum, Text, NutchWritable>.Context context) {
      Configuration conf = context.getConfiguration();
      sort = conf.getBoolean("db.reader.stats.sort", false);
    }

    @Override
    public void map(Text key, CrawlDatum value, Context context)
        throws IOException, InterruptedException {
      context.write(new Text("T"), COUNT_1);
      context.write(new Text("status " + value.getStatus()), COUNT_1);
      context.write(new Text("retry " + value.getRetriesSinceFetch()), COUNT_1);

      if (Float.isNaN(value.getScore())) {
        context.write(new Text(SCORE_NAN), COUNT_1);
      } else if (Float.isInfinite(value.getScore())) {
        // NUTCH-3102: infinite scores are counted but excluded from the score
        // statistics: they break the t-digest used to calculate the score
        // quantiles and make min/max/average meaningless
        context.write(new Text(SCORE_INFINITE), COUNT_1);
      } else {
        NutchWritable score = new NutchWritable(
            new FloatWritable(value.getScore()));
        context.write(new Text("sc"), score);
        context.write(new Text("sct"), score);
        context.write(new Text("scd"), score);
      }

      // fetch time (in minutes to prevent from overflows when summing up)
      NutchWritable fetchTime = new NutchWritable(
          new LongWritable(value.getFetchTime() / (1000 * 60)));
      context.write(new Text("ft"), fetchTime);
      context.write(new Text("ftt"), fetchTime);

      // fetch interval (in seconds)
      NutchWritable fetchInterval = new NutchWritable(
          new LongWritable(value.getFetchInterval()));
      context.write(new Text("fi"), fetchInterval);
      context.write(new Text("fit"), fetchInterval);

      if (sort) {
        try {
          URL u = new URL(key.toString());
          String host = u.getHost();
          context.write(new Text("status " + value.getStatus() + " " + host),
              COUNT_1);
        } catch (MalformedURLException e) {
          LOG.error("Failed to get host from URL {}: {}", key.toString(), e.getMessage());
        }
      }
    }
  }

  /**
   * Written as value of the score digest (key <code>scd</code>) in place of the
   * serialized t-digest if merging the score digests failed (NUTCH-3102). The
   * score quantiles are not available then.
   */
  static final NutchWritable SCORE_DIGEST_FAILED = new NutchWritable(
      new LongWritable(-1));

  /**
   * Deserialize a score digest (t-digest).
   *
   * @param digest
   *          the serialized t-digest (only the first
   *          {@link BytesWritable#getLength()} bytes are read)
   * @return the t-digest
   * @throws IllegalArgumentException
   *           if the minimum or maximum of the t-digest is NaN. This happens if
   *           many infinite values were added to it: some of its centroids then
   *           have a NaN mean, which makes merging it with other t-digests fail
   *           and the quantiles calculated from it wrong (NUTCH-3102)
   */
  static MergingDigest readScoreDigest(BytesWritable digest) {
    MergingDigest tdigest = MergingDigest
        .fromBytes(ByteBuffer.wrap(digest.getBytes(), 0, digest.getLength()));
    if (Double.isNaN(tdigest.getMin()) || Double.isNaN(tdigest.getMax())) {
      throw new IllegalArgumentException(
          "score digest has a NaN minimum or maximum");
    }
    return tdigest;
  }

  /**
   * Merge two values of the score digest (key <code>scd</code>).
   *
   * @param first
   *          a serialized t-digest or the value of {@link #SCORE_DIGEST_FAILED}
   * @param second
   *          a serialized t-digest or the value of {@link #SCORE_DIGEST_FAILED}
   * @return the serialized merged t-digest, or the value of
   *         {@link #SCORE_DIGEST_FAILED} if merging fails or already failed for
   *         one of the values
   */
  static Writable mergeScoreDigests(Writable first, Writable second) {
    if (!(first instanceof BytesWritable firstBytes)
        || !(second instanceof BytesWritable secondBytes)) {
      // merging score digests already failed
      return SCORE_DIGEST_FAILED.get();
    }
    try {
      MergingDigest tdigest = readScoreDigest(firstBytes);
      tdigest.add(readScoreDigest(secondBytes));
      ByteBuffer tdigestBytes = ByteBuffer.allocate(tdigest.smallByteSize());
      tdigest.asSmallBytes(tdigestBytes);
      return new BytesWritable(tdigestBytes.array());
    } catch (IllegalArgumentException e) {
      // NUTCH-3102: merging fails if a digest holds NaN centroids
      LOG.warn("Failed to merge score digests,"
          + " score quantiles are not available: {}", e.getMessage());
      return SCORE_DIGEST_FAILED.get();
    }
  }

  public static class CrawlDbStatReducer
      extends Reducer<Text, NutchWritable, Text, NutchWritable> {

    @Override
    public void setup(
        Reducer<Text, NutchWritable, Text, NutchWritable>.Context context) {
    }

    @Override
    public void reduce(Text key, Iterable<NutchWritable> values,
        Context context) throws IOException, InterruptedException {
      String k = key.toString();
      if (k.equals("T") || k.startsWith("status") || k.startsWith("retry")
          || k.equals("ftt") || k.equals("fit") || k.equals(SCORE_NAN)
          || k.equals(SCORE_INFINITE)) {
        // sum all values for this key
        long sum = 0;
        for (NutchWritable value : values) {
          sum += ((LongWritable) value.get()).get();
        }
        // output sum
        context.write(key, new NutchWritable(new LongWritable(sum)));
      } else if (k.equals("sc")) {
        float min = Float.MAX_VALUE;
        float max = Float.NEGATIVE_INFINITY;
        for (NutchWritable nvalue : values) {
          float value = ((FloatWritable) nvalue.get()).get();
          if (max < value) {
            max = value;
          }
          if (min > value) {
            min = value;
          }
        }
        context.write(key, new NutchWritable(new FloatWritable(min)));
        context.write(key, new NutchWritable(new FloatWritable(max)));
      } else if (k.equals("ft") || k.equals("fi")) {
        long min = Long.MAX_VALUE;
        long max = Long.MIN_VALUE;
        for (NutchWritable nvalue : values) {
          long value = ((LongWritable) nvalue.get()).get();
          if (max < value) {
            max = value;
          }
          if (min > value) {
            min = value;
          }
        }
        context.write(key, new NutchWritable(new LongWritable(min)));
        context.write(key, new NutchWritable(new LongWritable(max)));
      } else if (k.equals("sct")) {
        float cnt = 0.0f;
        for (NutchWritable nvalue : values) {
          float value = ((FloatWritable) nvalue.get()).get();
          cnt += value;
        }
        context.write(key, new NutchWritable(new FloatWritable(cnt)));
      } else if (k.equals("scd")) {
        MergingDigest tdigest = null;
        try {
          for (NutchWritable nvalue : values) {
            Writable value = nvalue.get();
            if (value instanceof LongWritable) {
              // marker: merging score digests failed in a combiner
              context.write(key, SCORE_DIGEST_FAILED);
              return;
            } else if (value instanceof BytesWritable bytes) {
              MergingDigest tdig = readScoreDigest(bytes);
              if (tdigest == null) {
                tdigest = tdig;
              } else {
                tdigest.add(tdig);
              }
            } else if (value instanceof FloatWritable) {
              float val = ((FloatWritable) value).get();
              if (Float.isFinite(val)) {
                if (tdigest == null) {
                  tdigest = (MergingDigest) TDigest.createMergingDigest(100.0);
                }
                tdigest.add(val);
              }
            }
          }
        } catch (IllegalArgumentException e) {
          // NUTCH-3102: merging fails if a digest holds NaN centroids
          LOG.warn("Failed to merge score digests,"
              + " score quantiles are not available: {}", e.getMessage());
          context.write(key, SCORE_DIGEST_FAILED);
          return;
        }
        if (tdigest == null) {
          return;
        }
        ByteBuffer tdigestBytes = ByteBuffer.allocate(tdigest.smallByteSize());
        tdigest.asSmallBytes(tdigestBytes);
        context.write(key,
            new NutchWritable(new BytesWritable(tdigestBytes.array())));
      }
    }
  }

  public static class CrawlDbTopNMapper
      extends Mapper<Text, CrawlDatum, FloatWritable, Text> {
    private static final FloatWritable fw = new FloatWritable();
    private float min = 0.0f;

    @Override
    public void setup(
        Mapper<Text, CrawlDatum, FloatWritable, Text>.Context context) {
      Configuration conf = context.getConfiguration();
      min = conf.getFloat("db.reader.topn.min", 0.0f);
    }

    @Override
    public void map(Text key, CrawlDatum value, Context context)
        throws IOException, InterruptedException {
      if (value.getScore() < min)
        return; // don't collect low-scoring records
      fw.set(-value.getScore()); // reverse sorting order
      context.write(fw, key); // invert mapping: score -> url
    }
  }

  public static class CrawlDbTopNReducer
      extends Reducer<FloatWritable, Text, FloatWritable, Text> {
    private long topN;
    private long count = 0L;

    @Override
    public void reduce(FloatWritable key, Iterable<Text> values,
        Context context) throws IOException, InterruptedException {
      for (Text value : values) {
        if (count < topN) {
          key.set(-key.get());
          context.write(key, value);
          count++;
        }
      }
    }

    @Override
    public void setup(
        Reducer<FloatWritable, Text, FloatWritable, Text>.Context context) {
      Configuration conf = context.getConfiguration();
      topN = conf.getLong("db.reader.topn", 100)
          / Integer.parseInt(conf.get("mapreduce.job.reduces"));
    }
  }

  @Override
  public void close() {
    closeReaders();
  }

  // package-private for testing
  TreeMap<String, Writable> processStatJobHelper(String crawlDb,
      Configuration config, boolean sort)
      throws IOException, InterruptedException, ClassNotFoundException {
    Path tmpFolder = new Path(crawlDb, "stat_tmp" + System.currentTimeMillis());

    Job job = Job.getInstance(config, "Nutch CrawlDbReader: " + crawlDb);
    config = job.getConfiguration();
    config.setBoolean("db.reader.stats.sort", sort);

    FileInputFormat.addInputPath(job, new Path(crawlDb, CrawlDb.CURRENT_NAME));
    job.setInputFormatClass(SequenceFileInputFormat.class);

    job.setJarByClass(CrawlDbReader.class);
    job.setMapperClass(CrawlDbStatMapper.class);
    job.setCombinerClass(CrawlDbStatReducer.class);
    job.setReducerClass(CrawlDbStatReducer.class);

    FileOutputFormat.setOutputPath(job, tmpFolder);
    job.setOutputFormatClass(SequenceFileOutputFormat.class);
    job.setOutputKeyClass(Text.class);
    job.setOutputValueClass(NutchWritable.class);

    // https://issues.apache.org/jira/browse/NUTCH-1029
    config.setBoolean("mapreduce.fileoutputcommitter.marksuccessfuljobs",
        false);
    FileSystem fileSystem = tmpFolder.getFileSystem(config);
    try {
      boolean success = job.waitForCompletion(true);
      if (!success) {
        String message = NutchJob.getJobFailureLogMessage("CrawlDbReader", job);
        LOG.error(message);
        fileSystem.delete(tmpFolder, true);
        throw new RuntimeException(message);
      }
    } catch (IOException | InterruptedException | ClassNotFoundException e) {
      LOG.error(StringUtils.stringifyException(e));
      fileSystem.delete(tmpFolder, true);
      throw e;
    }

    // reading the result
    SequenceFile.Reader[] readers = SegmentReaderUtil.getReaders(tmpFolder,
        config);

    Text key = new Text();
    NutchWritable value = new NutchWritable();

    TreeMap<String, Writable> stats = new TreeMap<>();
    for (int i = 0; i < readers.length; i++) {
      SequenceFile.Reader reader = readers[i];
      while (reader.next(key, value)) {
        String k = key.toString();
        Writable val = stats.get(k);
        if (val == null) {
          stats.put(k, value.get());
          continue;
        }
        if (k.equals("sc")) {
          float min = Float.MAX_VALUE;
          float max = Float.NEGATIVE_INFINITY;
          if (stats.containsKey("scn")) {
            min = ((FloatWritable) stats.get("scn")).get();
          } else {
            min = ((FloatWritable) stats.get("sc")).get();
          }
          if (stats.containsKey("scx")) {
            max = ((FloatWritable) stats.get("scx")).get();
          } else {
            max = ((FloatWritable) stats.get("sc")).get();
          }
          float fvalue = ((FloatWritable) value.get()).get();
          if (min > fvalue) {
            min = fvalue;
          }
          if (max < fvalue) {
            max = fvalue;
          }
          stats.put("scn", new FloatWritable(min));
          stats.put("scx", new FloatWritable(max));
        } else if (k.equals("ft") || k.equals("fi")) {
          long min = Long.MAX_VALUE;
          long max = Long.MIN_VALUE;
          String minKey = k + "n";
          String maxKey = k + "x";
          if (stats.containsKey(minKey)) {
            min = ((LongWritable) stats.get(minKey)).get();
          } else if (stats.containsKey(k)) {
            min = ((LongWritable) stats.get(k)).get();
          }
          if (stats.containsKey(maxKey)) {
            max = ((LongWritable) stats.get(maxKey)).get();
          } else if (stats.containsKey(k)) {
            max = ((LongWritable) stats.get(k)).get();
          }
          long lvalue = ((LongWritable) value.get()).get();
          if (min > lvalue) {
            min = lvalue;
          }
          if (max < lvalue) {
            max = lvalue;
          }
          stats.put(k + "n", new LongWritable(min));
          stats.put(k + "x", new LongWritable(max));
        } else if (k.equals("sct")) {
          FloatWritable fvalue = (FloatWritable) value.get();
          ((FloatWritable) val).set(((FloatWritable) val).get() + fvalue.get());
        } else if (k.equals("scd")) {
          stats.put(k, mergeScoreDigests(val, value.get()));
        } else {
          LongWritable lvalue = (LongWritable) value.get();
          ((LongWritable) val).set(((LongWritable) val).get() + lvalue.get());
        }
      }
      reader.close();
    }
    // remove score, fetch interval, and fetch time
    // (used for min/max calculation)
    stats.remove("sc");
    stats.remove("fi");
    stats.remove("ft");
    // removing the tmp folder
    fileSystem.delete(tmpFolder, true);
    return stats;
  }

  /**
   * Number of CrawlDb entries with a finite score, i.e. the entries included in
   * the score statistics (min, max, average, quantiles).
   *
   * @param stats
   *          statistics returned by the CrawlDb statistics job
   * @param totalCnt
   *          total number of CrawlDb entries
   * @return the number of entries with a score which is neither NaN nor
   *         infinite
   */
  private static long getFiniteScoreCount(Map<String, Writable> stats,
      long totalCnt) {
    long cnt = totalCnt;
    for (String k : new String[] { SCORE_NAN, SCORE_INFINITE }) {
      if (stats.get(k) instanceof LongWritable excluded) {
        cnt -= excluded.get();
      }
    }
    return cnt;
  }

  public void processStatJob(String crawlDb, Configuration config, boolean sort)
      throws IOException, InterruptedException, ClassNotFoundException {

    double quantiles[] = { .01, .05, .1, .2, .25, .3, .4, .5, .6, .7, .75, .8,
        .9, .95, .99 };
    if (config.get("db.stats.score.quantiles") != null) {
      List<Double> qs = new ArrayList<>();
      for (String s : config.getStrings("db.stats.score.quantiles")) {
        try {
          double d = Double.parseDouble(s);
          if (d >= 0.0 && d <= 1.0) {
            qs.add(d);
          } else {
            LOG.warn(
                "Skipping quantile {} not in range in db.stats.score.quantiles",
                s);
          }
        } catch (NumberFormatException e) {
          LOG.warn(
              "Skipping bad floating point number {} in db.stats.score.quantiles: {}",
              s, e.getMessage());
        }
        quantiles = new double[qs.size()];
        int i = 0;
        for (Double q : qs) {
          quantiles[i++] = q;
        }
        Arrays.sort(quantiles);
      }
    }

    LOG.info("CrawlDb statistics start: {}", crawlDb);
    TreeMap<String, Writable> stats = processStatJobHelper(crawlDb, config,
        sort);

    LOG.info("Statistics for CrawlDb: {}", crawlDb);
    LongWritable totalCnt = new LongWritable(0);
    if (stats.containsKey("T")) {
      totalCnt = ((LongWritable) stats.get("T"));
      stats.remove("T");
    }
    LOG.info("TOTAL urls:\t{}", totalCnt.get());
    long finiteScoreCnt = getFiniteScoreCount(stats, totalCnt.get());
    for (Map.Entry<String, Writable> entry : stats.entrySet()) {
      String k = entry.getKey();
      long value = 0;
      double fvalue = 0.0;
      byte[] bytesValue = null;
      int bytesLength = 0;
      Writable val = entry.getValue();
      if (val instanceof LongWritable) {
        value = ((LongWritable) val).get();
      } else if (val instanceof FloatWritable) {
        fvalue = ((FloatWritable) val).get();
      } else if (val instanceof BytesWritable) {
        bytesValue = ((BytesWritable) val).getBytes();
        bytesLength =  ((BytesWritable) val).getLength();
      }
      if (k.equals("scn")) {
        LOG.info("min score:\t{}", fvalue);
      } else if (k.equals("scx")) {
        LOG.info("max score:\t{}", fvalue);
      } else if (k.equals("sct")) {
        LOG.info("avg score:\t{}", (fvalue / finiteScoreCnt));
      } else if (k.equals(SCORE_NAN)) {
        LOG.info("score == NaN:\t{}", value);
      } else if (k.equals(SCORE_INFINITE)) {
        LOG.info("score == +/-Infinity:\t{}", value);
        LOG.warn("{} CrawlDb entries have an infinite score. They are"
            + " excluded from the score statistics. Infinite scores usually"
            + " mean that the scores computed by a scoring filter overflowed.",
            value);
      } else if (k.equals("ftn")) {
        LOG.info("earliest fetch time:\t{}", new Date(1000 * 60 * value));
      } else if (k.equals("ftx")) {
        LOG.info("latest fetch time:\t{}", new Date(1000 * 60 * value));
      } else if (k.equals("ftt")) {
        LOG.info("avg of fetch times:\t{}",
            new Date(1000 * 60 * (value / totalCnt.get())));
      } else if (k.equals("fin")) {
        LOG.info("shortest fetch interval:\t{}",
            TimingUtil.secondsToDaysHMS(value));
      } else if (k.equals("fix")) {
        LOG.info("longest fetch interval:\t{}",
            TimingUtil.secondsToDaysHMS(value));
      } else if (k.equals("fit")) {
        LOG.info("avg fetch interval:\t{}",
            TimingUtil.secondsToDaysHMS(value / totalCnt.get()));
      } else if (k.startsWith("status")) {
        String[] st = k.split(" ");
        int code = Integer.parseInt(st[1]);
        if (st.length > 2)
          LOG.info("   {} :\t{}", st[2], val);
        else
          LOG.info("{} {} ({}):\t{}", st[0], code,
              CrawlDatum.getStatusName((byte) code), val);
      } else if (k.equals("scd")) {
        if (bytesValue == null) {
          LOG.info("score quantiles:\tnot available"
              + " (failed to merge score digests, see warnings)");
          continue;
        }
        MergingDigest tdigest = MergingDigest
            .fromBytes(ByteBuffer.wrap(bytesValue, 0, bytesLength));
        for (double q : quantiles) {
          LOG.info("score quantile {}:\t{}", q, tdigest.quantile(q));
        }
      } else {
        LOG.info("{}:\t{}", k, val);
      }
    }
    LOG.info("CrawlDb statistics: done");
  }

  public CrawlDatum get(String crawlDb, String url, Configuration config)
      throws IOException {
    Text key = new Text(url);
    CrawlDatum val = new CrawlDatum();
    openReaders(crawlDb, config);
    CrawlDatum res = (CrawlDatum) MapFileOutputFormat.getEntry(readers,
        new HashPartitioner<>(), key, val);
    return res;
  }

  @Override
  protected int process(String line, StringBuilder output) throws Exception {
    Job job = Job.getInstance(getConf(), "Nutch CrawlDbReader: process " + crawlDb);
    Configuration config = job.getConfiguration();
    readUrl(this.crawlDb, line, config, output);
    return 0;
  }

  public void readUrl(String crawlDb, String url, Configuration config,
      StringBuilder output) throws IOException {
    CrawlDatum res = get(crawlDb, url, config);
    output.append("URL: " + url + "\n");
    if (res != null) {
      output.append(res);
    } else {
      output.append("not found");
    }
    output.append("\n");
  }

  public void processDumpJob(String crawlDb, String output,
      Configuration config, String format, String regex, String status,
      Integer retry, String expr, Float sample)
      throws IOException, ClassNotFoundException, InterruptedException {
    LOG.info("CrawlDb dump: starting");
    LOG.info("CrawlDb db: {}", crawlDb);

    Path outFolder = new Path(output);

    Job job = Job.getInstance(config, "Nutch CrawlDbReader: dump " + crawlDb);
    Configuration jobConf = job.getConfiguration();

    FileInputFormat.addInputPath(job, new Path(crawlDb, CrawlDb.CURRENT_NAME));
    job.setInputFormatClass(SequenceFileInputFormat.class);
    FileOutputFormat.setOutputPath(job, outFolder);

    if (format.equals("csv")) {
      job.setOutputFormatClass(CrawlDatumCsvOutputFormat.class);
    } else if (format.equals("crawldb")) {
      job.setOutputFormatClass(MapFileOutputFormat.class);
    } else if (format.equals("json")) {
      job.setOutputFormatClass(CrawlDatumJsonOutputFormat.class);
    } else {
      job.setOutputFormatClass(TextOutputFormat.class);
    }

    if (status != null)
      jobConf.set("status", status);
    if (regex != null)
      jobConf.set("regex", regex);
    if (retry != null)
      jobConf.setInt("retry", retry);
    if (expr != null) {
      jobConf.set("expr", expr);
      LOG.info("CrawlDb db: expr: {}", expr);
    }
    if (sample != null) {
      jobConf.setFloat("sample", sample);
    }
    job.setMapperClass(CrawlDbDumpMapper.class);
    job.setOutputKeyClass(Text.class);
    job.setOutputValueClass(CrawlDatum.class);
    job.setJarByClass(CrawlDbReader.class);

    try {
      boolean success = job.waitForCompletion(true);
      if (!success) {
        String message = NutchJob.getJobFailureLogMessage("CrawlDbReader", job);
        LOG.error(message);
        throw new RuntimeException(message);
      }
    } catch (IOException | InterruptedException | ClassNotFoundException e) {
      LOG.error(StringUtils.stringifyException(e));
      throw e;
    }

    LOG.info("CrawlDb dump: done");
  }

  public static class CrawlDbDumpMapper
      extends Mapper<Text, CrawlDatum, Text, CrawlDatum> {
    Pattern pattern = null;
    Matcher matcher = null;
    String status = null;
    Integer retry = null;
    JexlScript expr = null;
    float sample;

    @Override
    public void setup(
        Mapper<Text, CrawlDatum, Text, CrawlDatum>.Context context) {
      Configuration config = context.getConfiguration();
      if (config.get("regex", null) != null) {
        pattern = Pattern.compile(config.get("regex"));
      }
      status = config.get("status", null);
      retry = config.getInt("retry", -1);

      if (config.get("expr", null) != null) {
        expr = JexlUtil.parseExpression(config, config.get("expr", null));
      }
      sample = config.getFloat("sample", 1);
    }

    @Override
    public void map(Text key, CrawlDatum value, Context context)
        throws IOException, InterruptedException {

      // check sample
      if (sample < 1 && Math.random() > sample) {
        return;
      }
      // check retry
      if (retry != -1) {
        if (value.getRetriesSinceFetch() < retry) {
          return;
        }
      }

      // check status
      if (status != null && !status
          .equalsIgnoreCase(CrawlDatum.getStatusName(value.getStatus())))
        return;

      // check regex
      if (pattern != null) {
        matcher = pattern.matcher(key.toString());
        if (!matcher.matches()) {
          return;
        }
      }

      // check expr
      if (expr != null) {
        if (!value.execute(expr, key.toString())) {
          return;
        }
      }

      context.write(key, value);
    }
  }

  public void processTopNJob(String crawlDb, long topN, float min,
      String output, Configuration config)
      throws IOException, ClassNotFoundException, InterruptedException {

    LOG.info("CrawlDb topN: starting (topN={}, min={})", topN, min);
    LOG.info("CrawlDb db: {}", crawlDb);

    Path outFolder = new Path(output);
    Path tempDir = new Path(
        config.get("mapreduce.cluster.temp.dir", ".") + "/readdb-topN-temp-"
            + Integer.toString(new Random().nextInt(Integer.MAX_VALUE)));

    Job job = Job.getInstance(config, "Nutch CrawlDbReader: topN prepare " + crawlDb);
    FileInputFormat.addInputPath(job, new Path(crawlDb, CrawlDb.CURRENT_NAME));
    job.setInputFormatClass(SequenceFileInputFormat.class);

    job.setJarByClass(CrawlDbReader.class);
    job.setMapperClass(CrawlDbTopNMapper.class);
    job.setReducerClass(Reducer.class);

    FileOutputFormat.setOutputPath(job, tempDir);
    job.setOutputFormatClass(SequenceFileOutputFormat.class);
    job.setOutputKeyClass(FloatWritable.class);
    job.setOutputValueClass(Text.class);

    job.getConfiguration().setFloat("db.reader.topn.min", min);

    FileSystem fs = tempDir.getFileSystem(config);
    try {
      boolean success = job.waitForCompletion(true);
      if (!success) {
        String message = NutchJob.getJobFailureLogMessage("CrawlDbReader", job);
        LOG.error(message);
        fs.delete(tempDir, true);
        throw new RuntimeException(message);
      }
    } catch (IOException | InterruptedException | ClassNotFoundException e) {
      LOG.error(StringUtils.stringifyException(e));
      fs.delete(tempDir, true);
      throw e;
    }

    LOG.info("CrawlDb topN: collecting topN scores.");
    job = Job.getInstance(config, "Nutch CrawlDbReader: topN collect " + crawlDb);
    job.getConfiguration().setLong("db.reader.topn", topN);

    FileInputFormat.addInputPath(job, tempDir);
    job.setInputFormatClass(SequenceFileInputFormat.class);
    job.setMapperClass(Mapper.class);
    job.setReducerClass(CrawlDbTopNReducer.class);
    job.setJarByClass(CrawlDbReader.class);

    FileOutputFormat.setOutputPath(job, outFolder);
    job.setOutputFormatClass(TextOutputFormat.class);
    job.setOutputKeyClass(FloatWritable.class);
    job.setOutputValueClass(Text.class);

    job.setNumReduceTasks(1); // create a single file.

    try {
      boolean success = job.waitForCompletion(true);
      if (!success) {
        String message = NutchJob.getJobFailureLogMessage("CrawlDbReader", job);
        LOG.error(message);
        fs.delete(tempDir, true);
        throw new RuntimeException(message);
      }
    } catch (IOException | InterruptedException | ClassNotFoundException e) {
      LOG.error(StringUtils.stringifyException(e));
      fs.delete(tempDir, true);
      throw e;
    }

    fs.delete(tempDir, true);
    LOG.info("CrawlDb topN: done");
  }

  @Override
  public int run(String[] args) throws IOException, InterruptedException,
      ClassNotFoundException, Exception {
    @SuppressWarnings("resource")
    CrawlDbReader dbr = new CrawlDbReader();

    if (args.length < 2) {
      System.err.println(
          "Usage: CrawlDbReader <crawldb> (-stats | -dump <out_dir> | -topN <nnnn> <out_dir> [<min>] | -url <url> | -listen <port>)");
      System.err
          .println("\t<crawldb>\tdirectory name where crawldb is located");
      System.err
          .println("\t-stats [-sort] \tprint overall statistics to System.out");
      System.err.println("\t\t[-sort]\tlist status sorted by host");
      System.err.println(
          "\t-dump <out_dir> [-format normal|csv|crawldb|json]\tdump the whole db to a text file in <out_dir>");
      System.err.println("\t\t[-format csv]\tdump in Csv format");
      System.err.println(
          "\t\t[-format normal]\tdump in standard format (default option)");
      System.err.println("\t\t[-format crawldb]\tdump as CrawlDB");
      System.err.println("\t\t[-format json]\tdump in JSON Lines format");
      System.err.println("\t\t[-regex <expr>]\tfilter records with expression");
      System.err.println("\t\t[-retry <num>]\tminimum retry count");
      System.err.println(
          "\t\t[-status <status>]\tfilter records by CrawlDatum status");
      System.err.println(
          "\t\t[-expr <expr>]\tJexl expression to execute for this record");
      System.err.println(
          "\t\t[-sample <fraction>]\tOnly process a random sample with this ratio");
      System.err
          .println("\t-url <url>\tprint information on <url> to System.out");
      System.err
        .println("\t-listen <port> [-keepClientCnxOpen]\tlisten on <port> for URLs and");
      System.err
            .println("\t\t\tsend information about <url> back");
      System.err.println(
          "\t-topN <nnnn> <out_dir> [<min>]\tdump top <nnnn> urls sorted by score to <out_dir>");
      System.err
          .println("\t\t[<min>]\tskip records with scores below this value.");
      System.err.println("\t\t\tThis can significantly improve performance.");
      return -1;
    }
    String param = null;
    String crawlDb = args[0];
    this.crawlDb = crawlDb;
    int numConsumed = 0;
    Configuration config = getConf();

    for (int i = 1; i < args.length; i++) {
      if (args[i].equals("-stats")) {
        boolean toSort = false;
        if (i < args.length - 1 && "-sort".equals(args[i + 1])) {
          toSort = true;
          i++;
        }
        dbr.processStatJob(crawlDb, config, toSort);
      } else if (args[i].equals("-dump")) {
        param = args[++i];
        String format = "normal";
        String regex = null;
        Integer retry = null;
        String status = null;
        String expr = null;
        Float sample = null;
        for (int j = i + 1; j < args.length; j++) {
          if (args[j].equals("-format")) {
            format = args[++j];
            i = i + 2;
          }
          if (args[j].equals("-regex")) {
            regex = args[++j];
            i = i + 2;
          }
          if (args[j].equals("-retry")) {
            retry = Integer.parseInt(args[++j]);
            i = i + 2;
          }
          if (args[j].equals("-status")) {
            status = args[++j];
            i = i + 2;
          }
          if (args[j].equals("-expr")) {
            expr = args[++j];
            i = i + 2;
          }
          if (args[j].equals("-sample")) {
            sample = Float.parseFloat(args[++j]);
            i = i + 2;
          }
        }
        dbr.processDumpJob(crawlDb, param, config, format, regex, status, retry,
            expr, sample);
      } else if (args[i].equals("-url")) {
        param = args[++i];
        StringBuilder output = new StringBuilder();
        dbr.readUrl(crawlDb, param, config, output);
        System.out.print(output);
      } else if (args[i].equals("-topN")) {
        param = args[++i];
        long topN = Long.parseLong(param);
        param = args[++i];
        float min = 0.0f;
        if (i < args.length - 1) {
          min = Float.parseFloat(args[++i]);
        }
        dbr.processTopNJob(crawlDb, topN, min, param, config);
      } else if ((numConsumed = super.parseArgs(args, i)) > 0) {
        i += numConsumed - 1;
      } else {
        System.err.println("\nError: wrong argument " + args[i]);
        return -1;
      }
    }

    if (numConsumed > 0) {
      // Start listening
      return super.run();
    }
    return 0;
  }

  public static void main(String[] args) throws Exception {
    int result = ToolRunner.run(NutchConfiguration.create(),
        new CrawlDbReader(), args);
    System.exit(result);
  }

  public Object query(Map<String, String> args, Configuration conf, String type,
      String crawlId) throws Exception {

    Map<String, Object> results = new HashMap<>();
    String crawlDb = crawlId + "/crawldb";

    if (type.equalsIgnoreCase("stats")) {
      boolean sort = false;
      if (args.containsKey("sort")) {
        if (args.get("sort").equalsIgnoreCase("true"))
          sort = true;
      }
      TreeMap<String, Writable> stats = processStatJobHelper(crawlDb,
          NutchConfiguration.create(), sort);
      LongWritable totalCnt = (LongWritable) stats.get("T");
      stats.remove("T");
      results.put("totalUrls", String.valueOf(totalCnt.get()));
      long finiteScoreCnt = getFiniteScoreCount(stats, totalCnt.get());
      // score quantiles are not reported
      stats.remove("scd");
      Map<String, Object> statusMap = new HashMap<>();

      for (Map.Entry<String, Writable> entry : stats.entrySet()) {
        String k = entry.getKey();
        long val = 0L;
        double fval = 0.0;
        if (entry.getValue() instanceof LongWritable) {
          val = ((LongWritable) entry.getValue()).get();
        } else if (entry.getValue() instanceof FloatWritable) {
          fval = ((FloatWritable) entry.getValue()).get();
        } else if (entry.getValue() instanceof BytesWritable) {
          continue;
        }
        if (k.equals("scn")) {
          results.put("minScore", String.valueOf(fval));
        } else if (k.equals("scx")) {
          results.put("maxScore", String.valueOf(fval));
        } else if (k.equals("sct")) {
          results.put("avgScore", String.valueOf((fval / finiteScoreCnt)));
        } else if (k.startsWith("status")) {
          String[] st = k.split(" ");
          int code = Integer.parseInt(st[1]);
          if (st.length > 2) {
            @SuppressWarnings("unchecked")
            Map<String, Object> individualStatusInfo = (Map<String, Object>) statusMap
                .get(String.valueOf(code));
            Map<String, String> hostValues;
            if (individualStatusInfo.containsKey("hostValues")) {
              hostValues = (Map<String, String>) individualStatusInfo
                  .get("hostValues");
            } else {
              hostValues = new HashMap<>();
              individualStatusInfo.put("hostValues", hostValues);
            }
            hostValues.put(st[2], String.valueOf(val));
          } else {
            Map<String, Object> individualStatusInfo = new HashMap<>();

            individualStatusInfo.put("statusValue",
                CrawlDatum.getStatusName((byte) code));
            individualStatusInfo.put("count", String.valueOf(val));

            statusMap.put(String.valueOf(code), individualStatusInfo);
          }
        } else {
          results.put(k, String.valueOf(val));
        }
      }
      results.put("status", statusMap);
      return results;
    }
    if (type.equalsIgnoreCase("dump")) {
      String output = args.get("out_dir");
      String format = "normal";
      String regex = null;
      Integer retry = null;
      String status = null;
      String expr = null;
      Float sample = null;
      if (args.containsKey("format")) {
        format = args.get("format");
      }
      if (args.containsKey("regex")) {
        regex = args.get("regex");
      }
      if (args.containsKey("retry")) {
        retry = Integer.parseInt(args.get("retry"));
      }
      if (args.containsKey("status")) {
        status = args.get("status");
      }
      if (args.containsKey("expr")) {
        expr = args.get("expr");
      }
      if (args.containsKey("sample")) {
        sample = Float.parseFloat(args.get("sample"));
      }
      processDumpJob(crawlDb, output, conf, format, regex, status, retry, expr,
          sample);
      File dumpFile = new File(output + "/part-00000");
      return dumpFile;
    }
    if (type.equalsIgnoreCase("topN")) {
      String output = args.get("out_dir");
      long topN = Long.parseLong(args.get("nnn"));
      float min = 0.0f;
      if (args.containsKey("min")) {
        min = Float.parseFloat(args.get("min"));
      }
      processTopNJob(crawlDb, topN, min, output, conf);
      File dumpFile = new File(output + "/part-00000");
      return dumpFile;
    }

    if (type.equalsIgnoreCase("url")) {
      String url = args.get("url");
      CrawlDatum res = get(crawlDb, url, conf);
      results.put("status", res.getStatus());
      results.put("fetchTime", new Date(res.getFetchTime()));
      results.put("modifiedTime", new Date(res.getModifiedTime()));
      results.put("retriesSinceFetch", res.getRetriesSinceFetch());
      results.put("retryInterval", res.getFetchInterval());
      results.put("score", res.getScore());
      results.put("signature", StringUtil.toHexString(res.getSignature()));
      Map<String, String> metadata = new HashMap<>();
      if (res.getMetaData() != null) {
        for (Entry<Writable, Writable> e : res.getMetaData().entrySet()) {
          metadata.put(String.valueOf(e.getKey()),
              String.valueOf(e.getValue()));
        }
      }
      results.put("metadata", metadata);

      return results;
    }
    return results;
  }
}
