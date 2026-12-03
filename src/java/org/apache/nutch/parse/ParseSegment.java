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
package org.apache.nutch.parse;

import org.apache.commons.lang3.time.StopWatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.nutch.crawl.CrawlDatum;
import org.apache.nutch.crawl.NutchWritable;
import org.apache.nutch.crawl.SignatureFactory;
import org.apache.nutch.segment.SegmentChecker;
import org.apache.nutch.util.NutchConfiguration;
import org.apache.nutch.util.NutchJob;
import org.apache.nutch.util.NutchTool;
import org.apache.nutch.util.StringUtil;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.StringUtils;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat;
import org.apache.nutch.metadata.Metadata;
import org.apache.nutch.metadata.Nutch;
import org.apache.nutch.metrics.ErrorTracker;
import org.apache.nutch.metrics.LatencyTracker;
import org.apache.nutch.metrics.NutchMetrics;
import org.apache.nutch.net.protocols.ProtocolHeaders;
import org.apache.nutch.net.protocols.Response;
import org.apache.nutch.protocol.Content;
import org.apache.nutch.scoring.ScoringFilterException;
import org.apache.nutch.scoring.ScoringFilters;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.BytesWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.mapreduce.Partitioner;

import java.io.File;
import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Map.Entry;
import java.util.concurrent.TimeUnit;

/* Parse content in a segment. */
public class ParseSegment extends NutchTool implements Tool {

  private static final Logger LOG = LoggerFactory
      .getLogger(MethodHandles.lookup().lookupClass());

  public static final String SKIP_TRUNCATED = "parser.skip.truncated";

  /**
   * Configuration property to delete documents that failed to be parsed. Also used
   * in Fetcher and Indexer.
   */
  public static final String DELETE_FAILED_PARSE = "parser.delete.failed.parse";

  public ParseSegment() {
    this(null);
  }

  public ParseSegment(Configuration conf) {
    super(conf);
  }

  public static class ParseSegmentMapper extends
     Mapper<WritableComparable<?>, Content, Text, NutchWritable> {

    private ParseUtil parseUtil;
    private Text newKey = new Text();
    private ScoringFilters scfilters;
    private boolean skipTruncated;
    private ProtocolHeaders protocolHeaders;
    private boolean deleteFailedParse;
    private LatencyTracker parseLatencyTracker;
    private ErrorTracker errorTracker;

    @Override
    public void setup(Mapper<WritableComparable<?>, Content, Text, NutchWritable>.Context context) {
      Configuration conf = context.getConfiguration();
      scfilters = new ScoringFilters(conf);
      skipTruncated = conf.getBoolean(SKIP_TRUNCATED, true);
      protocolHeaders = new ProtocolHeaders(conf);
      deleteFailedParse = conf.getBoolean(DELETE_FAILED_PARSE, false);
      parseLatencyTracker = new LatencyTracker(
          NutchMetrics.GROUP_PARSER, NutchMetrics.PARSER_LATENCY);
      // Initialize error tracker with cached counters
      errorTracker = new ErrorTracker(NutchMetrics.GROUP_PARSER, context);
    }

    @Override
    public void cleanup(Mapper<WritableComparable<?>, Content, Text, NutchWritable>.Context context)
        throws IOException, InterruptedException {
      parseLatencyTracker.emitCountAndSumOnly(context);
      byte[] digestBytes = parseLatencyTracker.toBytes();
      if (digestBytes.length > 0) {
        context.write(new Text(NutchMetrics.LATENCY_KEY),
            new NutchWritable(new BytesWritable(digestBytes)));
      }
    }

    @Override
    public void map(WritableComparable<?> key, Content content,
        Mapper<WritableComparable<?>, Content, Text, NutchWritable>.Context context)
        throws IOException, InterruptedException {
      // convert on the fly from old UTF8 keys
      if (key instanceof Text) {
        newKey.set(key.toString());
        key = newKey;
      }

      int fetchStatus = getFetchStatus(content);
      if (deleteFailedParse && fetchStatus == CrawlDatum.STATUS_PARSE_FAILED) {
        LOG.debug("Skipping {} as un-parseable content will be deleted", key);
        return;
      } else if (fetchStatus != CrawlDatum.STATUS_FETCH_SUCCESS) {
        // no, malformed or unsuccessful fetch status, skip document
        if (fetchStatus == MISSING_FETCH_STATUS) {
          LOG.debug("Skipping {} as content has no fetch status", key);
          context.getCounter(NutchMetrics.GROUP_PARSER,
              NutchMetrics.PARSER_INVALID_FETCH_STATUS_TOTAL).increment(1);
        } else {
          LOG.debug("Skipping {} as content is not fetched successfully", key);
        }
        return;
      }

      if (skipTruncated && isTruncated(content, protocolHeaders)) {
        LOG.debug("Skipping {} as content is truncated", key);
        return;
      }

      long start = System.currentTimeMillis();
      ParseResult parseResult = null;
      try {
        if (parseUtil == null)
          parseUtil = new ParseUtil(context.getConfiguration());
        parseResult = parseUtil.parse(content);
      } catch (Exception e) {
        LOG.warn("Error parsing: {}: {}", key, StringUtils.stringifyException(e));
        errorTracker.incrementCounters(e);
        return;
      }

      for (Entry<Text, Parse> entry : parseResult) {
        Text url = entry.getKey();
        Parse parse = entry.getValue();
        ParseStatus parseStatus = parse.getData().getStatus();

        // Dynamic counter based on parse status
        context.getCounter(NutchMetrics.GROUP_PARSER,
            ParseStatus.majorCodes[parseStatus.getMajorCode()]).increment(1);

        if (!parseStatus.isSuccess()) {
          LOG.warn("Error parsing: {}: {}", key, parseStatus);
          parse = parseStatus.getEmptyParse(context.getConfiguration());
        }

        // pass segment name to parse data
        parse.getData().getContentMeta()
            .set(Nutch.SEGMENT_NAME_KEY, context.getConfiguration().get(Nutch.SEGMENT_NAME_KEY));

        // compute the new signature
        byte[] signature = SignatureFactory.getSignature(context.getConfiguration()).calculate(
            content, parse);
        parse.getData().getContentMeta()
            .set(Nutch.SIGNATURE_KEY, StringUtil.toHexString(signature));

        try {
          scfilters.passScoreAfterParsing(url, content, parse);
        } catch (ScoringFilterException e) {
          LOG.warn("Error passing score: {}: {}", url, e.getMessage());
          errorTracker.incrementCounters(ErrorTracker.ErrorType.SCORING);
        }

        long end = System.currentTimeMillis();
        long parseTime = end - start;
        parseLatencyTracker.record(parseTime);
        LOG.info("Parsed ({}ms): {}", parseTime, url);

        context.write(
            url,
            new NutchWritable(new ParseImpl(new ParseText(parse.getText()),
                parse.getData(), parse.isCanonical())));
      }
    }
  }

  /**
   * Fetch status was missing or not an integer.
   * Not a {@link org.apache.nutch.crawl.CrawlDatum} status.
   */
  public static final int MISSING_FETCH_STATUS = -1;

  /**
   * Returns the fetch status stored in the content metadata by the fetcher.
   *
   * @param content
   *          the content to check
   * @return the fetch status, or {@link #MISSING_FETCH_STATUS} if it is
   *         missing or malformed
   */
  public static int getFetchStatus(Content content) {
    String fetchStatus = content.getMetadata().get(Nutch.FETCH_STATUS_KEY);
    if (fetchStatus == null) {
      return MISSING_FETCH_STATUS;
    }
    try {
      return Integer.parseInt(fetchStatus);
    } catch (NumberFormatException e) {
      LOG.warn("Malformed fetch status '{}' for {}", fetchStatus,
          content.getUrl());
      return MISSING_FETCH_STATUS;
    }
  }

  /**
   * Checks if the page's content is truncated, using the default header key
   * prefix.
   *
   * @param content the response {@link org.apache.nutch.protocol.Content}
   * @return If the page is truncated <code>true</code>. When it is not, or when
   *         it couldn't be determined, <code>false</code>.
   * @deprecated use {@link #isTruncated(Content, ProtocolHeaders)} so that the
   *             configured header prefix is respected
   */
  @Deprecated
  public static boolean isTruncated(Content content) {
    return isTruncated(content, new ProtocolHeaders(null));
  }

  /**
   * Checks if the page's content is truncated.
   *
   * @param content
   *          the response {@link org.apache.nutch.protocol.Content}
   * @param protocolHeaders
   *          naming policy used to look up the <code>Content-Length</code>
   *          response header
   * @return If the page is truncated <code>true</code>. When it is not, or when
   *         it couldn't be determined, <code>false</code>.
   */
  public static boolean isTruncated(Content content,
      ProtocolHeaders protocolHeaders) {
    byte[] contentBytes = content.getContent();
    if (contentBytes == null)
      return false;
    Metadata metadata = content.getMetadata();
    if (metadata == null)
      return false;

    //check for okhttp or other protocol's truncated flag
    //if the flag is there, no matter the value, trust it.
    if (metadata.get(Response.TRUNCATED_CONTENT) != null) {
      if ("true".equals(metadata.get(Response.TRUNCATED_CONTENT))) {
        LOG.info(
            "{} skipped. Protocol metadata indicates truncated content, actualSize= {}",
            content.getUrl(), content.getContent().length);
        return true;
      }
      return false;
    }

    String lengthStr = protocolHeaders.get(metadata, Response.CONTENT_LENGTH);
    if (lengthStr != null)
      lengthStr = lengthStr.trim();
    if (StringUtil.isEmpty(lengthStr)) {
      return false;
    }
    int inHeaderSize;
    String url = content.getUrl();
    try {
      inHeaderSize = Integer.parseInt(lengthStr);
    } catch (NumberFormatException e) {
      LOG.warn("Wrong contentlength format for {}", url, e);
      return false;
    }
    int actualSize = contentBytes.length;
    if (inHeaderSize > actualSize) {
      LOG.info("{} skipped. Content of size {} was truncated to {}", url, inHeaderSize, actualSize);
      return true;
    }
    LOG.debug("{} actualSize={} inHeaderSize={}", url, actualSize, inHeaderSize);
    return false;
  }

  /** Sends LATENCY_KEY to partition 0 so one reducer merges all TDigests. */
  public static class ParseSegmentPartitioner extends Partitioner<Text, NutchWritable> {
    @Override
    public int getPartition(Text key, NutchWritable value, int numPartitions) {
      if (numPartitions <= 1) {
        return 0;
      }
      if (key.toString().equals(NutchMetrics.LATENCY_KEY)) {
        return 0;
      }
      return (key.hashCode() & Integer.MAX_VALUE) % numPartitions;
    }
  }

  public static class ParseSegmentReducer extends
     Reducer<Text, NutchWritable, Text, ParseImpl> {

    private static final Text LATENCY_KEY = new Text(NutchMetrics.LATENCY_KEY);

    @Override
    public void reduce(Text key, Iterable<NutchWritable> values,
        Reducer<Text, NutchWritable, Text, ParseImpl>.Context context)
        throws IOException, InterruptedException {
        if (key.equals(LATENCY_KEY)) {
        com.tdunning.math.stats.MergingDigest merged = null;
        for (NutchWritable w : values) {
          if (w.get() instanceof BytesWritable) {
            byte[] bytes = ((BytesWritable) w.get()).copyBytes();
            if (bytes != null && bytes.length > 0) {
              com.tdunning.math.stats.MergingDigest d = LatencyTracker.fromBytes(bytes);
              if (d != null) {
                if (merged == null) {
                  merged = d;
                } else {
                  merged.add(d);
                }
              }
            }
          }
        }
        if (merged != null) {
          context.getCounter(NutchMetrics.GROUP_PARSER,
              NutchMetrics.PARSER_LATENCY + LatencyTracker.SUFFIX_P50_MS).setValue((long) merged.quantile(0.50));
          context.getCounter(NutchMetrics.GROUP_PARSER,
              NutchMetrics.PARSER_LATENCY + LatencyTracker.SUFFIX_P95_MS).setValue((long) merged.quantile(0.95));
          context.getCounter(NutchMetrics.GROUP_PARSER,
              NutchMetrics.PARSER_LATENCY + LatencyTracker.SUFFIX_P99_MS).setValue((long) merged.quantile(0.99));
        }
        return;
      }
      Iterator<NutchWritable> valuesIter = values.iterator();
      if (valuesIter.hasNext()) {
        context.write(key, (ParseImpl) valuesIter.next().get());
      }
    }
  }

  public void parse(Path segment) throws IOException,
      InterruptedException, ClassNotFoundException {
    if (SegmentChecker.isParsed(segment, segment.getFileSystem(getConf()))) {
      LOG.warn("Segment: {} already parsed!! Skipped parsing this segment!!", segment); // NUTCH-1854
      return;
    }

    StopWatch stopWatch = new StopWatch();
    stopWatch.start();
    LOG.info("ParseSegment: starting");
    LOG.info("ParseSegment: segment: {}", segment);

    Job job = Job.getInstance(getConf(), "Nutch ParseSegment: " + segment);

    Configuration conf = job.getConfiguration();
    FileInputFormat.addInputPath(job, new Path(segment, Content.DIR_NAME));
    conf.set(Nutch.SEGMENT_NAME_KEY, segment.getName());
    job.setInputFormatClass(SequenceFileInputFormat.class);
    job.setJarByClass(ParseSegment.class);
    job.setMapperClass(ParseSegment.ParseSegmentMapper.class);
    job.setReducerClass(ParseSegment.ParseSegmentReducer.class);
    job.setPartitionerClass(ParseSegment.ParseSegmentPartitioner.class);
    job.setMapOutputValueClass(NutchWritable.class);

    FileOutputFormat.setOutputPath(job, segment);
    job.setOutputFormatClass(ParseOutputFormat.class);
    job.setOutputKeyClass(Text.class);
    job.setOutputValueClass(ParseImpl.class);

    try{
      boolean success = job.waitForCompletion(true);
      if (!success) {
        String message = NutchJob.getJobFailureLogMessage("Parse", job);
        LOG.error(message);
        throw new RuntimeException(message);
      }
    } catch (IOException | InterruptedException | ClassNotFoundException e) {
      LOG.error(StringUtils.stringifyException(e));
      throw e;
    }

    stopWatch.stop();
    LOG.info("ParseSegment: finished, elapsed: {} ms", stopWatch.getTime(
        TimeUnit.MILLISECONDS));
  }

  public static void main(String[] args) throws Exception {
    int res = ToolRunner.run(NutchConfiguration.create(), new ParseSegment(),
        args);
    System.exit(res);
  }

  @Override
  public int run(String[] args) throws Exception {
    Path segment;

    String usage = "Usage: ParseSegment segment [-noFilter] [-noNormalize]";

    if (args.length == 0) {
      System.err.println(usage);
      System.exit(-1);
    }

    if (args.length > 1) {
      for (int i = 1; i < args.length; i++) {
        String param = args[i];

        if ("-nofilter".equalsIgnoreCase(param)) {
          getConf().setBoolean("parse.filter.urls", false);
        } else if ("-nonormalize".equalsIgnoreCase(param)) {
          getConf().setBoolean("parse.normalize.urls", false);
        }
      }
    }

    segment = new Path(args[0]);
    parse(segment);
    return 0;
  }

  /**
   * Programmatic entry point for {@link org.apache.nutch.util.NutchTool} callers.
   */
  @Override
  public Map<String, Object> run(Map<String, Object> args, String crawlId) throws Exception {

    Map<String, Object> results = new HashMap<>();
    Path segment = null;
    if(args.containsKey(Nutch.ARG_SEGMENTS)) {
      Object seg = args.get(Nutch.ARG_SEGMENTS);
      if (seg instanceof Path) {
        segment = (Path) seg;
      } else if (seg instanceof String) {
        segment = new Path(seg.toString());
      }
    }
    else {
        String segment_dir = crawlId+"/segments";
        File segmentsDir = new File(segment_dir);
        File[] segmentsList = segmentsDir.listFiles();
        Arrays.sort(segmentsList, (f1, f2) -> {
          if(f1.lastModified()>f2.lastModified())
            return -1;
          else
            return 0;
        });
        segment = new Path(segmentsList[0].getPath());
    }

    if (args.containsKey("nofilter")) {
      getConf().setBoolean("parse.filter.urls", false);
    }
    if (args.containsKey("nonormalize")) {
      getConf().setBoolean("parse.normalize.urls", false);
    }
    parse(segment);
    results.put(Nutch.VAL_RESULT, Integer.toString(0));
    return results;
  }
}
