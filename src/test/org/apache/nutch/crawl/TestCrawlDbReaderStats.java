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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.BytesWritable;
import org.apache.hadoop.io.FloatWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.MapFile;
import org.apache.hadoop.io.SequenceFile;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.apache.nutch.crawl.CrawlDbReader.CrawlDbStatReducer;
import org.apache.nutch.util.NutchConfiguration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.tdunning.math.stats.MergingDigest;
import com.tdunning.math.stats.TDigest;

/**
 * Tests for the CrawlDb statistics ({@code readdb -stats}), in particular the
 * handling of NaN and infinite scores (NUTCH-3102).
 */
class TestCrawlDbReaderStats {

  /**
   * Serialized t-digest holding centroids with mean NaN, posted to NUTCH-3102.
   * Merging it into another t-digest fails with "Cannot add NaN to t-digest".
   */
  private static final int[] CORRUPT_DIGEST = { 0x00, 0x00, 0x00, 0x02, 0xff,
      0xf8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xff, 0xf8, 0x00, 0x00, 0x00,
      0x00, 0x00, 0x00, 0x42, 0xc8, 0x00, 0x00, 0x00, 0xd2, 0x04, 0x1a, 0x00,
      0x17, 0x42, 0x8e, 0x00, 0x00, 0xff, 0xc0, 0x00, 0x00, 0x40, 0x40, 0x00,
      0x00, 0xff, 0xc0, 0x00, 0x00, 0x42, 0x14, 0x00, 0x00, 0xff, 0xc0, 0x00,
      0x00, 0x42, 0x60, 0x00, 0x00, 0xff, 0xc0, 0x00, 0x00, 0x42, 0xaa, 0x00,
      0x00, 0xff, 0xc0, 0x00, 0x00, 0x43, 0xa2, 0x80, 0x00, 0x47, 0xaf, 0x57,
      0x9b, 0x45, 0x7f, 0xd0, 0x00, 0x4a, 0xcf, 0xc0, 0xdb, 0x43, 0x7d, 0x00,
      0x00, 0x4d, 0xac, 0x61, 0x02, 0x45, 0x72, 0xb0, 0x00, 0x4e, 0x8d, 0x9d,
      0xbd, 0x43, 0x67, 0x00, 0x00, 0x66, 0xe1, 0x9a, 0x9c, 0x45, 0xaa, 0x70,
      0x00, 0xff, 0xc0, 0x00, 0x00, 0x45, 0x72, 0x40, 0x00, 0xff, 0xc0, 0x00,
      0x00, 0x45, 0xd2, 0x88, 0x00, 0xff, 0xc0, 0x00, 0x00, 0x46, 0x10, 0x10,
      0x00, 0xff, 0xc0, 0x00, 0x00, 0x46, 0x1f, 0x7c, 0x00, 0xff, 0xc0, 0x00,
      0x00, 0x46, 0x0b, 0x98, 0x00, 0xff, 0xc0, 0x00, 0x00, 0x46, 0x31, 0xb8,
      0x00, 0xff, 0xc0, 0x00, 0x00, 0x46, 0x12, 0x2c, 0x00, 0xff, 0xc0, 0x00,
      0x00, 0x45, 0xcb, 0x40, 0x00, 0xff, 0xc0, 0x00, 0x00, 0x45, 0x6d, 0xf0,
      0x00, 0xff, 0xc0, 0x00, 0x00, 0x45, 0x78, 0x70, 0x00, 0xff, 0xc0, 0x00,
      0x00, 0x45, 0x9e, 0x60, 0x00, 0xff, 0xc0, 0x00, 0x00, 0x45, 0x94, 0xd8,
      0x00, 0xff, 0xc0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
      0x00 };

  private static final int FINITE_PER_PART = 1000;
  private static final int INFINITE_PER_PART = 100;

  /**
   * Run the statistics job on a CrawlDb with two parts (two map tasks, so that
   * partial score digests are merged in the reducer), each holding entries with
   * finite, infinite and NaN scores.
   */
  @Test
  void testStatsWithNonFiniteScores(@TempDir java.nio.file.Path tempDir)
      throws Exception {
    Configuration conf = NutchConfiguration.create();
    Path crawl = new Path(tempDir.toUri());
    Path crawlDb = new Path(crawl, "crawldb");
    Path current = new Path(crawlDb, CrawlDb.CURRENT_NAME);

    double sum = 0.0;
    float max = 0.0f;
    for (int part = 0; part < 2; part++) {
      float infinity = (part == 0) ? Float.POSITIVE_INFINITY
          : Float.NEGATIVE_INFINITY;
      List<Float> scores = new ArrayList<>();
      for (int i = 0; i < FINITE_PER_PART; i++) {
        float score = (part * FINITE_PER_PART + i) / 100.0f;
        scores.add(score);
        sum += score;
        max = Math.max(max, score);
      }
      for (int i = 0; i < INFINITE_PER_PART; i++) {
        scores.add(infinity);
      }
      scores.add(Float.NaN);
      writePart(conf, new Path(current, "part-r-0000" + part), part, scores);
    }

    CrawlDbReader reader = new CrawlDbReader();
    TreeMap<String, Writable> stats;
    Map<String, Object> results;
    List<String> output;
    try {
      stats = reader.processStatJobHelper(crawlDb.toString(), conf, false);
      results = query(reader, conf, crawl);
      output = statsOutput(reader, conf, crawlDb);
    } finally {
      reader.close();
    }

    long finite = 2 * FINITE_PER_PART;
    assertEquals(finite + 2 * INFINITE_PER_PART + 2, getLong(stats, "T"));
    assertEquals(2, getLong(stats, "scNaN"));
    assertEquals(2 * INFINITE_PER_PART, getLong(stats, "scInf"));
    assertEquals(0.0f, ((FloatWritable) stats.get("scn")).get());
    assertEquals(max, ((FloatWritable) stats.get("scx")).get());
    assertEquals(sum, ((FloatWritable) stats.get("sct")).get(), sum * 1e-5);

    assertTrue(stats.get("scd") instanceof BytesWritable,
        "score quantiles should be available");
    MergingDigest tdigest = CrawlDbReader
        .readScoreDigest((BytesWritable) stats.get("scd"));
    assertEquals(finite, tdigest.size());
    double median = tdigest.quantile(0.5);
    assertTrue(median > 9.0 && median < 11.0,
        "median score should be about 10, is " + median);

    // the average is taken over the entries with a finite score
    assertEquals(sum / finite,
        Double.parseDouble((String) results.get("avgScore")), 1e-3);
    assertEquals(String.valueOf(2 * INFINITE_PER_PART), results.get("scInf"));
    assertEquals("2", results.get("scNaN"));
    assertEquals(sum / finite,
        Double.parseDouble(getOutput(output, "avg score")), 1e-3);
    assertEquals(String.valueOf(2 * INFINITE_PER_PART),
        getOutput(output, "score == +/-Infinity"));
    assertEquals("2", getOutput(output, "score == NaN"));
  }

  /**
   * If merging the score digests failed, all statistics except for the score
   * quantiles are shown.
   */
  @Test
  void testStatsWithoutScoreDigest() throws Exception {
    Configuration conf = NutchConfiguration.create();
    CrawlDbReader reader = new CrawlDbReader() {
      @Override
      TreeMap<String, Writable> processStatJobHelper(String crawlDb,
          Configuration config, boolean sort) {
        TreeMap<String, Writable> stats = new TreeMap<>();
        stats.put("T", new LongWritable(2));
        stats.put("scd", CrawlDbReader.SCORE_DIGEST_FAILED.get());
        stats.put("sct", new FloatWritable(3.0f));
        return stats;
      }
    };
    List<String> output = statsOutput(reader, conf, new Path("crawldb"));
    assertTrue(
        getOutput(output, "score quantiles").startsWith("not available"));
    assertEquals("1.5", getOutput(output, "avg score"));
    assertFalse(query(reader, conf, new Path("crawl")).containsKey("scd"));
  }

  @Test
  void testReadCorruptScoreDigest() {
    BytesWritable corrupt = new BytesWritable(corruptDigest());
    assertThrows(IllegalArgumentException.class,
        () -> CrawlDbReader.readScoreDigest(corrupt));
  }

  /**
   * Merging the values of the score digest read from the output of the
   * statistics job.
   */
  @Test
  void testMergeScoreDigests() {
    BytesWritable first = new BytesWritable(serialize(digestOf(1.0f, 2.0f)));
    BytesWritable second = new BytesWritable(serialize(digestOf(3.0f)));
    MergingDigest merged = CrawlDbReader.readScoreDigest(
        (BytesWritable) CrawlDbReader.mergeScoreDigests(first, second));
    assertEquals(3, merged.size());
    assertEquals(1.0, merged.getMin());
    assertEquals(3.0, merged.getMax());

    // merging fails or already failed for one of the values
    Writable failed = CrawlDbReader.SCORE_DIGEST_FAILED.get();
    BytesWritable corrupt = new BytesWritable(corruptDigest());
    assertEquals(failed, CrawlDbReader.mergeScoreDigests(first, corrupt));
    assertEquals(failed, CrawlDbReader.mergeScoreDigests(corrupt, first));
    assertEquals(failed, CrawlDbReader.mergeScoreDigests(first, failed));
    assertEquals(failed, CrawlDbReader.mergeScoreDigests(failed, first));
  }

  /**
   * Merging score digests in the combiner or reducer must not fail if one of
   * them is corrupt, whatever the order of the digests.
   */
  @Test
  void testReducerWithCorruptScoreDigest() throws Exception {
    byte[] good = serialize(digestOf(1.0f, 2.0f, 3.0f));
    byte[] corrupt = corruptDigest();
    assertReducerWritesFailureMarker(good, corrupt);
    assertReducerWritesFailureMarker(corrupt, good);
  }

  /**
   * A failure to merge score digests in a combiner is passed on to the reducer.
   */
  @Test
  void testReducerPassesOnFailure() throws Exception {
    var context = mockContext();
    new CrawlDbStatReducer().reduce(new Text("scd"),
        List.of(new NutchWritable(new BytesWritable(serialize(digestOf(1.0f)))),
            CrawlDbReader.SCORE_DIGEST_FAILED),
        context);
    verify(context).write(new Text("scd"), CrawlDbReader.SCORE_DIGEST_FAILED);
    verifyNoMoreInteractions(context);
  }

  /**
   * The reducer does not fail but writes the failure marker, and only the
   * marker.
   */
  private void assertReducerWritesFailureMarker(byte[] first, byte[] second)
      throws Exception {
    var context = mockContext();
    new CrawlDbStatReducer().reduce(new Text("scd"),
        List.of(new NutchWritable(new BytesWritable(first)),
            new NutchWritable(new BytesWritable(second))),
        context);
    verify(context).write(new Text("scd"), CrawlDbReader.SCORE_DIGEST_FAILED);
    verifyNoMoreInteractions(context);
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> query(CrawlDbReader reader,
      Configuration conf, Path crawl) throws Exception {
    return (Map<String, Object>) reader.query(new HashMap<>(), conf, "stats",
        crawl.toString());
  }

  /** Messages logged by {@code readdb -stats} */
  private static List<String> statsOutput(CrawlDbReader reader,
      Configuration conf, Path crawlDb) throws Exception {
    List<String> messages = new ArrayList<>();
    AbstractAppender appender = new AbstractAppender("stats", null, null, true,
        Property.EMPTY_ARRAY) {
      @Override
      public void append(LogEvent event) {
        messages.add(event.getMessage().getFormattedMessage());
      }
    };
    appender.start();
    Logger logger = (Logger) LogManager.getLogger(CrawlDbReader.class);
    logger.addAppender(appender);
    try {
      reader.processStatJob(crawlDb.toString(), conf, false);
    } finally {
      logger.removeAppender(appender);
    }
    return messages;
  }

  /** Value shown for a statistic, separated from its name by ":\t" */
  private static String getOutput(List<String> output, String name) {
    String prefix = name + ":\t";
    return output.stream().filter(m -> m.startsWith(prefix)).findFirst()
        .orElseThrow(() -> new AssertionError(name + " not in " + output))
        .substring(prefix.length());
  }

  @SuppressWarnings("unchecked")
  private static Reducer<Text, NutchWritable, Text, NutchWritable>.Context mockContext() {
    return mock(Reducer.Context.class);
  }

  private static void writePart(Configuration conf, Path dir, int part,
      List<Float> scores) throws Exception {
    try (MapFile.Writer writer = new MapFile.Writer(conf, dir,
        MapFile.Writer.keyClass(Text.class),
        SequenceFile.Writer.valueClass(CrawlDatum.class))) {
      for (int i = 0; i < scores.size(); i++) {
        CrawlDatum datum = new CrawlDatum(CrawlDatum.STATUS_DB_FETCHED,
            30 * 24 * 3600, scores.get(i));
        writer.append(new Text(String.format(Locale.ROOT,
            "https://part%d.example.org/%05d", part, i)), datum);
      }
    }
  }

  private static long getLong(TreeMap<String, Writable> stats, String key) {
    return ((LongWritable) stats.get(key)).get();
  }

  private static MergingDigest digestOf(float... values) {
    MergingDigest tdigest = (MergingDigest) TDigest.createMergingDigest(100.0);
    for (float value : values) {
      tdigest.add(value);
    }
    return tdigest;
  }

  private static byte[] serialize(MergingDigest tdigest) {
    ByteBuffer bytes = ByteBuffer.allocate(tdigest.smallByteSize());
    tdigest.asSmallBytes(bytes);
    return bytes.array();
  }

  private static byte[] corruptDigest() {
    byte[] bytes = new byte[CORRUPT_DIGEST.length];
    for (int i = 0; i < bytes.length; i++) {
      bytes[i] = (byte) CORRUPT_DIGEST[i];
    }
    return bytes;
  }
}
