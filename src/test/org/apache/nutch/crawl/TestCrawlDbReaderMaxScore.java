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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.FloatWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.nutch.crawl.CrawlDBTestUtil.URLCrawlDatum;
import org.apache.nutch.crawl.CrawlDbReader.CrawlDbStatReducer;
import org.apache.nutch.util.NutchConfiguration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests for the minimum and maximum score of the CrawlDb statistics
 * ({@code readdb -stats}) if no score is positive (NUTCH-3254).
 */
public class TestCrawlDbReaderMaxScore {

  @Test
  public void testReducerAllScoresZero() throws Exception {
    List<Float> minMax = reduceScores(0.0f, 0.0f, 0.0f);
    assertEquals(List.of(0.0f, 0.0f), minMax,
        "min and max score if all scores are 0.0");
  }

  @Test
  public void testReducerAllScoresNegative() throws Exception {
    List<Float> minMax = reduceScores(-3.0f, -0.5f, -2.0f);
    assertEquals(List.of(-3.0f, -0.5f), minMax,
        "min and max score if all scores are negative");
  }

  @Test
  public void testReducerAllScoresNegativeInfinity() throws Exception {
    List<Float> minMax = reduceScores(Float.NEGATIVE_INFINITY,
        Float.NEGATIVE_INFINITY);
    assertEquals(Float.NEGATIVE_INFINITY, minMax.get(1),
        "max score if all scores are -Infinity");
  }

  /**
   * The reducer is also used as combiner: the reducer gets the minimum and
   * maximum score of each combiner.
   */
  @Test
  public void testCombinerAndReducer() throws Exception {
    List<Float> combined = new ArrayList<>();
    combined.addAll(reduceScores(-1.0f, 0.0f));
    combined.addAll(reduceScores(-2.0f, -0.25f));
    float[] scores = new float[combined.size()];
    for (int i = 0; i < scores.length; i++) {
      scores[i] = combined.get(i);
    }
    List<Float> minMax = reduceScores(scores);
    assertEquals(List.of(-2.0f, 0.0f), minMax,
        "min and max score after combiner and reducer");
  }

  @Test
  public void testStatsJobAllScoresZero(@TempDir java.nio.file.Path tempDir)
      throws Exception {
    Map<String, Object> stats = runStatsJob(tempDir, 0.0f, 0.0f, 0.0f);
    assertEquals("0.0", stats.get("minScore"), "min score");
    assertEquals("0.0", stats.get("maxScore"), "max score");
  }

  @Test
  public void testStatsJobAllScoresNegative(@TempDir java.nio.file.Path tempDir)
      throws Exception {
    Map<String, Object> stats = runStatsJob(tempDir, -1.5f, -0.5f, -2.0f);
    assertEquals("-2.0", stats.get("minScore"), "min score");
    assertEquals("-0.5", stats.get("maxScore"), "max score");
  }

  /**
   * Pass scores to {@link CrawlDbStatReducer} (key <code>sc</code>).
   *
   * @param scores
   *          the scores
   * @return the values written by the reducer: minimum and maximum score
   */
  private static List<Float> reduceScores(float... scores) throws Exception {
    List<NutchWritable> values = new ArrayList<>();
    for (float score : scores) {
      values.add(new NutchWritable(new FloatWritable(score)));
    }
    List<Float> output = new ArrayList<>();
    var context = mockContext();
    doAnswer(inv -> {
      NutchWritable value = inv.getArgument(1);
      output.add(((FloatWritable) value.get()).get());
      return null;
    }).when(context).write(any(), any());
    new CrawlDbStatReducer().reduce(new Text("sc"), values, context);
    return output;
  }

  @SuppressWarnings("unchecked")
  private static Reducer<Text, NutchWritable, Text, NutchWritable>.Context mockContext() {
    return mock(Reducer.Context.class);
  }

  /**
   * Create a CrawlDb holding entries with the given scores and run the
   * statistics job on it.
   *
   * @param tempDir
   *          the directory of the crawl
   * @param scores
   *          the scores of the CrawlDb entries
   * @return the statistics
   */
  @SuppressWarnings("unchecked")
  private static Map<String, Object> runStatsJob(java.nio.file.Path tempDir,
      float... scores) throws Exception {
    Configuration conf = NutchConfiguration.create();
    Path crawl = new Path(tempDir.toUri());
    List<URLCrawlDatum> entries = new ArrayList<>();
    for (int i = 0; i < scores.length; i++) {
      entries.add(new URLCrawlDatum(
          new Text(String.format(Locale.ROOT, "https://example.org/%05d", i)),
          new CrawlDatum(CrawlDatum.STATUS_DB_FETCHED, 30 * 24 * 3600,
              scores[i])));
    }
    CrawlDBTestUtil.createCrawlDb(conf, FileSystem.getLocal(conf),
        new Path(crawl, "crawldb"), entries);
    CrawlDbReader reader = new CrawlDbReader();
    try {
      return (Map<String, Object>) reader.query(new HashMap<>(), conf, "stats",
          crawl.toString());
    } finally {
      reader.close();
    }
  }
}
