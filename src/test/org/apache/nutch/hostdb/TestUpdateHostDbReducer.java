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
package org.apache.nutch.hostdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.FloatWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.nutch.crawl.CrawlDatum;
import org.apache.nutch.crawl.NutchWritable;
import org.apache.nutch.util.NutchConfiguration;
import org.apache.nutch.util.ReducerContextWrapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import com.tdunning.math.stats.TDigest;

/**
 * Tests the percentiles which {@link UpdateHostDbReducer} stores in the
 * metadata of a host.
 */
class TestUpdateHostDbReducer {

  private static final String FIELD = "_rs_";

  private Configuration conf;

  @BeforeEach
  void setUp() {
    conf = NutchConfiguration.create();
    conf.set(UpdateHostDb.HOSTDB_NUMERIC_FIELDS, FIELD);
    // same as in nutch-default.xml, whatever a local nutch-site.xml contains
    conf.set(UpdateHostDb.HOSTDB_PERCENTILES, "50,75,95,99");
    // no DNS checks, same as UpdateHostDb without any of the -check* options
    conf.setBoolean(UpdateHostDb.HOSTDB_CHECK_FAILED, false);
    conf.setBoolean(UpdateHostDb.HOSTDB_CHECK_NEW, false);
    conf.setBoolean(UpdateHostDb.HOSTDB_CHECK_KNOWN, false);
  }

  /** The default percentiles of the squares of 1, 2, ..., 100. */
  @Test
  void testPercentiles() throws Exception {
    float[] values = new float[100];
    TDigest digest = TDigest.createDigest(100);
    for (int i = 0; i < values.length; i++) {
      values[i] = (i + 1) * (i + 1);
      digest.add(values[i]);
    }

    HostDatum host = reduce(values);

    assertEquals((float) digest.quantile(0.5), percentile(host, 50));
    // the square root is the position of the value, give or take one or two
    assertEquals(50, Math.sqrt(percentile(host, 50)), 1.9);
    assertEquals(75, Math.sqrt(percentile(host, 75)), 1.9);
    assertEquals(95, Math.sqrt(percentile(host, 95)), 1.9);
    assertEquals(99, Math.sqrt(percentile(host, 99)), 1.9);
  }

  /** All percentiles of a single value are equal to this value. */
  @Test
  void testPercentilesOfSingleValue() throws Exception {
    HostDatum host = reduce(0.25f);

    for (int p : new int[] { 50, 75, 95, 99 }) {
      assertEquals(0.25f, percentile(host, p), "percentile " + p);
    }
  }

  /** The percentiles 0 and 100 are the minimum and the maximum. */
  @Test
  void testLowestAndHighestPercentile() throws Exception {
    conf.set(UpdateHostDb.HOSTDB_PERCENTILES, "0,100");

    HostDatum host = reduce(7, 3, 11, 5);

    assertEquals(3, percentile(host, 0));
    assertEquals(11, percentile(host, 100));
  }

  /** The error names the property and the value, before any host is read. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = { "-1 | -1", "101 | 101",
      "50,75,101 | 101", "-1,50 | -1" })
  void testPercentileOutOfRangeIsRejected(String percentiles, String wrong) {
    conf.set(UpdateHostDb.HOSTDB_PERCENTILES, percentiles);
    UpdateHostDbReducer reducer = new UpdateHostDbReducer();
    Reducer<Text, NutchWritable, Text, HostDatum>.Context context = wrap(
        reducer, new HashMap<>()).getContext();

    IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
        () -> reducer.setup(context));

    assertEquals("hostdb.percentiles must be a list of integers from 0 to 100,"
        + " but it contains " + wrong, e.getMessage());
  }

  private ReducerContextWrapper<Text, NutchWritable, Text, HostDatum> wrap(
      UpdateHostDbReducer reducer, Map<Text, HostDatum> hosts) {
    return new ReducerContextWrapper<>(reducer, conf, hosts);
  }

  /** Runs the reducer on one fetched page per value. */
  private HostDatum reduce(float... values)
      throws IOException, InterruptedException {
    List<NutchWritable> pages = new ArrayList<>();
    for (float value : values) {
      CrawlDatum page = new CrawlDatum(CrawlDatum.STATUS_DB_FETCHED, 0);
      page.getMetaData().put(new Text(FIELD), new FloatWritable(value));
      pages.add(new NutchWritable(page));
    }
    Text key = new Text("example.org");
    Map<Text, HostDatum> hosts = new HashMap<>();
    UpdateHostDbReducer reducer = new UpdateHostDbReducer();
    ReducerContextWrapper<Text, NutchWritable, Text, HostDatum> wrapper = wrap(
        reducer, hosts);
    reducer.setup(wrapper.getContext());
    reducer.reduce(key, pages, wrapper.getContext());
    return hosts.get(key);
  }

  private static float percentile(HostDatum host, int percentile) {
    Text name = new Text("pct" + percentile + "." + FIELD);
    return ((FloatWritable) host.getMetaData().get(name)).get();
  }
}
