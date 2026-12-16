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
package org.apache.nutch.util;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.util.ToolRunner;
import org.apache.nutch.crawl.CrawlDBTestUtil;
import org.apache.nutch.crawl.CrawlDBTestUtil.URLCrawlDatum;
import org.apache.nutch.crawl.CrawlDatum;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests for {@link CrawlCompletionStats}, in particular that URLs with a
 * protocol provided only by a plugin (here: protocol-foo) are counted
 * (NUTCH-3081).
 */
public class TestCrawlCompletionStats {

  @TempDir
  File tempDir;

  private Configuration conf;
  private Path crawlDb;

  @BeforeEach
  public void setUp() throws Exception {
    conf = NutchConfiguration.create();
    // protocol-foo provides the URL stream handler for foo:// URLs
    conf.set("plugin.includes", "protocol-foo");
    FileSystem fs = FileSystem.get(conf);
    crawlDb = new Path(tempDir.getAbsolutePath(), "crawldb");
    // MapFile keys must be sorted
    List<URLCrawlDatum> list = new ArrayList<>();
    list.add(new URLCrawlDatum(new Text("foo://www.example.com/"),
        new CrawlDatum(CrawlDatum.STATUS_DB_FETCHED, 0, 0.0f)));
    list.add(new URLCrawlDatum(new Text("foo://www.example.com/page"),
        new CrawlDatum(CrawlDatum.STATUS_DB_UNFETCHED, 0, 0.0f)));
    list.add(new URLCrawlDatum(new Text("http://www.example.org/"),
        new CrawlDatum(CrawlDatum.STATUS_DB_FETCHED, 0, 0.0f)));
    CrawlDBTestUtil.createCrawlDb(conf, fs, crawlDb, list);
  }

  @Test
  public void testHostStatsWithPluginProtocol() throws Exception {
    Set<String> expected = new TreeSet<>();
    expected.add("1\twww.example.com FETCHED");
    expected.add("1\twww.example.com UNFETCHED");
    expected.add("1\twww.example.org FETCHED");
    assertEquals(expected, runStats("host"),
        "foo:// URLs not counted, protocol plugin not loaded?");
  }

  @Test
  public void testDomainStatsWithPluginProtocol() throws Exception {
    Set<String> expected = new TreeSet<>();
    expected.add("1\texample.com FETCHED");
    expected.add("1\texample.com UNFETCHED");
    expected.add("1\texample.org FETCHED");
    assertEquals(expected, runStats("domain"),
        "foo:// URLs not counted, protocol plugin not loaded?");
  }

  /**
   * Run {@link CrawlCompletionStats} on the test CrawlDb.
   *
   * @param mode
   *          statistics mode, "host" or "domain"
   * @return lines of the job output
   */
  private Set<String> runStats(String mode) throws Exception {
    File outputDir = new File(tempDir, "stats-" + mode);
    String[] args = { "-inputDirs", crawlDb.toString(), "-mode", mode,
        "-outputDir", outputDir.getAbsolutePath() };
    int result = ToolRunner.run(conf, new CrawlCompletionStats(), args);
    assertEquals(0, result, "CrawlCompletionStats did not succeed");
    File output = new File(outputDir, "part-r-00000");
    return new TreeSet<>(
        Files.readAllLines(output.toPath(), StandardCharsets.UTF_8));
  }
}
