/**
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

import org.apache.commons.io.FileUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.util.ToolRunner;
import org.apache.nutch.util.NutchConfiguration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.*;


/**
 * Test class for CrawlDbReader. It shares the sample CrawlDb with the test
 * class {@link TestCrawlDbDeduplication}.
 */
public class TestCrawlDbReader {

  private static final Logger LOG = LoggerFactory
      .getLogger(MethodHandles.lookup().lookupClass());

  protected Configuration conf;
  protected FileSystem fs;
  protected String testDir;
  protected Path testCrawlDb;
  protected CrawlDbReader reader;

  protected void checkStatus(String url, byte status) throws IOException {
    CrawlDatum datum = reader.get(testCrawlDb.toString(), url, conf);
    assertNotNull(datum, "No CrawlDatum found in CrawlDb for " + url);
    assertEquals(
        status, datum.getStatus(),
        "Expected status for " + url + ": " + CrawlDatum.getStatusName(status));
  }

  @BeforeEach
  public void setUp() throws Exception {
    conf = NutchConfiguration.create();
    fs = FileSystem.get(conf);
    testDir = "test-crawldb-" + new java.util.Random().nextInt();
    // Reusing the sample CrawlDb from TestDeduplicationJob
    File sampleCrawlDb = new File(System.getProperty("test.build.data", "."),
        "deduplication-crawldb");
    LOG.info("Copying CrawlDb {} into test directory {}", sampleCrawlDb,
        testDir);
    FileUtils.copyDirectory(sampleCrawlDb, new File(testDir, "crawldb"));
    testCrawlDb = new Path(testDir, "crawldb");
    for (FileStatus s : fs.listStatus(testCrawlDb)) {
      LOG.info("{}", s);
    }
    reader = new CrawlDbReader();
  }

  @AfterEach
  public void tearDown() {
    try {
      if (fs.exists(testCrawlDb)) {
        fs.delete(new Path(testDir), true);
      }
      reader.close();
    } catch (Exception e) {
    }
  }

  @Test
  public void testReaderCsv() throws Exception {
    String[] args = new String[5];
    args[0] = testCrawlDb.toString();
    args[1] = "-dump";
    args[2] = (new Path(testDir, "crawldb.csv")).toString();
    args[3] = "-format";
    args[4] = "csv";
    int result = ToolRunner.run(conf, new CrawlDbReader(), args);
    assertEquals(0, result, "CrawlDbReader dump CSV job did not succeed");
    String url = "https://nutch.apache.org/";
    String csvExpected = '"' + url + '"' + "," + CrawlDatum.STATUS_DB_FETCHED
        + ",\"" + CrawlDatum.getStatusName(CrawlDatum.STATUS_DB_FETCHED)
        + "\",";
    checkStatus(url, CrawlDatum.STATUS_DB_FETCHED);
    try {
      String csv = FileUtils.readFileToString(
          new File(testDir, "crawldb.csv/part-r-00000"), StandardCharsets.UTF_8);
      assertTrue(csv.contains(url),
          "CrawlDbReader dump CSV output does not contain URL: " + url);
      assertTrue(csv.contains(csvExpected),
          "CrawlDbReader dump CSV output does not contain URL with status "
              + CrawlDatum.getStatusName(CrawlDatum.STATUS_DB_FETCHED));
    } catch (IOException e) {
      fail("Failed to read CrawlDbReader dump CSV output file", e);
    }
  }

}
