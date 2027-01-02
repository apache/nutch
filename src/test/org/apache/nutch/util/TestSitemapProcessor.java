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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.nutch.crawl.CrawlDBTestUtil;
import org.apache.nutch.crawl.CrawlDBTestUtil.URLCrawlDatum;
import org.apache.nutch.crawl.CrawlDatum;
import org.apache.nutch.crawl.CrawlDb;
import org.apache.nutch.util.FaultyFileSystem.Fault;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests how SitemapProcessor locks and replaces the CrawlDb. No sitemaps are
 * fetched.
 */
class TestSitemapProcessor {

  private final Path testDir = new Path("build/test/test-sitemap");
  private final Path crawlDb = new Path(testDir, "crawldb");
  private final Path current = new Path(crawlDb, CrawlDb.CURRENT_NAME);
  private final Path old = new Path(crawlDb, "old");
  private final Path lock = new Path(crawlDb, SitemapProcessor.LOCK_NAME);

  private Configuration conf;
  private FileSystem fs;

  @BeforeEach
  void setUp() throws Exception {
    conf = CrawlDBTestUtil.createContext().getConfiguration();
    // speed up the tests: ask more often whether a job is finished
    conf.setInt(Job.PROGRESS_MONITOR_POLL_INTERVAL_KEY, 20);
    fs = FileSystem.getLocal(conf);
    fs.delete(testDir, true);
    CrawlDBTestUtil.createCrawlDb(conf, fs, crawlDb,
        new ArrayList<>(
            List.of(new URLCrawlDatum(new Text("http://example.org/"),
                new CrawlDatum(CrawlDatum.STATUS_DB_UNFETCHED, 1)))));
  }

  @AfterEach
  void tearDown() throws IOException {
    fs.delete(testDir, true);
  }

  private void run(Configuration config, Path sitemapUrls) throws Exception {
    SitemapProcessor processor = new SitemapProcessor();
    processor.setConf(new Configuration(config));
    processor.sitemap(crawlDb, null, sitemapUrls, true, false, false, 1);
  }

  private int countNewCrawlDbs() throws IOException {
    return fs.globStatus(new Path(crawlDb, "crawldb-*")).length;
  }

  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void testInstall(boolean preserveBackup) throws Exception {
    conf.setBoolean("db.preserve.backup", preserveBackup);
    run(conf, null);
    assertTrue(fs.exists(new Path(current, "part-r-00000")));
    assertEquals(preserveBackup, fs.exists(old));
    assertEquals(0, countNewCrawlDbs());
    assertFalse(fs.exists(lock), "Lock file should be removed after success");
  }

  @ParameterizedTest
  @CsvSource({ "RENAME_THROWS, old", "RENAME_THROWS, current",
      "RENAME_RETURNS_FALSE, old", "RENAME_RETURNS_FALSE, current" })
  void testLockKeptIfInstallFails(Fault fault, String target) throws Exception {
    Configuration faulty = FaultyFileSystem.configure(conf, fault,
        "/" + target + "$");
    IOException e = assertThrows(IOException.class, () -> run(faulty, null));
    assertTrue(e.getMessage().startsWith("Failed to install the new CrawlDb "),
        e.getMessage());
    assertTrue(fs.exists(lock),
        "Lock file should be kept if the installation failed");
    assertEquals(1, countNewCrawlDbs(),
        "Job output should be kept if the installation failed");
    assertTrue(fs.exists(target.equals("old") ? current : old),
        "Former CrawlDb should be kept if the installation failed");
  }

  @Test
  void testLockRemovedIfJobFails() throws Exception {
    Configuration faulty = FaultyFileSystem.configure(conf, Fault.CREATE_THROWS,
        "/crawldb-[0-9]+/");
    assertThrows(RuntimeException.class, () -> run(faulty, null));
    assertFalse(fs.exists(lock),
        "Lock file should be removed if the job fails");
    assertEquals(0, countNewCrawlDbs());
    assertTrue(fs.exists(current));
  }

  @Test
  void testLockRemovedIfJobNotSubmitted() throws Exception {
    assertThrows(IOException.class,
        () -> run(conf, new Path(testDir, "missing")));
    assertFalse(fs.exists(lock),
        "Lock file should be removed if the job is not submitted");
    assertTrue(fs.exists(current));
  }

  /**
   * After a failed installation, current/ may be missing. If an empty one were
   * created, <code>mv old current</code> would not restore the backup, but move
   * it into current/.
   */
  @Test
  void testCurrentNotCreatedIfLocked() throws Exception {
    fs.rename(current, old);
    fs.createNewFile(lock);
    assertThrows(IOException.class, () -> run(conf, null));
    assertFalse(fs.exists(current),
        "current/ should not be created if the CrawlDb is locked");
    assertTrue(fs.exists(lock), "Lock file of another job should be kept");
  }

  @Test
  void testCurrentCreatedIfMissing() throws Exception {
    fs.delete(crawlDb, true);
    run(conf, null);
    assertTrue(fs.exists(current));
    assertFalse(fs.exists(lock));
  }
}
