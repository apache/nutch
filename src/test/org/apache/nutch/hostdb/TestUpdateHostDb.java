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
import static org.junit.jupiter.api.Assertions.assertFalse;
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
import org.apache.nutch.util.FaultyFileSystem;
import org.apache.nutch.util.FaultyFileSystem.Fault;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Tests how UpdateHostDb locks and replaces the HostDb. */
public class TestUpdateHostDb {

  private final Path testDir = new Path("build/test/test-updatehostdb");
  private final Path crawlDb = new Path(testDir, "crawldb");
  private final Path hostDb = new Path(testDir, "hostdb");
  private final Path current = new Path(hostDb, "current");
  private final Path old = new Path(hostDb, "old");
  private final Path lock = new Path(hostDb, UpdateHostDb.LOCK_NAME);

  private Configuration conf;
  private FileSystem fs;

  @BeforeEach
  public void setUp() throws Exception {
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
  public void tearDown() throws IOException {
    fs.delete(testDir, true);
  }

  private int run(Configuration config, Path crawlDbPath) throws Exception {
    UpdateHostDb tool = new UpdateHostDb();
    tool.setConf(config);
    return tool.run(new String[] { "-hostdb", hostDb.toString(), "-crawldb",
        crawlDbPath.toString() });
  }

  private int countNewHostDbs() throws IOException {
    return fs.globStatus(new Path(hostDb, "hostdb-*")).length;
  }

  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  public void testInstall(boolean preserveBackup) throws Exception {
    conf.setBoolean("db.preserve.backup", preserveBackup);
    assertEquals(0, run(conf, crawlDb));
    assertTrue(fs.exists(new Path(current, "part-r-00000")));
    assertEquals(preserveBackup, fs.exists(old));
    assertEquals(0, countNewHostDbs());
    assertFalse(fs.exists(lock), "Lock file should be removed after success");
  }

  @ParameterizedTest
  @CsvSource({ "RENAME_THROWS, old", "RENAME_THROWS, current",
      "RENAME_RETURNS_FALSE, old", "RENAME_RETURNS_FALSE, current" })
  public void testLockKeptIfInstallFails(Fault fault, String target)
      throws Exception {
    assertEquals(0, run(conf, crawlDb));
    fs.delete(old, true);
    assertEquals(-1, run(
        FaultyFileSystem.configure(conf, fault, "/" + target + "$"), crawlDb));
    assertTrue(fs.exists(lock),
        "Lock file should be kept if the installation failed");
    assertEquals(1, countNewHostDbs(),
        "Job output should be kept if the installation failed");
    assertTrue(
        fs.exists(
            new Path(target.equals("old") ? current : old, "part-r-00000")),
        "Former HostDb should be kept if the installation failed");
  }

  @Test
  public void testLockKeptIfBackupNotDeleted() throws Exception {
    conf.setBoolean("db.preserve.backup", false);
    assertEquals(-1, run(
        FaultyFileSystem.configure(conf, Fault.DELETE_THROWS, "/hostdb/old$"),
        crawlDb));
    assertTrue(fs.exists(lock),
        "Lock file should be kept if the installation failed");
    assertTrue(fs.exists(new Path(current, "part-r-00000")));
  }

  @Test
  public void testLockRemovedIfJobFails() throws Exception {
    assertEquals(-1, run(FaultyFileSystem.configure(conf, Fault.CREATE_THROWS,
        "/hostdb-[0-9]+/"), crawlDb));
    assertFalse(fs.exists(lock),
        "Lock file should be removed if the job fails");
    assertEquals(0, countNewHostDbs());
  }

  @Test
  public void testLockRemovedIfJobNotSubmitted() throws Exception {
    assertEquals(-1, run(conf, new Path(testDir, "missing")));
    assertFalse(fs.exists(lock),
        "Lock file should be removed if the job is not submitted");
  }

  /**
   * After a failed installation, current/ may be missing. If an empty one were
   * created, <code>mv old current</code> would not restore the backup, but move
   * it into current/.
   */
  @Test
  public void testCurrentNotCreatedIfLocked() throws Exception {
    fs.mkdirs(old);
    fs.createNewFile(lock);
    assertEquals(-1, run(conf, crawlDb));
    assertFalse(fs.exists(current),
        "current/ should not be created if the HostDb is locked");
    assertTrue(fs.exists(lock), "Lock file of another job should be kept");
  }
}
