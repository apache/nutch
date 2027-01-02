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

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.nutch.util.FaultyFileSystem;
import org.apache.nutch.util.FaultyFileSystem.Fault;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Tests how the LinkDb is locked and replaced. */
class TestLinkDb {

  private static final String PAGE = "http://example.org/";

  private final Path testDir = new Path("build/test/test-linkdb");
  private final Path linkDb = new Path(testDir, "linkdb");
  private final Path current = new Path(linkDb, LinkDb.CURRENT_NAME);
  private final Path old = new Path(linkDb, "old");
  private final Path lock = new Path(linkDb, LinkDb.LOCK_NAME);

  private Configuration conf;
  private FileSystem fs;

  @BeforeEach
  void setUp() throws Exception {
    conf = CrawlDBTestUtil.createContext().getConfiguration();
    // speed up the tests: ask more often whether a job is finished
    conf.setInt(Job.PROGRESS_MONITOR_POLL_INTERVAL_KEY, 20);
    fs = FileSystem.getLocal(conf);
    fs.delete(testDir, true);
    // create a LinkDb which is updated by the test
    invert(conf, PAGE, "http://example.com/1");
  }

  @AfterEach
  void tearDown() throws IOException {
    fs.delete(testDir, true);
  }

  /** Adds a single link to the LinkDb. */
  private void invert(Configuration config, String from, String to)
      throws Exception {
    Path segment = new Path(testDir, "segment");
    fs.delete(segment, true);
    CrawlDBTestUtil.createParseData(conf, segment, from, to);
    new LinkDb(config).invert(linkDb, new Path[] { segment }, false, false,
        false);
  }

  private void assertLinked(boolean linked, String url) throws Exception {
    try (LinkDbReader reader = new LinkDbReader(conf, linkDb)) {
      assertEquals(linked, reader.getInlinks(new Text(url)) != null, url);
    }
  }

  @Test
  void testInstall() throws Exception {
    invert(conf, PAGE, "http://example.com/2");
    assertLinked(true, "http://example.com/1");
    assertLinked(true, "http://example.com/2");
    assertFalse(fs.exists(old));
    assertEquals(1, fs.listStatus(linkDb).length,
        "only current/ should remain");
  }

  @ParameterizedTest
  @CsvSource({ "RENAME_THROWS, old", "RENAME_THROWS, current",
      "RENAME_RETURNS_FALSE, old", "RENAME_RETURNS_FALSE, current" })
  void testLockKeptIfInstallFails(Fault fault, String target) throws Exception {
    Configuration faulty = FaultyFileSystem.configure(conf, fault,
        "/linkdb/" + target + "$");
    IOException e = assertThrows(IOException.class,
        () -> invert(faulty, PAGE, "http://example.com/2"));
    assertTrue(e.getMessage().startsWith("Failed to install the new LinkDb "),
        e.getMessage());
    assertTrue(fs.exists(lock),
        "Lock file should be kept if the installation failed");
    assertEquals(1,
        fs.globStatus(new Path(linkDb, "merge-*/part-r-00000")).length,
        "Job output should be kept if the installation failed");
    if (target.equals("current")) {
      assertFalse(fs.exists(current));
      fs.rename(old, current);
    }
    // the former LinkDb is complete, and is not mixed with the new one
    assertLinked(true, "http://example.com/1");
    assertLinked(false, "http://example.com/2");
    assertEquals(1, fs.listStatus(current).length);
  }
}
