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
package org.apache.nutch.scoring.webgraph;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.Job;
import org.apache.nutch.crawl.CrawlDBTestUtil;
import org.apache.nutch.util.FaultyFileSystem;
import org.apache.nutch.util.FaultyFileSystem.Fault;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Tests how the WebGraph is locked and its parts are replaced. */
class TestWebGraph {

  private static final String PART = "/part-r-00000";

  private final Path testDir = new Path("build/test/test-webgraph");
  private final Path webGraphDb = new Path(testDir, "webgraphdb");
  private final Path lock = new Path(webGraphDb, WebGraph.LOCK_NAME);
  private final Path oldOutlinks = new Path(webGraphDb,
      WebGraph.OLD_OUTLINK_DIR);
  private Path[] segments;

  private Configuration conf;
  private FileSystem fs;

  @BeforeEach
  void setUp() throws Exception {
    conf = CrawlDBTestUtil.createContext().getConfiguration();
    // speed up the tests: ask more often whether a job is finished
    conf.setInt(Job.PROGRESS_MONITOR_POLL_INTERVAL_KEY, 20);
    fs = FileSystem.getLocal(conf);
    fs.delete(testDir, true);
    Path segment = new Path(testDir, "segment");
    CrawlDBTestUtil.createParseData(conf, segment, "http://example.org/",
        "http://example.com/");
    segments = new Path[] { segment };
  }

  @AfterEach
  void tearDown() throws IOException {
    fs.delete(testDir, true);
  }

  private void createWebGraph(Configuration config) throws Exception {
    WebGraph webGraph = new WebGraph();
    webGraph.setConf(config);
    webGraph.createWebGraph(webGraphDb, segments, false, false);
  }

  private int count(String glob) throws IOException {
    return fs.globStatus(new Path(webGraphDb, glob)).length;
  }

  private void assertComplete() throws IOException {
    for (String dir : new String[] { WebGraph.OUTLINK_DIR, WebGraph.INLINK_DIR,
        WebGraph.NODE_DIR }) {
      assertEquals(1, count(dir + PART), dir);
      assertEquals(0, count(dir + "-*"), "output of the job for " + dir);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void testInstall(boolean preserveBackup) throws Exception {
    conf.setBoolean("db.preserve.backup", preserveBackup);
    createWebGraph(conf);
    createWebGraph(conf);
    assertComplete();
    assertEquals(preserveBackup, fs.exists(oldOutlinks));
    assertFalse(fs.exists(lock), "Lock file should be removed after success");
  }

  /**
   * @param fault
   *          how the installation fails
   * @param target
   *          where the data cannot be moved to
   * @param former
   *          where the data to be replaced should be then
   * @param output
   *          the job output which was not installed
   */
  @ParameterizedTest
  @CsvSource({
      "RENAME_THROWS, outlinks/old, outlinks/current, outlinks/current-*",
      "RENAME_RETURNS_FALSE, outlinks/old, outlinks/current,"
          + " outlinks/current-*",
      "RENAME_THROWS, outlinks/current, outlinks/old, outlinks/current-*",
      "RENAME_RETURNS_FALSE, outlinks/current, outlinks/old,"
          + " outlinks/current-*",
      "RENAME_THROWS, inlinks.old, inlinks, inlinks-*",
      "RENAME_RETURNS_FALSE, inlinks.old, inlinks, inlinks-*",
      "RENAME_THROWS, inlinks, inlinks.old, inlinks-*",
      "RENAME_RETURNS_FALSE, inlinks, inlinks.old, inlinks-*",
      "RENAME_THROWS, nodes.old, nodes, nodes-*",
      "RENAME_RETURNS_FALSE, nodes.old, nodes, nodes-*",
      "RENAME_THROWS, nodes, nodes.old, nodes-*",
      "RENAME_RETURNS_FALSE, nodes, nodes.old, nodes-*" })
  void testLockKeptIfInstallFails(Fault fault, String target, String former,
      String output) throws Exception {
    createWebGraph(conf);
    fs.delete(oldOutlinks, true);
    Configuration faulty = FaultyFileSystem.configure(conf, fault,
        "/webgraphdb/" + target + "$");
    IOException e = assertThrows(IOException.class,
        () -> createWebGraph(faulty));
    assertTrue(e.getMessage().startsWith("Failed to install the new WebGraph "),
        e.getMessage());
    assertTrue(fs.exists(lock),
        "Lock file should be kept if the installation failed");
    assertEquals(1, count(output + PART),
        "Job output should be kept if the installation failed");
    assertEquals(1, count(former + PART),
        "Former data should be kept if the installation failed");
  }

  @Test
  void testLockKeptIfBackupNotDeleted() throws Exception {
    conf.setBoolean("db.preserve.backup", false);
    Configuration faulty = FaultyFileSystem.configure(conf, Fault.DELETE_THROWS,
        "/outlinks/old$");
    assertThrows(IOException.class, () -> createWebGraph(faulty));
    assertTrue(fs.exists(lock),
        "Lock file should be kept if the WebGraph is not complete");
    assertEquals(1, count(WebGraph.OUTLINK_DIR + PART));
  }

  @ParameterizedTest
  @ValueSource(strings = { WebGraph.OUTLINK_DIR, WebGraph.INLINK_DIR,
      WebGraph.NODE_DIR })
  void testLockRemovedIfJobFails(String dir) throws Exception {
    createWebGraph(conf);
    Configuration faulty = FaultyFileSystem.configure(conf, Fault.CREATE_THROWS,
        "/" + dir + "-[0-9]+/");
    assertThrows(RuntimeException.class, () -> createWebGraph(faulty));
    assertComplete();
    assertFalse(fs.exists(lock),
        "Lock file should be removed if the job fails");
  }

  /** LinkRank replaces the nodes of the WebGraph, too. */
  @Test
  void testLinkRankKeepsNodesIfInstallFails() throws Exception {
    createWebGraph(conf);
    conf.setInt("link.analyze.num.iterations", 1);
    LinkRank linkRank = new LinkRank(FaultyFileSystem.configure(conf,
        Fault.RENAME_RETURNS_FALSE, "/webgraphdb/nodes$"));
    assertThrows(IOException.class, () -> linkRank.analyze(webGraphDb));
    assertEquals(1, count("nodes.old/part-r-00000"),
        "former nodes should be kept if the installation failed");
    assertEquals(1, count("linkrank/nodes/part-r-00000"),
        "new nodes should be kept if the installation failed");
  }
}
