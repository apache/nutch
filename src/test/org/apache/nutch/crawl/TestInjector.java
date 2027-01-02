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

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.SequenceFile;
import org.apache.hadoop.io.SequenceFile.Reader.Option;
import org.apache.hadoop.io.Text;
import org.apache.nutch.util.FaultyFileSystem;
import org.apache.nutch.util.FaultyFileSystem.Fault;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.*;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Basic injector test: 1. Creates a text file with urls 2. Injects them into
 * crawldb 3. Reads crawldb entries and verifies contents 4. Injects more urls
 * into webdb 5. Reads crawldb entries and verifies contents
 *
 */
public class TestInjector {

  private Configuration conf;
  private FileSystem fs;
  final static Path testdir = new Path("build/test/inject-test");
  Path crawldbPath;
  Path urlPath;

  @BeforeEach
  public void setUp() throws Exception {
    conf = CrawlDBTestUtil.createContext().getConfiguration();
    urlPath = new Path(testdir, "urls");
    crawldbPath = new Path(testdir, "crawldb");
    fs = FileSystem.get(conf);
    if (fs.exists(urlPath))
      fs.delete(urlPath, false);
    if (fs.exists(crawldbPath))
      fs.delete(crawldbPath, true);
  }

  @AfterEach
  public void tearDown() throws IOException {
    fs.delete(testdir, true);
  }

  @Test
  public void testInject()
      throws IOException, ClassNotFoundException, InterruptedException {
    ArrayList<String> urls = new ArrayList<String>();
    // We'll use a separate list for MD so we can still compare url with
    // containsAll
    ArrayList<String> metadata = new ArrayList<String>();
    for (int i = 0; i < 100; i++) {
      urls.add("http://zzz.com/" + i + ".html");
      metadata.add("\tnutch.score=2." + i
          + "\tnutch.fetchInterval=171717\tkey=value");
    }
    CrawlDBTestUtil.generateSeedList(fs, urlPath, urls, metadata);

    Injector injector = new Injector(conf);
    injector.inject(crawldbPath, urlPath);

    // verify results
    List<String> read = readCrawldb();

    Collections.sort(read);
    Collections.sort(urls);

    assertEquals(urls.size(), read.size());

    assertTrue(read.containsAll(urls));
    assertTrue(urls.containsAll(read));

    // inject more urls
    ArrayList<String> urls2 = new ArrayList<String>();
    for (int i = 0; i < 100; i++) {
      urls2.add("http://xxx.com/" + i + ".html");
      // We'll overwrite previously injected records but preserve their original
      // MD
      urls2.add("http://zzz.com/" + i + ".html");
    }
    CrawlDBTestUtil.generateSeedList(fs, urlPath, urls2);
    injector = new Injector(conf);
    conf.setBoolean("db.injector.update", true);
    injector.inject(crawldbPath, urlPath);
    urls.addAll(urls2);

    // verify results
    read = readCrawldb();

    Collections.sort(read);
    Collections.sort(urls);

    // We should have 100 less records because we've overwritten
    assertEquals(urls.size() - 100, read.size());

    assertTrue(read.containsAll(urls));
    assertTrue(urls.containsAll(read));

    // Check if we correctly preserved MD
    Map<String, CrawlDatum> records = readCrawldbRecords();

    // Iterate over the urls, we're looking for http://zzz.com/ prefixed URLs
    // so we can check for MD and score and interval
    Text writableKey = new Text("key");
    Text writableValue = new Text("value");
    for (String url : urls) {
      if (url.indexOf("http://zzz") == 0) {
        // Check for fetch interval
        assertEquals(171717, records.get(url).getFetchInterval());
        // Check for default score
        assertTrue(records.get(url).getScore() != 1.0);
        // Check for MD key=value
        assertEquals(writableValue,
            records.get(url).getMetaData().get(writableKey));
      }
    }
  }

  /**
   * The lock file must be removed after a successful injection.
   */
  @Test
  public void testLockRemovedOnSuccess() throws Exception {
    CrawlDBTestUtil.generateSeedList(fs, urlPath,
        List.of("http://zzz.com/1.html"));
    new Injector(conf).inject(crawldbPath, urlPath);
    assertFalse(fs.exists(new Path(crawldbPath, CrawlDb.LOCK_NAME)),
        "Lock file should be removed after a successful injection");
  }

  /**
   * The lock file must be removed if the injector job fails (here: because of
   * an invalid CrawlDb input file), so that the CrawlDb is not left locked.
   */
  @Test
  public void testLockRemovedIfJobFails() throws Exception {
    CrawlDBTestUtil.generateSeedList(fs, urlPath,
        List.of("http://zzz.com/1.html"));
    // a file in current/ which is not a SequenceFile makes the job fail
    Path current = new Path(crawldbPath, CrawlDb.CURRENT_NAME);
    try (FSDataOutputStream out = fs.create(new Path(current, "invalid"))) {
      out.write("not a SequenceFile".getBytes(StandardCharsets.UTF_8));
    }
    Injector injector = new Injector(conf);
    assertThrows(Exception.class, () -> injector.inject(crawldbPath, urlPath),
        "Injector should fail if the job fails");
    assertFalse(fs.exists(new Path(crawldbPath, CrawlDb.LOCK_NAME)),
        "Lock file should be removed if the injector job fails");
  }

  /**
   * The lock file must also be removed if the job fails with an unchecked
   * exception (here: because of an invalid staging directory).
   */
  @Test
  public void testLockRemovedOnUncheckedException() throws Exception {
    CrawlDBTestUtil.generateSeedList(fs, urlPath,
        List.of("http://zzz.com/1.html"));
    conf.set("mapreduce.jobtracker.staging.root.dir", ":");
    Injector injector = new Injector(conf);
    assertThrows(IllegalArgumentException.class,
        () -> injector.inject(crawldbPath, urlPath),
        "Injector should fail if the job cannot be submitted");
    assertFalse(fs.exists(new Path(crawldbPath, CrawlDb.LOCK_NAME)),
        "Lock file should be removed if the injector job fails");
  }

  /**
   * NUTCH-3080: if the CrawlDb installation fails after the injector job
   * succeeded, the CrawlDb may be incomplete or damaged. The lock file and the
   * new (temporary) CrawlDb must be kept to allow for a manual cleanup.
   */
  @Test
  public void testLockKeptIfInstallFails() throws Exception {
    CrawlDBTestUtil.generateSeedList(fs, urlPath,
        List.of("http://zzz.com/1.html"));
    // The installation renames the backup old/ to old.old/: a regular file
    // old.old makes the rename and thus the installation fail.
    fs.mkdirs(new Path(crawldbPath, "old"));
    fs.createNewFile(new Path(crawldbPath, "old.old"));
    Injector injector = new Injector(conf);
    assertThrows(IOException.class, () -> injector.inject(crawldbPath, urlPath),
        "Injector should fail if the CrawlDb cannot be installed");
    assertTrue(fs.exists(new Path(crawldbPath, CrawlDb.LOCK_NAME)),
        "Lock file should be kept if the CrawlDb installation failed");
    FileStatus[] tempCrawlDbs = fs
        .globStatus(new Path(crawldbPath, "crawldb-*"));
    assertEquals(1, tempCrawlDbs.length,
        "Job output should be kept if the CrawlDb installation failed");
  }

  /**
   * NUTCH-3264: if the new CrawlDb cannot be moved to current/, the file system
   * may return false instead of throwing an exception. The injection must not
   * be reported as successful then, and nothing may be deleted.
   */
  @Test
  public void testFailIfCrawlDbNotRenamed() throws Exception {
    CrawlDBTestUtil.generateSeedList(fs, urlPath,
        List.of("http://zzz.com/1.html"));
    conf.setBoolean("db.preserve.backup", false);
    new Injector(conf).inject(crawldbPath, urlPath);
    Injector injector = new Injector(FaultyFileSystem.configure(conf,
        Fault.RENAME_RETURNS_FALSE, "/current$"));
    assertThrows(IOException.class, () -> injector.inject(crawldbPath, urlPath),
        "Injector should fail if the CrawlDb cannot be installed");
    assertTrue(fs.exists(new Path(crawldbPath, CrawlDb.LOCK_NAME)),
        "Lock file should be kept if the CrawlDb installation failed");
    assertTrue(fs.exists(new Path(crawldbPath, "old/part-r-00000")),
        "Former CrawlDb should be kept if the CrawlDb installation failed");
    assertEquals(1,
        fs.globStatus(new Path(crawldbPath, "crawldb-*/part-r-00000")).length,
        "Job output should be kept if the CrawlDb installation failed");
  }

  /**
   * NUTCH-3080: a failed installation may leave a locked CrawlDb without
   * current/. The next injection must not create an empty one: restoring the
   * backup with <code>mv old current</code> would then move it into current/.
   */
  @Test
  public void testCurrentNotCreatedIfLocked() throws Exception {
    CrawlDBTestUtil.generateSeedList(fs, urlPath,
        List.of("http://zzz.com/1.html"));
    fs.mkdirs(new Path(crawldbPath, "old"));
    fs.createNewFile(new Path(crawldbPath, CrawlDb.LOCK_NAME));
    Injector injector = new Injector(conf);
    assertThrows(IOException.class, () -> injector.inject(crawldbPath, urlPath),
        "Injector should fail if the CrawlDb is locked");
    assertFalse(fs.exists(new Path(crawldbPath, CrawlDb.CURRENT_NAME)),
        "current/ should not be created if the CrawlDb is locked");
    assertTrue(fs.exists(new Path(crawldbPath, CrawlDb.LOCK_NAME)),
        "Lock file of another job should be kept");
  }

  private List<String> readCrawldb() throws IOException {
    Path dbfile = new Path(crawldbPath, CrawlDb.CURRENT_NAME
        + "/part-r-00000/data");
    System.out.println("reading:" + dbfile);
    Option rFile = SequenceFile.Reader.file(dbfile);
    @SuppressWarnings("resource")
    SequenceFile.Reader reader = new SequenceFile.Reader(conf, rFile);
    ArrayList<String> read = new ArrayList<String>();

    READ: do {
      Text key = new Text();
      CrawlDatum value = new CrawlDatum();
      if (!reader.next(key, value))
        break READ;
      read.add(key.toString());
    } while (true);

    return read;
  }

  private HashMap<String, CrawlDatum> readCrawldbRecords() throws IOException {
    Path dbfile = new Path(crawldbPath, CrawlDb.CURRENT_NAME
        + "/part-r-00000/data");
    System.out.println("reading:" + dbfile);
    Option rFile = SequenceFile.Reader.file(dbfile);
    @SuppressWarnings("resource")
    SequenceFile.Reader reader = new SequenceFile.Reader(conf, rFile);
    HashMap<String, CrawlDatum> read = new HashMap<String, CrawlDatum>();

    READ: do {
      Text key = new Text();
      CrawlDatum value = new CrawlDatum();
      if (!reader.next(key, value))
        break READ;
      read.put(key.toString(), value);
    } while (true);

    return read;
  }
}
