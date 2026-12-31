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

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.nutch.util.FaultyFileSystem.Fault;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

public class TestFSUtils {

  private final Path testDir = new Path("build/test/test-fsutils");
  private final Path current = new Path(testDir, "db");
  private final Path old = new Path(testDir, "db.old");
  private final Path replacement = new Path(testDir, "db-new");

  private Configuration conf;
  private FileSystem fs;

  @BeforeEach
  public void setUp() throws IOException {
    conf = NutchConfiguration.create();
    fs = FileSystem.getLocal(conf);
    fs.delete(testDir, true);
  }

  @AfterEach
  public void tearDown() throws IOException {
    fs.delete(testDir, true);
  }

  /** Creates a folder with a single file. */
  private void create(Path dir, String file) throws IOException {
    fs.mkdirs(dir);
    fs.createNewFile(new Path(dir, file));
  }

  /** The folder contains only the given file: nothing lost, nothing mixed. */
  private void assertContent(String file, Path dir) throws IOException {
    assertTrue(fs.exists(new Path(dir, file)), dir + " should contain " + file);
    assertEquals(1, fs.listStatus(dir).length,
        dir + " should contain nothing else");
  }

  private FileSystem faulty(Fault fault, String regex) throws IOException {
    return testDir
        .getFileSystem(FaultyFileSystem.configure(conf, fault, regex));
  }

  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  public void testReplace(boolean removeOld) throws IOException {
    create(current, "1");
    create(replacement, "2");
    FSUtils.replace(fs, current, replacement, removeOld);
    assertContent("2", current);
    assertFalse(fs.exists(replacement));
    assertEquals(!removeOld, fs.exists(old));
    if (!removeOld) {
      assertContent("1", old);
    }
  }

  @Test
  public void testReplaceNothing() throws IOException {
    create(replacement, "2");
    FSUtils.replace(fs, current, replacement, true);
    assertContent("2", current);
    assertFalse(fs.exists(replacement));
    assertFalse(fs.exists(old));
  }

  @ParameterizedTest
  @EnumSource(names = { "RENAME_RETURNS_FALSE", "RENAME_THROWS" })
  public void testCurrentNotMoved(Fault fault) throws IOException {
    create(current, "1");
    create(replacement, "2");
    FileSystem faultyFs = faulty(fault, "/db[.]old$");
    assertThrows(IOException.class,
        () -> FSUtils.replace(faultyFs, current, replacement, true));
    assertContent("1", current);
    assertContent("2", replacement);
  }

  @ParameterizedTest
  @EnumSource(names = { "RENAME_RETURNS_FALSE", "RENAME_THROWS" })
  public void testReplacementNotMoved(Fault fault) throws IOException {
    create(current, "1");
    create(replacement, "2");
    FileSystem faultyFs = faulty(fault, "/db$");
    assertThrows(IOException.class,
        () -> FSUtils.replace(faultyFs, current, replacement, true));
    assertFalse(fs.exists(current));
    assertContent("1", old);
    assertContent("2", replacement);
  }

  /** The user needs to know which data was not moved, and where to. */
  @Test
  public void testExceptionNamesBothPaths() throws IOException {
    create(current, "1");
    create(replacement, "2");
    FileSystem faultyFs = faulty(Fault.RENAME_RETURNS_FALSE, "/db[.]old$");
    IOException e = assertThrows(IOException.class,
        () -> FSUtils.replace(faultyFs, current, replacement, true));
    assertEquals("Failed to rename " + current + " to " + old, e.getMessage());
  }
}
