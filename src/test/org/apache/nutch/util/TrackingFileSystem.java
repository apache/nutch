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

import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.util.Progressable;

/**
 * Local file system which keeps track of the files open for writing, and which
 * can be told to fail on creating or closing a file. Used to test that output
 * writers are not leaked.
 */
public class TrackingFileSystem extends RawLocalFileSystem {

  private static final Set<String> OPEN = ConcurrentHashMap.newKeySet();
  private static volatile String failOnCreate;
  private static volatile String failOnClose;

  /** Makes this class the implementation of the "file" scheme. */
  public static void install(Configuration conf) {
    conf.setClass("fs.file.impl", TrackingFileSystem.class,
        org.apache.hadoop.fs.FileSystem.class);
    conf.setBoolean("fs.file.impl.disable.cache", true);
    OPEN.clear();
    failOnCreate = null;
    failOnClose = null;
  }

  /** Fail to create any file whose path ends with the given suffix. */
  public static void failOnCreate(String suffix) {
    failOnCreate = suffix;
  }

  /** Fail on closing any file whose path ends with the given suffix. */
  public static void failOnClose(String suffix) {
    failOnClose = suffix;
  }

  /** Paths of the files which are currently open for writing. */
  public static Set<String> openFiles() {
    return Set.copyOf(OPEN);
  }

  @Override
  public FSDataOutputStream create(Path f, boolean overwrite, int bufferSize,
      short replication, long blockSize, Progressable progress)
      throws IOException {
    checkCreate(f);
    return track(f, super.create(f, overwrite, bufferSize, replication,
        blockSize, progress));
  }

  @Override
  public FSDataOutputStream create(Path f, FsPermission permission,
      boolean overwrite, int bufferSize, short replication, long blockSize,
      Progressable progress) throws IOException {
    checkCreate(f);
    return track(f, super.create(f, permission, overwrite, bufferSize,
        replication, blockSize, progress));
  }

  private void checkCreate(Path f) throws IOException {
    if (failOnCreate != null && f.toUri().getPath().endsWith(failOnCreate)) {
      throw new IOException("Simulated failure to create " + f);
    }
  }

  private FSDataOutputStream track(Path f, FSDataOutputStream out)
      throws IOException {
    String name = f.toUri().getPath();
    OPEN.add(name);
    OutputStream tracked = new FilterOutputStream(out) {
      @Override
      public void write(byte[] b, int off, int len) throws IOException {
        this.out.write(b, off, len);
      }

      @Override
      public void close() throws IOException {
        OPEN.remove(name);
        super.close();
        if (failOnClose != null && name.endsWith(failOnClose)) {
          throw new IOException("Simulated failure to close " + name);
        }
      }
    };
    return new FSDataOutputStream(tracked, null);
  }
}
