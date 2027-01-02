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

import java.io.IOException;
import java.util.regex.Pattern;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.util.Progressable;

/**
 * A local file system on which one operation fails for selected paths, to test
 * how tools handle a failed job or a failed installation of the job output.
 */
public class FaultyFileSystem extends LocalFileSystem {

  /** What fails. */
  public enum Fault {
    /** renaming to a selected path returns false, as HDFS does in some cases */
    RENAME_RETURNS_FALSE,
    /** renaming to a selected path throws an exception */
    RENAME_THROWS,
    /** creating a selected file throws an exception */
    CREATE_THROWS,
    /** deleting a selected path throws an exception */
    DELETE_THROWS
  }

  private static final String PREFIX = "test.faulty.fs.";

  /**
   * @param conf
   *          configuration, is not changed
   * @param fault
   *          the operation which fails
   * @param regex
   *          selects the paths, it needs to match only a part of the path
   * @return copy of the configuration which uses this file system
   */
  public static Configuration configure(Configuration conf, Fault fault,
      String regex) {
    Configuration faulty = new Configuration(conf);
    faulty.setClass("fs.file.impl", FaultyFileSystem.class,
        LocalFileSystem.class);
    faulty.setBoolean("fs.file.impl.disable.cache", true);
    faulty.set(PREFIX + fault, regex);
    return faulty;
  }

  private boolean fails(Fault fault, Path path) {
    String regex = getConf().get(PREFIX + fault);
    return regex != null
        && Pattern.compile(regex).matcher(path.toString()).find();
  }

  @Override
  public boolean rename(Path src, Path dst) throws IOException {
    if (fails(Fault.RENAME_RETURNS_FALSE, dst)) {
      return false;
    }
    if (fails(Fault.RENAME_THROWS, dst)) {
      throw new IOException("Test: cannot rename to " + dst);
    }
    return super.rename(src, dst);
  }

  @Override
  public boolean delete(Path path, boolean recursive) throws IOException {
    if (fails(Fault.DELETE_THROWS, path)) {
      throw new IOException("Test: cannot delete " + path);
    }
    return super.delete(path, recursive);
  }

  @Override
  public FSDataOutputStream create(Path path, FsPermission permission,
      boolean overwrite, int bufferSize, short replication, long blockSize,
      Progressable progress) throws IOException {
    if (fails(Fault.CREATE_THROWS, path)) {
      throw new IOException("Test: cannot create " + path);
    }
    return super.create(path, permission, overwrite, bufferSize, replication,
        blockSize, progress);
  }
}
