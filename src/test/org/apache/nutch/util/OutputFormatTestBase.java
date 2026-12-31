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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.Set;
import java.util.stream.Stream;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.mapreduce.OutputFormat;
import org.apache.hadoop.mapreduce.RecordWriter;
import org.apache.hadoop.mapreduce.TaskAttemptContext;
import org.apache.hadoop.mapreduce.TaskAttemptID;
import org.apache.hadoop.mapreduce.TaskType;
import org.apache.hadoop.mapreduce.task.TaskAttemptContextImpl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Base class for tests that an {@link OutputFormat} does not leak its writers.
 * <p>
 * Subclasses supply the output format, the number of files its record writer
 * opens, and the files to fail on. A {@link TrackingFileSystem} records which
 * files are open and simulates the failures. The record writer has to open all
 * of its files when it is created.
 * <p>
 * Hadoop's MapFile.Writer does not itself release one of its two files if the
 * other one fails. Therefore, for MapFile output, fail on {@code data} when
 * opening and on {@code index} when closing, so that only Nutch code is tested.
 *
 * @param <K>
 *          key type of the output format
 * @param <V>
 *          value type of the output format
 */
// one instance per class, so that the @MethodSource methods need not be static
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public abstract class OutputFormatTestBase<K, V> {

  @TempDir
  java.nio.file.Path outputDir;

  private TaskAttemptContext context;

  /** The output format to test. */
  protected abstract OutputFormat<K, V> createOutputFormat();

  /** The number of files open once the record writer has been created. */
  protected abstract int expectedOpenFiles();

  /** Path suffixes of the files whose creation is made to fail, one per test. */
  protected abstract Stream<String> failOnCreate();

  /** Path suffixes of the files whose closing is made to fail, one per test. */
  protected abstract Stream<String> failOnClose();

  /** Override to set properties required by the output format. */
  protected void configure(Configuration conf) {
  }

  @BeforeEach
  void setUp() {
    Configuration conf = NutchConfiguration.create();
    TrackingFileSystem.install(conf);
    conf.set("mapreduce.output.fileoutputformat.outputdir",
        outputDir.toUri().toString());
    configure(conf);
    context = new TaskAttemptContextImpl(conf,
        new TaskAttemptID("test", 1, TaskType.REDUCE, 0, 0));
  }

  private RecordWriter<K, V> open() throws IOException, InterruptedException {
    return createOutputFormat().getRecordWriter(context);
  }

  /**
   * The normal path: opening the record writer opens the expected number of
   * files, and closing it leaves none of them open.
   */
  @Test
  void testCloseReleasesAllWriters() throws Exception {
    RecordWriter<K, V> writer = open();
    assertEquals(expectedOpenFiles(), TrackingFileSystem.openFiles().size());
    writer.close(context);
    assertEquals(Set.of(), TrackingFileSystem.openFiles());
  }

  /**
   * If a writer cannot be created, the writers opened before it are closed and
   * the error reaches the caller. Hadoop never calls close() on a record writer
   * which was not returned.
   *
   * @param file
   *          the file which fails to be created
   */
  @ParameterizedTest
  @MethodSource("failOnCreate")
  void testNothingLeftOpenIfOpeningFails(String file) {
    TrackingFileSystem.failOnCreate(file);
    IOException e = assertThrows(IOException.class, this::open);
    assertTrue(e.getMessage().contains("Simulated"));
    assertEquals(Set.of(), TrackingFileSystem.openFiles());
  }

  /**
   * If closing one writer fails, the other writers are still closed. The error
   * is thrown rather than only logged, so that a task with possibly truncated
   * output fails.
   *
   * @param file
   *          the file which fails on close
   */
  @ParameterizedTest
  @MethodSource("failOnClose")
  void testCloseFailureIsThrownAndOtherWritersAreClosed(String file)
      throws Exception {
    RecordWriter<K, V> writer = open();
    TrackingFileSystem.failOnClose(file);
    IOException e = assertThrows(IOException.class,
        () -> writer.close(context));
    assertTrue(e.getMessage().contains("Simulated"));
    assertEquals(Set.of(), TrackingFileSystem.openFiles());
  }
}
