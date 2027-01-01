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

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Unit tests for {@link SegmentNameUtil}. */
public class TestSegmentNameUtil {

  /**
   * Test that concurrent callers never get the same segment name.
   *
   * @throws Exception
   */
  @Test
  @Timeout(30)
  public void testGenerateSegmentNameConcurrently() throws Exception {
    final int numThreads = 4;
    ExecutorService executor = Executors.newFixedThreadPool(numThreads);
    try {
      CountDownLatch start = new CountDownLatch(1);
      List<Future<String>> futures = new ArrayList<>();
      for (int i = 0; i < numThreads; i++) {
        futures.add(executor.submit(() -> {
          start.await();
          return SegmentNameUtil.generateSegmentName();
        }));
      }
      start.countDown();

      Set<String> names = new HashSet<>();
      for (Future<String> future : futures) {
        String name = future.get();
        assertTrue(name.matches("\\d{14}"), "Unexpected segment name: " + name);
        names.add(name);
      }
      assertEquals(numThreads, names.size(), "Segment names should be unique");
    } finally {
      executor.shutdownNow();
    }
  }

  /**
   * Test that an interrupted caller gets a segment name and keeps its interrupt
   * status.
   */
  @Test
  @Timeout(30)
  public void testGenerateSegmentNameInterrupted() {
    Thread.currentThread().interrupt();
    try {
      String name = SegmentNameUtil.generateSegmentName();

      assertTrue(name.matches("\\d{14}"), "Unexpected segment name: " + name);
      assertTrue(Thread.currentThread().isInterrupted(),
          "Interrupt status should be preserved");
    } finally {
      // clear the flag so that it does not leak into other code
      Thread.interrupted();
    }
  }
}
