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

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Utility to generate the names of segments. All tools which create segments
 * should use it, so that names are unique across tools running in the same JVM.
 */
public final class SegmentNameUtil {

  private static final DateTimeFormatter SEGMENT_NAME_FORMAT = DateTimeFormatter
      .ofPattern("yyyyMMddHHmmss", Locale.ROOT);

  /** Last epoch second reserved for a segment name in this JVM. */
  private static final AtomicLong LAST_SEGMENT_SECOND = new AtomicLong();

  private SegmentNameUtil() {
  }

  /**
   * Generates a segment name from the local time, with second resolution, in the
   * format <code>yyyyMMddHHmmss</code>. Each call reserves a second which no
   * other call in this JVM can obtain, and waits until that second begins. A
   * single call normally waits at most about one second, concurrent callers get
   * names one second apart. If the system clock is set back, calls wait until it
   * catches up with the last reserved second. No lock is held while waiting.
   *
   * <p>
   * If the calling thread is interrupted, the reserved name is returned without
   * further waiting and the thread's interrupt status is set.
   * </p>
   *
   * @return the generated segment name
   */
  public static String generateSegmentName() {
    long second = LAST_SEGMENT_SECOND.updateAndGet(
        last -> Math.max(last + 1, System.currentTimeMillis() / 1000 + 1));
    try {
      long delay = second * 1000 - System.currentTimeMillis();
      while (delay > 0) {
        Thread.sleep(delay);
        delay = second * 1000 - System.currentTimeMillis();
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    return SEGMENT_NAME_FORMAT
        .format(Instant.ofEpochSecond(second).atZone(ZoneId.systemDefault()));
  }
}
