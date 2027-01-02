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

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;

import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Test;

class TestNutchJob {

  /** The user needs to know what failed, and which files to look at. */
  @Test
  void testCreateInstallException() {
    IOException cause = new IOException("Test: cannot rename");
    IOException e = NutchJob.createInstallException("LinkDb",
        new Path("db/new"), new Path("db"), new Path("db/.locked"), cause);
    String message = e.getMessage();
    assertTrue(message.startsWith("Failed to install the new LinkDb db/new in"
        + " db. The LinkDb may be incomplete or damaged!"), message);
    assertTrue(message.contains(" the lock file db/.locked still exists"),
        message);
    assertSame(cause, e.getCause());
  }
}
