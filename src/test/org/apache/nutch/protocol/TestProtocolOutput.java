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
package org.apache.nutch.protocol;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.apache.hadoop.conf.Configuration;
import org.apache.nutch.metadata.Metadata;
import org.apache.nutch.net.protocols.HttpDateFormat;
import org.apache.nutch.net.protocols.ProtocolHeaders;
import org.apache.nutch.util.NutchConfiguration;
import org.junit.jupiter.api.Test;

public class TestProtocolOutput {

  private static final String DATE = "Thu, 01 Jan 2015 00:00:00 GMT";

  private ProtocolOutput output(Metadata md, ProtocolHeaders headers) {
    Configuration conf = NutchConfiguration.create();
    Content content = new Content("http://example.com/", "http://example.com/",
        new byte[0], "text/html", md, conf);
    return new ProtocolOutput(content, headers);
  }

  @Test
  public void testLastModifiedFromPrefixedHeader() throws Exception {
    ProtocolHeaders headers = new ProtocolHeaders(null);
    Metadata md = new Metadata();
    headers.set(md, "Last-Modified", DATE);
    assertEquals(HttpDateFormat.toLong(DATE),
        output(md, headers).getStatus().getLastModified());
    // the shared status singleton must not be mutated
    assertEquals(0, ProtocolStatus.STATUS_SUCCESS.getLastModified());
  }

  @Test
  public void testUnprefixedLastModifiedIsIgnored() {
    Metadata md = new Metadata();
    md.set("Last-Modified", DATE);
    assertEquals(0,
        output(md, new ProtocolHeaders(null)).getStatus().getLastModified());
  }
}
