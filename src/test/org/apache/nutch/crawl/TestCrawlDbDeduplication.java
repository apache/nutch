/**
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

import org.apache.hadoop.io.Text;
import org.apache.hadoop.util.ToolRunner;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;


public class TestCrawlDbDeduplication extends TestCrawlDbReader {

  @Test
  public void testDeduplication() throws Exception {
    String[] args = new String[3];
    args[0] = testCrawlDb.toString();
    args[1] = "-compareOrder";
    args[2] = "fetchTime,urlLength,score";
    int result = ToolRunner.run(conf, new DeduplicationJob(), args);
    assertEquals(0, result, "DeduplicationJob did not succeed");
    String url1 = "http://nutch.apache.org/";
    String url2 = "https://nutch.apache.org/";
    // url1 has been fetched earlier, so it should "survive" as "db_fetched":
    checkStatus(url1, CrawlDatum.STATUS_DB_FETCHED);
    checkStatus(url2, CrawlDatum.STATUS_DB_DUPLICATE);
  }

  @Test
  public void testDeduplicationHttpsOverHttp() throws Exception {
    String[] args = new String[3];
    args[0] = testCrawlDb.toString();
    args[1] = "-compareOrder";
    args[2] = "httpsOverHttp,fetchTime,urlLength,score";
    int result = ToolRunner.run(conf, new DeduplicationJob(), args);
    assertEquals(0, result, "DeduplicationJob did not succeed");
    String url1 = "http://nutch.apache.org/";
    String url2 = "https://nutch.apache.org/";
    // url2 is https://, so it should "survive" as "db_fetched":
    checkStatus(url1, CrawlDatum.STATUS_DB_DUPLICATE);
    checkStatus(url2, CrawlDatum.STATUS_DB_FETCHED);
  }

  static class TestDedupReducer extends DeduplicationJob.DedupReducer<Text> {

    void setCompareOrder(String compareOrder) {
      this.compareOrder = compareOrder.split(",");
    }

    String getDuplicate(String one, String two) {
      CrawlDatum d1 = new CrawlDatum();
      d1.getMetaData().put(DeduplicationJob.urlKey, new Text(one));
      CrawlDatum d2 = new CrawlDatum();
      d2.getMetaData().put(DeduplicationJob.urlKey, new Text(two));
      CrawlDatum dup = getDuplicate(d1, d2);
      if (dup == null) {
        return null;
      }
      return dup.getMetaData().get(DeduplicationJob.urlKey).toString();
    }
  }

  public String getDuplicateURL(String compareOrder, String url1, String url2) {
    TestDedupReducer dedup = new TestDedupReducer();
    dedup.setCompareOrder(compareOrder);
    return dedup.getDuplicate(url1, url2);
  }

  @Test
  public void testCompareURLs() {
    // test same protocol, same length: no decision possible
    String url0 = "https://example.com/";
    assertNull(getDuplicateURL("httpsOverHttp,urlLength", url0, url0));
    String url1 = "http://nutch.apache.org/";
    String url2 = "https://nutch.apache.org/";
    // test httpsOverHttp
    assertEquals(url1, getDuplicateURL("httpsOverHttp", url1, url2));
    // test urlLength
    assertEquals(url2, getDuplicateURL("urlLength", url1, url2));
    // test urlLength with percent-encoded URLs
    // "b%C3%BCcher" (unescaped "bücher") is shorter than "buecher"
    String url3 = "https://example.com/b%C3%BCcher";
    String url4 = "https://example.com/buecher";
    assertEquals(url4, getDuplicateURL("urlLength", url3, url4));
    // test NUTCH-2935: should not throw error on invalid percent-encoding
    String url5 = "https://example.com/%YR";
    String url6 = "https://example.com/%YR%YR";
    assertEquals(url6, getDuplicateURL("urlLength", url5, url6));
  }

}
