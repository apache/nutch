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
package org.apache.nutch.fetcher;

import java.util.stream.Stream;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.OutputFormat;
import org.apache.nutch.crawl.NutchWritable;
import org.apache.nutch.util.OutputFormatTestBase;

/**
 * Tests that {@link FetcherOutputFormat} does not leak its writers.
 * <p>
 * With storing of content and parsing both enabled, the record writer writes
 * {@code crawl_fetch} and {@code content}, and delegates {@code parse_text},
 * {@code parse_data} and {@code crawl_parse} to ParseOutputFormat.
 */
public class TestFetcherOutputFormat
    extends OutputFormatTestBase<Text, NutchWritable> {

  @Override
  protected OutputFormat<Text, NutchWritable> createOutputFormat() {
    return new FetcherOutputFormat();
  }

  @Override
  protected void configure(Configuration conf) {
    conf.setBoolean("fetcher.store.content", true);
    conf.setBoolean("fetcher.parse", true);
    conf.setBoolean("parse.filter.urls", false);
    conf.setBoolean("parse.normalize.urls", false);
  }

  /**
   * Data and index of crawl_fetch, content, parse_text and parse_data, plus
   * crawl_parse.
   */
  @Override
  protected int expectedOpenFiles() {
    return 9;
  }

  /**
   * content, opened after crawl_fetch; parse_text, the first parse output,
   * opened after both; and crawl_parse, opened last.
   */
  @Override
  protected Stream<String> failOnCreate() {
    return Stream.of("content/part-r-00000/data",
        "parse_text/part-r-00000/data", "crawl_parse/part-r-00000");
  }

  /**
   * crawl_fetch, content, and crawl_parse from the parse output, which is closed
   * before the other two.
   */
  @Override
  protected Stream<String> failOnClose() {
    return Stream.of("crawl_fetch/part-r-00000/index",
        "content/part-r-00000/index", "crawl_parse/part-r-00000");
  }
}
