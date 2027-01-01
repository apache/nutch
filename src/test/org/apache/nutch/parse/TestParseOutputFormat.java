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
package org.apache.nutch.parse;

import java.util.stream.Stream;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.OutputFormat;
import org.apache.nutch.util.OutputFormatTestBase;

/**
 * Tests that {@link ParseOutputFormat} does not leak its writers.
 * <p>
 * The record writer writes {@code parse_text}, {@code parse_data} and
 * {@code crawl_parse}. The first two are Hadoop MapFiles, each made of a
 * {@code data} and an {@code index} file.
 */
public class TestParseOutputFormat extends OutputFormatTestBase<Text, Parse> {

  @Override
  protected OutputFormat<Text, Parse> createOutputFormat() {
    return new ParseOutputFormat();
  }

  @Override
  protected void configure(Configuration conf) {
    conf.setBoolean("parse.filter.urls", false);
    conf.setBoolean("parse.normalize.urls", false);
  }

  /** Data and index of parse_text and parse_data, plus crawl_parse. */
  @Override
  protected int expectedOpenFiles() {
    return 5;
  }

  /** parse_data, opened after parse_text, and crawl_parse, opened last. */
  @Override
  protected Stream<String> failOnCreate() {
    return Stream.of("parse_data/part-r-00000/data",
        "crawl_parse/part-r-00000");
  }

  /**
   * The writer closed first (parse_text), second (parse_data) and last
   * (crawl_parse).
   */
  @Override
  protected Stream<String> failOnClose() {
    return Stream.of("parse_text/part-r-00000/index",
        "parse_data/part-r-00000/index", "crawl_parse/part-r-00000");
  }
}
