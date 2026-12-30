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
package org.apache.nutch.protocol.selenium;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

import org.apache.hadoop.conf.Configuration;
import org.apache.nutch.crawl.CrawlDatum;
import org.apache.nutch.protocol.AbstractProtocolPluginIT;
import org.apache.nutch.protocol.Protocol;
import org.apache.nutch.protocol.ProtocolOutput;
import org.apache.nutch.util.NutchConfiguration;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Integration tests for protocol-selenium using real nginx and Firefox
 * containers.
 *
 * <p>Note: protocol-selenium reads the HTTP status and headers over a raw
 * socket and then renders the page using a Selenium WebDriver. The tests use
 * the "remote" driver, so that no locally installed browser is required.
 * protocol-interactiveselenium is excluded from automated integration tests due
 * to its stateful handler requirements.
 */
@Testcontainers(disabledWithoutDocker = true)
public class SeleniumProtocolIT extends AbstractProtocolPluginIT {

  private static final int HTTP_PORT = 80;
  private static final int SELENIUM_PORT = 4444;

  /**
   * Also publishes the Selenium port, because the Firefox container shares the
   * network of this container.
   */
  @Container
  private static final GenericContainer<?> nginx =
      new GenericContainer<>("nginx:alpine")
          .withExposedPorts(HTTP_PORT, SELENIUM_PORT)
          .waitingFor(Wait.forHttp("/").forPort(HTTP_PORT));

  private static GenericContainer<?> firefox;

  private Http protocol;

  /**
   * protocol-selenium requests every page twice: directly from this JVM and
   * from the browser. The test URL must therefore work both on the host and
   * inside the Firefox container. To achieve this, Firefox shares the network
   * of the nginx container and nginx additionally listens on its mapped port.
   */
  @BeforeAll
  static void startFirefox() throws Exception {
    int mappedPort = nginx.getMappedPort(HTTP_PORT);
    ExecResult result = nginx.execInContainer("sh", "-c",
        "echo 'server { listen " + mappedPort
            + "; location / { root /usr/share/nginx/html; } }'"
            + " > /etc/nginx/conf.d/mapped-port.conf && nginx -s reload");
    assertEquals(0, result.getExitCode(), result.getStderr());

    firefox = new GenericContainer<>("selenium/standalone-firefox:4.27.0")
        .withNetworkMode("container:" + nginx.getContainerId())
        .withSharedMemorySize(2L * 1024 * 1024 * 1024)
        .waitingFor(Wait.forLogMessage(".*Started Selenium Standalone.*", 1)
            .withStartupTimeout(Duration.ofMinutes(2)));
    firefox.start();
  }

  @AfterAll
  static void stopFirefox() {
    if (firefox != null) {
      firefox.stop();
    }
  }

  @Override
  public void setUpProtocol() throws Exception {
    Configuration conf = NutchConfiguration.create();
    conf.set("plugin.includes",
        "protocol-selenium|lib-http|lib-selenium|nutch-extensionpoints");
    conf.set("http.agent.name", "Nutch-Test");
    conf.setInt("http.timeout", 10000);
    conf.setBoolean("store.http.headers", true);
    conf.set("selenium.driver", "remote");
    conf.set("selenium.grid.driver", "firefox");
    conf.set("selenium.hub.host", nginx.getHost());
    conf.set("selenium.hub.port",
        String.valueOf(nginx.getMappedPort(SELENIUM_PORT)));
    conf.setBoolean("selenium.enable.headless", true);
    protocol = new Http();
    protocol.setConf(conf);
  }

  @Override
  public void tearDownProtocol() {
    protocol = null;
  }

  @Override
  public Protocol getProtocol() {
    return protocol;
  }

  @Override
  public String getTestUrl() {
    return "http://" + nginx.getHost() + ":" + nginx.getMappedPort(HTTP_PORT)
        + "/";
  }

  @Test
  void testFetchReturnsContent() throws Exception {
    CrawlDatum datum = new CrawlDatum();
    ProtocolOutput output = protocol.getProtocolOutput(
        new org.apache.hadoop.io.Text(getTestUrl()), datum);
    assertNotNull(output.getContent(),
        "protocol-selenium must return non-null content for a live nginx page, "
            + "status: " + output.getStatus());
    String page = new String(output.getContent().getContent(),
        StandardCharsets.UTF_8);
    assertTrue(page.contains("Welcome to nginx!"),
        "Expected the nginx welcome page rendered by Firefox, got: " + page);
  }
}
