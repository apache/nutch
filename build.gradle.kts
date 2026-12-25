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

// Gradle build for Apache Nutch, alongside the Ant build (build.xml).
// Run "./gradlew tasks" for the available tasks.

plugins {
    id("nutch.root")
}

// Core dependencies, the counterpart of ivy/ivy.xml. isTransitive = false is
// Ivy's conf="*->master".
dependencies {
    api(libs.log4j.api) { isTransitive = false }
    api(libs.log4j.core) { isTransitive = false }
    api(libs.log4j.slf4j2.impl) { isTransitive = false }
    api(libs.slf4j.api) { isTransitive = false }

    api(libs.commons.lang3)
    api(libs.commons.text)
    api(libs.commons.collections4) { isTransitive = false }
    api(libs.httpclient) { isTransitive = false }
    // commons-httpclient is still required
    api(libs.commons.httpclient)
    api(libs.commons.codec)

    api(libs.commons.io)
    api(libs.commons.compress)
    api(libs.commons.jexl3)
    api(libs.t.digest)

    // Strictly 1.9.0: ivy/ivy.xml forces it over newer transitive versions.
    api(libs.commons.cli)

    listOf(
        libs.hadoop.common,
        libs.hadoop.hdfs,
        libs.hadoop.mapreduce.client.core,
        libs.hadoop.mapreduce.client.jobclient,
    ).forEach { hadoop ->
        api(hadoop) {
            exclude(group = "ch.qos.reload4j")
            exclude(group = "org.slf4j")
        }
    }

    api(libs.tika.core)
    api(libs.xerces)
    api(libs.icu4j)
    api(libs.guava)
    api(libs.crawler.commons)
    api(libs.gson)
    api(libs.warc.hadoop) {
        exclude(module = "hadoop-client")
    }

    api(libs.jackson.databind)
    api(libs.jackson.annotations)
    api(libs.jackson.dataformat.cbor)

    // WARC support
    api(libs.webarchive.commons) {
        exclude(module = "hadoop-core")
        exclude(group = "com.google.guava")
        exclude(group = "junit")
        // Incompatible license, see https://www.apache.org/legal/resolved.html#category-x
        exclude(group = "org.json")
        // Without these two, "bin/nutch commoncrawldump -warc" cannot write WARC
        // files. Remove the exclusions and rebuild to enable it.
        exclude(group = "it.unimi.dsi", module = "dsiutils") // LGPL 2.1
        exclude(group = "org.gnu.inet", module = "libidn") // LGPL 2.1
    }

    api(libs.jspecify)

    // Needed for the Elasticsearch JEST client
    api(libs.httpcore.nio)
    api(libs.httpcore)

    api(libs.asciitable)

    // Shared with the plugin tests.
    testFixturesApi(libs.hamcrest)
    testFixturesApi(libs.junit.jupiter.api)
    testFixturesApi(libs.junit.jupiter.params)
    testFixturesApi(libs.testcontainers)
    testFixturesApi(libs.testcontainers.junit.jupiter)
    testFixturesRuntimeOnly(libs.junit.jupiter.engine)
    testFixturesRuntimeOnly(libs.junit.platform.launcher)

    testImplementation(libs.mockito.core)
    testImplementation(libs.mockito.junit.jupiter)
    testImplementation(libs.wiremock)
    testImplementation(libs.mockftpserver)
    testImplementation(libs.mockserver.netty)
    testImplementation(libs.mockserver.client)
    testImplementation(libs.littleproxy)
}

// Managed by Hadoop's POM, which Ivy applies over newer transitive versions. Not a
// strict constraint, because that would also apply to parse-tika, which needs 2.x.
configurations.runtimeClasspath {
    resolutionStrategy.force("jakarta.activation:jakarta.activation-api:1.2.1")
}
java.consistentResolution { useRuntimeClasspathVersions() }
