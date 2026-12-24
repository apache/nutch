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

plugins {
    id("nutch.plugin")
}

// Ivy excludes the guava artifact but keeps its transitive JARs (failureaccess,
// listenablefuture, jspecify, error_prone_annotations, j2objc-annotations).
tasks.named<Sync>("deployPlugin") {
    exclude("guava-*.jar")
}

dependencies {
    api(libs.tika.langdetect.optimaize) {
        exclude(group = "org.apache.tika", module = "tika-core")
        exclude(group = "org.slf4j", module = "slf4j-api")
    }
    constraints {
        // Managed by tika-parent; Ivy applies them over language-detector:0.6's
        // guava:18.0 and guava's error_prone_annotations:2.47.0.
        api(libs.guava.asProvider())
        api("com.google.errorprone:error_prone_annotations:2.49.0")
    }
}
