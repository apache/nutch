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

// Source releases do not contain gradle/wrapper/gradle-wrapper.jar, because ASF
// source releases should not contain binaries. When building from a source
// release, generate it once with an installed Gradle (9.x):
//
//     gradle wrapper
//
// after which ./gradlew can be used as usual.

pluginManagement {
    includeBuild("build-logic")
}

dependencyResolutionManagement {
    repositories {
        // Read POMs only, as Ivy does, so that both builds resolve the same graph.
        mavenCentral {
            metadataSources {
                mavenPom()
                artifact()
                ignoreGradleMetadataRedirection()
            }
        }
        maven {
            name = "apacheSnapshots"
            url = uri("https://repository.apache.org/content/repositories/snapshots/")
            mavenContent { snapshotsOnly() }
        }
    }
}

rootProject.name = "nutch"

// Every directory under src/plugin with a plugin.xml is a Nutch plugin.
include(":plugin")
project(":plugin").projectDir = file("src/plugin")
file("src/plugin").listFiles()!!
    .filter { it.resolve("plugin.xml").isFile }
    .sortedBy { it.name }
    .forEach { include(":plugin:${it.name}") }

// A plugin needs a build script only for dependencies or special settings.
gradle.beforeProject {
    if (path.startsWith(":plugin:") && !buildFile.exists()) {
        pluginManager.apply("nutch.plugin")
    }
}
