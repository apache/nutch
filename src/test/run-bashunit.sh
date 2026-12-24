#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Runs the shell tests in src/test/bin with the bashunit release pinned in
# default.properties, downloading it to build/ first if needed.

set -euo pipefail
cd "$(dirname "$0")/../.."

## @description Prints the value of a property in default.properties.
## @audience private
## @stability stable
## @param name, with dots escaped for sed
property() {
  sed -n "s/^$1=//p" default.properties
}

version=$(property 'bashunit\.version')
expected=$(property 'bashunit\.sha256')
bashunit="build/bashunit-$version"

if [ ! -f "$bashunit" ]; then
  mkdir -p build
  curl -fsSL --retry 3 -o "$bashunit" \
    "https://github.com/TypedDevs/bashunit/releases/download/$version/bashunit"
fi

if command -v sha256sum >/dev/null; then
  actual=$(sha256sum "$bashunit")
else
  actual=$(shasum -a 256 "$bashunit")
fi
actual=${actual%% *}
if [ "$actual" != "$expected" ]; then
  # Drop a bad download so the next run fetches it again.
  rm -f "$bashunit"
  echo "bashunit $version checksum mismatch: expected $expected, got $actual" >&2
  exit 1
fi

chmod +x "$bashunit"
exec "$bashunit" src/test/bin
