#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#

# ManagerStress
JAVA_OPTS='-Xmx1g -Xms1g' /home/dlmari2/workspace/accumulo-testing-dlmarion/bin/manager-stress/managerstress.sh \
  --namespace mgrstress_20261209_125947_24324 \
  --compactor-resource-group test \
  --duration 1h \
  --clients 2 \
  --tables 1 \
  --hdfs-dir hdfs://localhost:9000/testing \
  --create-weight 1 \
  --delete-weight 1 \
  --split-weight 1 \
  --merge-weight 1 \
  --availability-weight 1 \
  --compact-weight 1000 \
  --bulk-import-weight 1000 \
  --config-file /home/dlmari2/Software/accumulo-4.0.0-SNAPSHOT/conf/accumulo-client.properties &

# StressCompactor
JAVA_OPTS='-Xmx8g -Xms8g' /home/dlmari2/workspace/accumulo-testing-dlmarion/bin/manager-stress/stresscompactor.sh \
  --resource-group test \
  --duration 1h \
  --compactors-per-jvm 4 \
  --host ip-10-113-15-120.evoforge.org \
  --port-range 0 \
  --success-weight 1 \
  --failure-weight 1 \
  --cancellation-weight 1 \
  --config-file /home/dlmari2/Software/accumulo-4.0.0-SNAPSHOT/conf/accumulo-client.properties &

