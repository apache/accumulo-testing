/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.accumulo.testing.manager.stress.compactor;

import java.util.Set;

import org.apache.accumulo.core.Constants;
import org.apache.accumulo.core.conf.SiteConfiguration;
import org.apache.accumulo.core.data.ResourceGroupId;
import org.apache.accumulo.core.zookeeper.ZooCache;
import org.apache.accumulo.server.ServerContext;

public final class StressServerContext extends ServerContext {
  private static final Set<String> SCOPED_WATCH_PATHS = Set.of(Constants.ZMANAGER_ASSIGNMENTS);

  private volatile ZooCache scopedZooCache;

  public StressServerContext(SiteConfiguration siteConfig, ResourceGroupId rg) {
    super(siteConfig, rg);
  }

  @Override
  public ZooCache getZooCache() {
    ZooCache zc = scopedZooCache;
    if (zc == null) {
      synchronized (this) {
        zc = scopedZooCache;
        if (zc == null) {
          zc = new ZooCache(getZooSession(), SCOPED_WATCH_PATHS);
          scopedZooCache = zc;
        }
      }
    }
    return zc;
  }
}
