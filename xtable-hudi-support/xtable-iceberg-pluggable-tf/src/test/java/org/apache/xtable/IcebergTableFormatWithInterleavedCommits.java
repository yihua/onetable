/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
 
package org.apache.xtable;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.view.FileSystemViewManager;

/**
 * The Iceberg table format with a hook per table that runs once, as the table's next commit is
 * published: after Hudi completed the instant and before the format stages its Iceberg commit. A
 * test uses it to land a commit of another Iceberg writer in that window.
 */
public class IcebergTableFormatWithInterleavedCommits extends IcebergTableFormat {
  static final String NAME = "ICEBERG_WITH_INTERLEAVED_COMMITS";

  /** Keyed by the table's base path, as the meta client spells it. */
  static final Map<String, Runnable> BEFORE_NEXT_PUBLISH = new ConcurrentHashMap<>();

  @Override
  public String getName() {
    return NAME;
  }

  @Override
  public void commit(
      HoodieCommitMetadata commitMetadata,
      HoodieInstant completedInstant,
      HoodieEngineContext engineContext,
      HoodieTableMetaClient metaClient,
      FileSystemViewManager viewManager) {
    Runnable hook = BEFORE_NEXT_PUBLISH.remove(metaClient.getBasePath().toString());
    if (hook != null) {
      hook.run();
    }
    super.commit(commitMetadata, completedInstant, engineContext, metaClient, viewManager);
  }
}
