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
 
package org.apache.xtable.timeline;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import lombok.extern.log4j.Log4j2;

import org.apache.hadoop.conf.Configuration;

import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieInstant;

import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;

import org.apache.xtable.IcebergFormatConfig;
import org.apache.xtable.iceberg.IcebergConversionTarget;
import org.apache.xtable.iceberg.IcebergTableManager;
import org.apache.xtable.model.InternalTable;

/**
 * Expires the Iceberg snapshots whose instants Hudi has archived. Snapshots are expired only from
 * the oldest end of the current snapshot's ancestry: removing one from the middle would cut the
 * parent chain and hide every older snapshot from the reconstructed timeline.
 */
@Log4j2
public class IcebergTimelineArchiver {
  private final HoodieTableMetaClient metaClient;
  private final IcebergConversionTarget target;
  private final IcebergTableManager tableManager;

  public IcebergTimelineArchiver(HoodieTableMetaClient metaClient, IcebergConversionTarget target) {
    this.metaClient = metaClient;
    this.target = target;
    this.tableManager =
        IcebergTableManager.of((Configuration) metaClient.getStorageConf().unwrap());
  }

  public void archiveInstants(InternalTable internalTable, List<HoodieInstant> archivedInstants) {
    IcebergFormatConfig formatConfig = IcebergFormatConfig.of(metaClient);
    if (!formatConfig.tableExists(tableManager, metaClient)) {
      return;
    }
    Table table = formatConfig.getTable(tableManager, metaClient);
    Set<String> archivedInstantKeys =
        archivedInstants.stream()
            .map(IcebergActiveTimeline::instantKey)
            .collect(Collectors.toSet());
    Set<String> activeInstantKeys =
        metaClient
            .reloadActiveTimeline()
            .getInstantsAsStream()
            .map(IcebergActiveTimeline::instantKey)
            .collect(Collectors.toSet());
    // A tagged snapshot, such as a savepoint's, is kept, and so is everything newer.
    Set<Long> tagged =
        table.refs().values().stream()
            .filter(SnapshotRef::isTag)
            .map(SnapshotRef::snapshotId)
            .collect(Collectors.toSet());
    List<Long> expireSnapshots = new ArrayList<>();
    // A snapshot another Iceberg writer committed records no instant. It is expired only together
    // with a newer snapshot whose instant Hudi archived, so it never ends the retained ancestry.
    List<Long> foreignSnapshots = new ArrayList<>();
    List<Snapshot> ancestors = IcebergSnapshotInstants.ancestorsOldestFirst(table);
    // A foreign snapshot that changes data or delete files and is not adopted yet is either adopted
    // from its own manifests or undone by rolling the table back to its parent, so neither it nor
    // its parent is expired; see IcebergForeignSnapshots.
    int notAdopted = IcebergForeignSnapshots.state(table, ancestors).indexOfFirstNotAdopted();
    if (notAdopted >= 0) {
      ancestors = ancestors.subList(0, Math.max(0, notAdopted - 1));
    }
    for (Snapshot snapshot : ancestors) {
      if (tagged.contains(snapshot.snapshotId())) {
        break;
      }
      if (!IcebergSnapshotInstants.recordsInstant(snapshot)) {
        foreignSnapshots.add(snapshot.snapshotId());
        continue;
      }
      HoodieInstant hoodieInstant =
          IcebergSnapshotInstants.recordedInstant(snapshot, metaClient.getInstantGenerator());
      String instantKey = IcebergActiveTimeline.instantKey(hoodieInstant);
      // A snapshot whose instant is neither being archived nor already gone from the timeline (a
      // rolled-back commit, a deleted savepoint, or an instant archived behind a savepoint earlier)
      // has to stay, and so does everything newer. An active savepoint is such an instant, so it
      // keeps itself and everything after it without a special case.
      if (!archivedInstantKeys.contains(instantKey) && activeInstantKeys.contains(instantKey)) {
        break;
      }
      expireSnapshots.addAll(foreignSnapshots);
      foreignSnapshots.clear();
      expireSnapshots.add(snapshot.snapshotId());
    }
    target.beginSync(internalTable);
    target.expireSnapshotIds(expireSnapshots);
  }
}
