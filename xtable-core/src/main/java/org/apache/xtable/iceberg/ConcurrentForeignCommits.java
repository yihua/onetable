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
 
package org.apache.xtable.iceberg;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.FileIO;

import org.apache.xtable.model.metadata.TableSyncMetadata;

/**
 * Checks a commit against the snapshots that writers other than XTable committed since the source
 * state the commit was computed from. Such a snapshot carries no XTable metadata. The commit
 * conflicts with one that removed a data file the commit removes or gives a deletion vector, or
 * that added deletes to such a file, since the commit would bring those rows back or lose the
 * deletes. An equality delete conflicts with any commit, as the rows it deletes may be rewritten
 * into, or updated in, the data files the commit adds, which it no longer applies to. Appends by
 * other writers do not conflict.
 *
 * <p>Iceberg's own validations of the commit cover the snapshots committed after the state the
 * commit is staged against, while its transaction retries; this covers the ones before.
 */
final class ConcurrentForeignCommits {
  private ConcurrentForeignCommits() {}

  /**
   * @param staged the table state the commit is staged against
   * @param baseSnapshotId the snapshot the source state of the commit was computed from, which has
   *     to be the staged snapshot or one of its ancestors
   * @param touched the paths of the data files the commit removes or gives deletion vectors, as the
   *     table records them
   * @throws ValidationException when a snapshot of another writer conflicts with the commit
   * @throws IllegalStateException when the base snapshot is not in the staged snapshot's ancestry,
   *     as after a rollback of the table or an expiry of the base snapshot
   */
  static void validate(TableMetadata staged, FileIO io, long baseSnapshotId, Set<String> touched) {
    for (Snapshot snapshot : foreignSnapshotsSince(staged, baseSnapshotId)) {
      for (DataFile removed : snapshot.removedDataFiles(io)) {
        if (touched.contains(removed.location())) {
          throw conflict(snapshot, "removes data file " + removed.location());
        }
      }
      for (DeleteFile added : snapshot.addedDeleteFiles(io)) {
        if (added.content() == FileContent.EQUALITY_DELETES) {
          throw conflict(snapshot, "adds equality delete file " + added.location());
        } else if (added.referencedDataFile() == null) {
          if (!touched.isEmpty()) {
            throw conflict(
                snapshot,
                "adds position delete file "
                    + added.location()
                    + ", which may delete rows of any data file");
          }
        } else if (touched.contains(added.referencedDataFile())) {
          throw conflict(snapshot, "adds deletes to data file " + added.referencedDataFile());
        }
      }
    }
  }

  /** The snapshots after the base snapshot up to the staged one that XTable did not write. */
  private static List<Snapshot> foreignSnapshotsSince(TableMetadata staged, long baseSnapshotId) {
    Snapshot current = staged.currentSnapshot();
    List<Snapshot> foreign = new ArrayList<>();
    while (current != null && current.snapshotId() != baseSnapshotId) {
      if (!TableSyncMetadata.fromJson(current.summary().get(TableSyncMetadata.XTABLE_METADATA))
          .isPresent()) {
        foreign.add(current);
      }
      current = current.parentId() == null ? null : staged.snapshot(current.parentId());
    }
    if (current == null && staged.snapshot(baseSnapshotId) == null) {
      // Expired, as Hudi's archiver does while a long write runs; the commits since cannot be
      // checked, so the commit fails as a conflict and its retry starts from the current state.
      throw new ValidationException(
          "Cannot check commits of other writers since snapshot %d of table %s, which has been"
              + " expired",
          baseSnapshotId, staged.location());
    }
    if (current == null) {
      throw new IllegalStateException(
          String.format(
              "Cannot determine the history of table %s since snapshot %d, which the commit was"
                  + " computed from: it is no longer an ancestor of the current snapshot %s, as"
                  + " after a rollback or an expiry of the table's snapshots",
              staged.location(),
              baseSnapshotId,
              staged.currentSnapshot() == null
                  ? "(none)"
                  : String.valueOf(staged.currentSnapshot().snapshotId())));
    }
    Collections.reverse(foreign);
    return foreign;
  }

  private static ValidationException conflict(Snapshot snapshot, String change) {
    return new ValidationException(
        "Found a conflicting commit of another writer: snapshot %d (operation %s) %s, which this"
            + " commit removes or deletes rows from",
        snapshot.snapshotId(), snapshot.operation(), change);
  }
}
