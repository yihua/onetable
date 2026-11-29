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
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.FileIO;

import org.apache.xtable.model.metadata.TableSyncMetadata;

/**
 * Checks a commit against the snapshots of other writers, which carry no XTable metadata, that no
 * XTable commit has adopted yet. The commit was computed without their changes, so it conflicts
 * with one that removed a data file the commit removes or gives a deletion vector, or that added
 * deletes to such a file: the commit would bring those rows back or lose the deletes. An equality
 * delete conflicts with any commit that touches a file, as the rows it deletes may be in the files
 * the commit rewrites. Appends of other writers do not conflict.
 *
 * <p>This covers the snapshots up to the one the commit is staged against. Iceberg's own
 * validations cover the ones committed while the transaction retries.
 */
public final class ConcurrentForeignCommits {
  /**
   * Snapshot summary property of an XTable commit that adopts the changes of other writers: the ids
   * of the snapshots it adopted, separated by commas.
   */
  public static final String ADOPTED_SNAPSHOTS = "xtable.adopted-snapshots";

  private ConcurrentForeignCommits() {}

  /** The ids of the snapshots of other writers that the given snapshot adopted. */
  public static Set<Long> adoptedSnapshotIds(Snapshot snapshot) {
    String value = snapshot.summary().get(ADOPTED_SNAPSHOTS);
    Set<Long> ids = new HashSet<>();
    if (value != null) {
      for (String id : value.split(",")) {
        if (!id.trim().isEmpty()) {
          ids.add(Long.parseLong(id.trim()));
        }
      }
    }
    return ids;
  }

  /**
   * @param staged the table state the commit is staged against
   * @param adoptedByCommit the snapshots of other writers the commit itself adopts
   * @param touched the paths of the data files the commit removes or gives deletion vectors, and of
   *     the data files of other writers whose rows it adopts, as the table records them
   * @throws ValidationException when a snapshot of another writer conflicts with the commit
   */
  static void validate(
      TableMetadata staged, FileIO io, Set<Long> adoptedByCommit, Set<String> touched) {
    if (touched.isEmpty()) {
      return;
    }
    for (Snapshot snapshot : notAdopted(staged, adoptedByCommit)) {
      if (!mayConflict(snapshot, io)) {
        continue;
      }
      for (DataFile removed : snapshot.removedDataFiles(io)) {
        if (touched.contains(removed.location())) {
          throw conflict(snapshot, "removes data file " + removed.location());
        }
      }
      for (DeleteFile added : snapshot.addedDeleteFiles(io)) {
        if (added.content() == FileContent.EQUALITY_DELETES) {
          throw conflict(snapshot, "adds equality delete file " + added.location());
        } else if (added.referencedDataFile() == null) {
          throw conflict(
              snapshot,
              "adds position delete file "
                  + added.location()
                  + ", which may delete rows of any data file");
        } else if (touched.contains(added.referencedDataFile())) {
          throw conflict(snapshot, "adds deletes to data file " + added.referencedDataFile());
        }
      }
    }
  }

  /** The snapshots of the staged ancestry that XTable did not write and did not adopt. */
  private static List<Snapshot> notAdopted(TableMetadata staged, Set<Long> adoptedByCommit) {
    Set<Long> adopted = new HashSet<>(adoptedByCommit);
    List<Snapshot> foreign = new ArrayList<>();
    Snapshot current = staged.currentSnapshot();
    while (current != null) {
      if (TableSyncMetadata.fromJson(current.summary().get(TableSyncMetadata.XTABLE_METADATA))
          .isPresent()) {
        adopted.addAll(adoptedSnapshotIds(current));
      } else {
        foreign.add(current);
      }
      current = current.parentId() == null ? null : staged.snapshot(current.parentId());
    }
    foreign.removeIf(snapshot -> adopted.contains(snapshot.snapshotId()));
    Collections.reverse(foreign);
    return foreign;
  }

  /**
   * Whether the snapshot removes data files or adds delete files, read from the counts in its
   * manifest list, so that a snapshot that changes no data reads no manifest.
   */
  private static boolean mayConflict(Snapshot snapshot, FileIO io) {
    for (ManifestFile manifest : snapshot.allManifests(io)) {
      if (manifest.snapshotId() == null || manifest.snapshotId() != snapshot.snapshotId()) {
        continue;
      }
      if (manifest.content() == ManifestContent.DATA
          ? !Objects.equals(manifest.deletedFilesCount(), 0)
          : !Objects.equals(manifest.addedFilesCount(), 0)) {
        return true;
      }
    }
    return false;
  }

  private static ValidationException conflict(Snapshot snapshot, String change) {
    return new ValidationException(
        "Found a conflicting commit of another writer: snapshot %d (operation %s) %s, which this"
            + " commit removes or deletes rows from",
        snapshot.snapshotId(), snapshot.operation(), change);
  }
}
