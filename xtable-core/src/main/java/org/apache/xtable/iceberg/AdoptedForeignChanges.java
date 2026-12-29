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

import java.util.Collection;
import java.util.Set;

import lombok.Builder;
import lombok.Value;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;

/**
 * The changes of other Iceberg writers that a source commit adopts: their rows and deletes are in
 * the files the commit adds, so the commit removes their data and delete files from the table.
 */
@Value
@Builder
public class AdoptedForeignChanges {
  /** The snapshots of other writers the commit adopts, see {@link ConcurrentForeignCommits}. */
  Set<Long> snapshotIds;

  /**
   * Paths of the data files of other writers whose rows the commit holds. The commit conflicts with
   * another writer that removed or deleted rows of one since it was read.
   */
  Set<String> readDataFiles;

  /** Data files of other writers that the commit removes from the table. */
  Collection<DataFile> liveDataFiles;

  /** Delete files of other writers that the commit removes from the table. */
  Collection<DeleteFile> liveDeleteFiles;

  /**
   * Paths of source data files that the other writers already removed, which the commit neither
   * removes again nor gives deletion vectors.
   */
  Set<String> sourceFilesRemoved;
}
