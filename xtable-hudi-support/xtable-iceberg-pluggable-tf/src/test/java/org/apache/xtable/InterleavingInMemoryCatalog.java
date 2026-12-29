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

import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;

/**
 * An in-memory catalog whose next commit of a table first runs a hook registered for the table. A
 * commit the hook lands makes the one that follows it stale, so Iceberg's transaction refreshes,
 * re-applies its updates with their validations and commits again: the hook lands a concurrent
 * commit inside the retry window of a writer that staged against the earlier state. Each loaded
 * instance is remembered, so a test reaches the catalog the format publishes to.
 */
public class InterleavingInMemoryCatalog extends InMemoryCatalog {
  static final Map<String, InterleavingInMemoryCatalog> LOADED = new ConcurrentHashMap<>();

  /** Keyed by the table name. */
  static final Map<String, Runnable> BEFORE_NEXT_COMMIT = new ConcurrentHashMap<>();

  /** Runs after the table's next commit landed, keyed by the table name; it may throw. */
  static final Map<String, Runnable> AFTER_NEXT_COMMIT = new ConcurrentHashMap<>();

  @Override
  public void initialize(String name, Map<String, String> properties) {
    super.initialize(name, properties);
    LOADED.put(name, this);
  }

  @Override
  protected TableOperations newTableOps(TableIdentifier tableIdentifier) {
    TableOperations delegate = super.newTableOps(tableIdentifier);
    return new TableOperations() {
      @Override
      public TableMetadata current() {
        return delegate.current();
      }

      @Override
      public TableMetadata refresh() {
        return delegate.refresh();
      }

      @Override
      public void commit(TableMetadata base, TableMetadata metadata) {
        Runnable hook = BEFORE_NEXT_COMMIT.remove(tableIdentifier.name());
        if (hook != null) {
          hook.run();
        }
        delegate.commit(base, metadata);
        Runnable after = AFTER_NEXT_COMMIT.remove(tableIdentifier.name());
        if (after != null) {
          after.run();
        }
      }

      @Override
      public FileIO io() {
        return delegate.io();
      }

      @Override
      public EncryptionManager encryption() {
        return delegate.encryption();
      }

      @Override
      public String metadataFileLocation(String fileName) {
        return delegate.metadataFileLocation(fileName);
      }

      @Override
      public LocationProvider locationProvider() {
        return delegate.locationProvider();
      }

      @Override
      public TableOperations temp(TableMetadata uncommittedMetadata) {
        return delegate.temp(uncommittedMetadata);
      }

      @Override
      public long newSnapshotId() {
        return delegate.newSnapshotId();
      }

      @Override
      public boolean requireStrictCleanup() {
        return delegate.requireStrictCleanup();
      }
    };
  }
}
