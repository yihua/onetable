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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import lombok.extern.log4j.Log4j2;

import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.avro.AvroParquetReader;
import org.apache.parquet.avro.AvroReadSupport;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;

import org.apache.hudi.common.HoodieTableFormat;
import org.apache.hudi.common.config.HoodieConfig;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.HoodieAvroIndexedRecord;
import org.apache.hudi.common.model.HoodieEmptyRecord;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.util.HoodieStorageUtils;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.core.io.storage.HoodieAvroFileReader;
import org.apache.hudi.core.io.storage.HoodieIOFactory;
import org.apache.hudi.keygen.BaseKeyGenerator;
import org.apache.hudi.keygen.KeyGenerator;
import org.apache.hudi.keygen.constant.KeyGeneratorOptions;
import org.apache.hudi.keygen.factory.HoodieAvroKeyGeneratorFactory;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.util.ContentFileUtil;

import org.apache.xtable.exception.ReadException;
import org.apache.xtable.timeline.IcebergForeignSnapshots;
import org.apache.xtable.timeline.IcebergSnapshotInstants;

/**
 * The changes of foreign Iceberg snapshots, see {@link IcebergForeignSnapshots}, as the splits a
 * Hudi write client reads on its executors and upserts as one commit before a write: one split per
 * data file they appended that is still live, whose live rows are keyed by the table's key
 * generator, and one per Hudi base file their position deletes or deletion vectors delete rows of,
 * which reads the keys at those positions as deletes. A foreign update, written by Iceberg as a
 * delete of the old row and an append of the new one, becomes an upsert of the new row, as Hudi
 * lets a record with data win over a delete of the same key. On a table without a record key the
 * appended rows get keys of their own, made of the plan's snapshot, the split and the row position.
 * The commit is published to Iceberg as a rewrite that also removes the adopted data and delete
 * files, see {@link #liveForeignFiles}.
 */
@Log4j2
final class IcebergForeignAdoption implements HoodieTableFormat.ExternalChanges {
  /**
   * Extra metadata of the adoption commit: the adopted foreign snapshots, in the form of {@link
   * IcebergForeignSnapshots#ADOPTED_SNAPSHOTS}.
   */
  static final String ADOPTED_SNAPSHOTS = IcebergForeignSnapshots.ADOPTED_SNAPSHOTS;

  private final List<HoodieTableFormat.ExternalChangeSplit> splits;
  private final Map<String, String> extraMetadata;
  private final Map<String, String> baseState;

  private IcebergForeignAdoption(
      List<HoodieTableFormat.ExternalChangeSplit> splits,
      Map<String, String> extraMetadata,
      Map<String, String> baseState) {
    this.splits = splits;
    this.extraMetadata = extraMetadata;
    this.baseState = baseState;
  }

  @Override
  public Map<String, String> getBaseState() {
    return baseState;
  }

  @Override
  public List<HoodieTableFormat.ExternalChangeSplit> getSplits() {
    return splits;
  }

  @Override
  public Map<String, String> getExtraMetadata() {
    return extraMetadata;
  }

  @Override
  public Iterator<HoodieRecord> read(
      HoodieTableFormat.ExternalChangeSplit split, StorageConfiguration<?> storageConf) {
    return split instanceof AppendSplit
        ? ((AppendSplit) split).read(storageConf)
        : ((DeleteSplit) split).read(new Configuration(storageConf.unwrapAs(Configuration.class)));
  }

  /** The live rows of a data file another writer appended. */
  private static final class AppendSplit implements HoodieTableFormat.ExternalChangeSplit {
    private final String path;
    private final Set<Long> deletedPositions;
    private final String avroSchema;
    private final TypedProperties keyGeneratorProps;
    /** The key prefix of a table without a record key, null for one with a key. */
    private final String generatedKeyPrefix;

    AppendSplit(
        String path,
        Set<Long> deletedPositions,
        String avroSchema,
        TypedProperties keyGeneratorProps,
        String generatedKeyPrefix) {
      this.path = path;
      this.deletedPositions = deletedPositions;
      this.avroSchema = avroSchema;
      this.keyGeneratorProps = keyGeneratorProps;
      this.generatedKeyPrefix = generatedKeyPrefix;
    }

    /**
     * Reads the rows with Hudi's own Parquet reader, which maps the file's lists and field names
     * onto the table's Avro schema the way it reads Hudi's base files.
     */
    Iterator<HoodieRecord> read(StorageConfiguration<?> storageConf) {
      HoodieSchema schema = HoodieSchema.fromAvroSchema(new Schema.Parser().parse(avroSchema));
      KeyGenerator keyGenerator =
          keyGeneratorProps == null ? null : keyGenerator(keyGeneratorProps);
      StoragePath file = new StoragePath(path);
      List<HoodieRecord> records = new ArrayList<>();
      try (HoodieAvroFileReader reader =
              (HoodieAvroFileReader)
                  HoodieIOFactory.getIOFactory(HoodieStorageUtils.getStorage(file, storageConf))
                      .getReaderFactory(HoodieRecord.HoodieRecordType.AVRO)
                      .getFileReader(new HoodieConfig(), file);
          ClosableIterator<IndexedRecord> rows = reader.getIndexedRecordIterator(schema, schema)) {
        long position = 0;
        while (rows.hasNext()) {
          GenericRecord row = (GenericRecord) rows.next();
          long current = position++;
          if (deletedPositions.contains(current)) {
            continue;
          }
          HoodieKey key;
          if (generatedKeyPrefix == null) {
            key = keyGenerator.getKey(row);
          } else {
            // A table without a record key gets a key per row; its partition path is the one the
            // table's partition fields give.
            String partitionPath =
                keyGenerator == null ? "" : ((BaseKeyGenerator) keyGenerator).getPartitionPath(row);
            key = new HoodieKey(generatedKeyPrefix + "_" + current, partitionPath);
          }
          records.add(new HoodieAvroIndexedRecord(key, row));
        }
      } catch (IOException e) {
        throw new ReadException("Failed to read the data file of another writer " + path, e);
      }
      return records.iterator();
    }
  }

  /**
   * Deletes of the rows of a Hudi base file at the positions another writer deleted, or of all its
   * rows when another writer removed the file.
   */
  private static final class DeleteSplit implements HoodieTableFormat.ExternalChangeSplit {
    private final String baseFile;
    /** Null for every row. */
    private final Set<Long> positions;

    DeleteSplit(String baseFile, Set<Long> positions) {
      this.baseFile = baseFile;
      this.positions = positions;
    }

    Iterator<HoodieRecord> read(Configuration conf) {
      List<HoodieRecord> deletes = new ArrayList<>();
      for (HoodieKey key : keysAt(conf, baseFile, positions)) {
        deletes.add(new HoodieEmptyRecord<>(key, HoodieRecord.HoodieRecordType.AVRO));
      }
      return deletes.iterator();
    }
  }

  /**
   * @param table the table as the write starts, whose current snapshot the plan is computed against
   * @param pending the foreign snapshots to adopt, oldest first
   * @param instantTimes the instant time of each foreign snapshot, by id
   * @param baseState the base state of the plan, see {@link IcebergForeignWrites#baseState}
   */
  static IcebergForeignAdoption plan(
      Table table,
      HoodieTableMetaClient metaClient,
      TypedProperties writeProps,
      List<Snapshot> pending,
      Map<Long, String> instantTimes,
      Map<String, String> baseState) {
    Map<String, FileScanTask> liveFiles = liveFiles(table);
    Configuration conf = new Configuration((Configuration) metaClient.getStorageConf().unwrap());

    List<DataFile> appended = new ArrayList<>();
    Set<String> appendedPaths = new HashSet<>();
    Set<String> foreignDeletePaths = new HashSet<>();
    for (Snapshot snapshot : pending) {
      for (DataFile file : snapshot.addedDataFiles(table.io())) {
        if (liveFiles.containsKey(file.location()) && appendedPaths.add(file.location())) {
          appended.add(file);
        }
      }
      snapshot
          .addedDeleteFiles(table.io())
          .forEach(file -> foreignDeletePaths.add(file.location()));
    }
    List<HoodieTableFormat.ExternalChangeSplit> splits = new ArrayList<>();
    if (!appended.isEmpty()) {
      String schema = tableSchema(metaClient).toString();
      boolean keyless =
          StringUtils.isNullOrEmpty(metaClient.getTableConfig().getRawRecordKeyFieldProp());
      TypedProperties keyGeneratorProps =
          keyless && !metaClient.getTableConfig().isTablePartitioned()
              ? null
              : keyGeneratorProps(metaClient.getTableConfig(), writeProps);
      for (DataFile file : appended) {
        Set<Long> deleted =
            deletedPositions(
                table, conf, liveFiles.get(file.location()).deletes(), file.location());
        splits.add(
            new AppendSplit(
                file.location(),
                deleted,
                schema,
                keyGeneratorProps,
                keyless ? table.currentSnapshot().snapshotId() + "_" + splits.size() : null));
      }
    }
    newlyDeletedPositions(table, conf, pending, liveFiles, appendedPaths, foreignDeletePaths)
        .forEach((baseFile, positions) -> splits.add(new DeleteSplit(baseFile, positions)));
    // A rewrite or a copy-on-write DELETE, UPDATE or MERGE removes Hudi base files and adds files
    // with their remaining rows: every key of a removed base file is deleted, and the added
    // file's row with the same key, read by its append split, wins over the delete.
    Set<String> removedBaseFiles = new TreeSet<>();
    for (Snapshot snapshot : pending) {
      for (DataFile file : snapshot.removedDataFiles(table.io())) {
        if (FSUtils.isBaseFile(new StoragePath(file.location()))) {
          removedBaseFiles.add(file.location());
        }
      }
    }
    removedBaseFiles.forEach(baseFile -> splits.add(new DeleteSplit(baseFile, null)));

    Map<Long, String> adopted = new LinkedHashMap<>();
    for (Snapshot snapshot : pending) {
      adopted.put(snapshot.snapshotId(), instantTimes.get(snapshot.snapshotId()));
    }
    log.info(
        "Adopting foreign Iceberg snapshots {} of table {}: {} data files appended, {} base files"
            + " with deletes",
        adopted.keySet(),
        table.name(),
        appended.size(),
        splits.size() - appended.size());
    return new IcebergForeignAdoption(
        splits,
        Collections.singletonMap(
            ADOPTED_SNAPSHOTS, IcebergForeignSnapshots.formatAdoptedSnapshots(adopted)),
        baseState);
  }

  /**
   * The Hudi base files the given foreign snapshots removed from the table, which the adoption's
   * publish neither removes again nor gives deletion vectors: their rows and deletes are in the
   * files the adoption writes.
   */
  static Set<String> baseFilesRemovedBy(Table table, Set<Long> adoptedSnapshotIds) {
    Set<String> removed = new HashSet<>();
    for (Snapshot snapshot : IcebergSnapshotInstants.ancestorsOldestFirst(table)) {
      if (adoptedSnapshotIds.contains(snapshot.snapshotId())) {
        snapshot.removedDataFiles(table.io()).forEach(file -> removed.add(file.location()));
      }
    }
    return removed;
  }

  /**
   * The data files and delete files that the given foreign snapshots added and that the current
   * snapshot still holds, which the snapshot of their adoption removes: their rows and deletes are
   * in the Hudi base and log files the adoption wrote.
   */
  static LiveForeignFiles liveForeignFiles(Table table, Set<Long> adoptedSnapshotIds) {
    Map<String, FileScanTask> liveFiles = liveFiles(table);
    Set<String> liveDeletes = new HashSet<>();
    liveFiles.values().forEach(task -> task.deletes().forEach(f -> liveDeletes.add(f.location())));
    List<DataFile> dataFiles = new ArrayList<>();
    List<DeleteFile> deleteFiles = new ArrayList<>();
    for (Snapshot snapshot : IcebergSnapshotInstants.ancestorsOldestFirst(table)) {
      if (!adoptedSnapshotIds.contains(snapshot.snapshotId())) {
        continue;
      }
      for (DataFile file : snapshot.addedDataFiles(table.io())) {
        if (liveFiles.containsKey(file.location())) {
          dataFiles.add(file);
        }
      }
      for (DeleteFile file : snapshot.addedDeleteFiles(table.io())) {
        if (liveDeletes.contains(file.location())) {
          deleteFiles.add(file);
        }
      }
    }
    return new LiveForeignFiles(dataFiles, deleteFiles);
  }

  /** See {@link #liveForeignFiles}. */
  static final class LiveForeignFiles {
    final List<DataFile> dataFiles;
    final List<DeleteFile> deleteFiles;

    LiveForeignFiles(List<DataFile> dataFiles, List<DeleteFile> deleteFiles) {
      this.dataFiles = dataFiles;
      this.deleteFiles = deleteFiles;
    }
  }

  /**
   * For each Hudi base file that the pending snapshots added deletes to, the positions they
   * deleted: the positions of its live foreign deletes less the positions of the deletes Hudi wrote
   * for it, which a deletion vector of another writer carries over as it replaces Hudi's.
   */
  private static Map<String, Set<Long>> newlyDeletedPositions(
      Table table,
      Configuration conf,
      List<Snapshot> pending,
      Map<String, FileScanTask> liveFiles,
      Set<String> appendedPaths,
      Set<String> foreignDeletePaths) {
    Map<String, List<DeleteFile>> removedByPending = new HashMap<>();
    Set<String> touched = new TreeSet<>();
    for (Snapshot snapshot : pending) {
      for (DeleteFile file : snapshot.addedDeleteFiles(table.io())) {
        touched.addAll(referencedDataFiles(file, liveFiles.keySet()));
      }
      for (DeleteFile file : snapshot.removedDeleteFiles(table.io())) {
        for (String dataFile : referencedDataFiles(file, liveFiles.keySet())) {
          removedByPending.computeIfAbsent(dataFile, path -> new ArrayList<>()).add(file);
        }
      }
    }
    Map<String, Set<Long>> positions = new LinkedHashMap<>();
    for (String dataFile : touched) {
      FileScanTask task = liveFiles.get(dataFile);
      if (task == null || appendedPaths.contains(dataFile)) {
        // Deletes of an appended file are applied as its rows are read.
        continue;
      }
      List<DeleteFile> foreign = new ArrayList<>();
      List<DeleteFile> hudi =
          new ArrayList<>(removedByPending.getOrDefault(dataFile, new ArrayList<>()));
      for (DeleteFile file : task.deletes()) {
        (foreignDeletePaths.contains(file.location()) ? foreign : hudi).add(file);
      }
      hudi.removeIf(file -> foreignDeletePaths.contains(file.location()));
      Set<Long> deleted = deletedPositions(table, conf, foreign, dataFile);
      deleted.removeAll(deletedPositions(table, conf, hudi, dataFile));
      if (!deleted.isEmpty()) {
        positions.put(dataFile, deleted);
      }
    }
    return positions;
  }

  /** The live data files a delete file may delete rows of. */
  private static Set<String> referencedDataFiles(DeleteFile file, Set<String> liveDataFiles) {
    String referenced = ContentFileUtil.referencedDataFileLocation(file);
    return referenced != null ? Collections.singleton(referenced) : liveDataFiles;
  }

  private static Map<String, FileScanTask> liveFiles(Table table) {
    Map<String, FileScanTask> liveFiles = new HashMap<>();
    if (table.currentSnapshot() == null) {
      return liveFiles;
    }
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      tasks.forEach(task -> liveFiles.put(task.file().location(), task));
    } catch (IOException e) {
      throw new ReadException("Failed to plan the live files of " + table.name(), e);
    }
    return liveFiles;
  }

  /** The positions of the given data file that the given position deletes delete. */
  private static Set<Long> deletedPositions(
      Table table, Configuration conf, List<DeleteFile> deleteFiles, String dataFile) {
    Set<Long> positions = new HashSet<>();
    for (DeleteFile deleteFile : deleteFiles) {
      if (ContentFileUtil.isDV(deleteFile)) {
        readDeletionVector(table, deleteFile).forEach(positions::add);
      } else {
        for (GenericRecord row : readRows(conf, deleteFile.location(), null)) {
          if (dataFile.equals(String.valueOf(row.get("file_path")))) {
            positions.add((Long) row.get("pos"));
          }
        }
      }
    }
    return positions;
  }

  private static PositionDeleteIndex readDeletionVector(Table table, DeleteFile deletionVector) {
    try (SeekableInputStream in = table.io().newInputFile(deletionVector.location()).newStream()) {
      in.seek(deletionVector.contentOffset());
      byte[] bytes = new byte[Math.toIntExact(deletionVector.contentSizeInBytes())];
      int read = 0;
      while (read < bytes.length) {
        int n = in.read(bytes, read, bytes.length - read);
        if (n < 0) {
          throw new IOException("Unexpected end of " + deletionVector.location());
        }
        read += n;
      }
      return PositionDeleteIndex.deserialize(bytes, deletionVector);
    } catch (IOException e) {
      throw new ReadException(
          "Failed to read the deletion vector at " + deletionVector.location(), e);
    }
  }

  /** The record keys of a Hudi base file at the given positions. */
  private static List<HoodieKey> keysAt(Configuration conf, String baseFile, Set<Long> positions) {
    Schema keySchema =
        SchemaBuilder.record("keys")
            .fields()
            .optionalString(HoodieRecord.RECORD_KEY_METADATA_FIELD)
            .optionalString(HoodieRecord.PARTITION_PATH_METADATA_FIELD)
            .endRecord();
    List<HoodieKey> keys = new ArrayList<>();
    long position = 0;
    for (GenericRecord row : readRows(conf, baseFile, keySchema)) {
      if (positions == null || positions.contains(position++)) {
        keys.add(
            new HoodieKey(
                String.valueOf(row.get(HoodieRecord.RECORD_KEY_METADATA_FIELD)),
                String.valueOf(row.get(HoodieRecord.PARTITION_PATH_METADATA_FIELD))));
      }
    }
    if (positions != null && keys.size() != positions.size()) {
      throw new IllegalStateException(
          String.format(
              "Deletes of another Iceberg writer reference %d rows of %s, which has %d of them",
              positions.size(), baseFile, keys.size()));
    }
    return keys;
  }

  /** The rows of a Parquet file in file order, read with the given schema, or its own. */
  private static List<GenericRecord> readRows(Configuration conf, String path, Schema schema) {
    Configuration readConf = new Configuration(conf);
    // Iceberg, and Hudi's writer, store lists in the three-level form, which parquet-avro reads
    // into arrays of the elements only with list element records turned off.
    readConf.setBoolean("parquet.avro.add-list-element-records", false);
    if (schema != null) {
      AvroReadSupport.setRequestedProjection(readConf, schema);
      AvroReadSupport.setAvroReadSchema(readConf, schema);
    }
    List<GenericRecord> rows = new ArrayList<>();
    try (ParquetReader<GenericRecord> reader =
        AvroParquetReader.<GenericRecord>builder(HadoopInputFile.fromPath(new Path(path), readConf))
            .withConf(readConf)
            .build()) {
      GenericRecord row;
      while ((row = reader.read()) != null) {
        rows.add(row);
      }
    } catch (IOException e) {
      throw new ReadException("Failed to read " + path, e);
    }
    return rows;
  }

  private static Schema tableSchema(HoodieTableMetaClient metaClient) {
    try {
      return new TableSchemaResolver(metaClient).getTableSchema(false).toAvroSchema();
    } catch (Exception e) {
      throw new ReadException("Failed to resolve the schema of " + metaClient.getBasePath(), e);
    }
  }

  /** The properties of the table's key generator, as the writer configures it. */
  private static TypedProperties keyGeneratorProps(
      HoodieTableConfig tableConfig, TypedProperties writeProps) {
    TypedProperties props = TypedProperties.copy(tableConfig.getProps());
    props.putAll(writeProps);
    String recordKeyFields = tableConfig.getRawRecordKeyFieldProp();
    if (!StringUtils.isNullOrEmpty(recordKeyFields)) {
      props.putIfAbsent(KeyGeneratorOptions.RECORDKEY_FIELD_NAME.key(), recordKeyFields);
    }
    String partitionFields = tableConfig.getPartitionFieldProp();
    if (!StringUtils.isNullOrEmpty(partitionFields)) {
      props.putIfAbsent(KeyGeneratorOptions.PARTITIONPATH_FIELD_NAME.key(), partitionFields);
    }
    String keyGeneratorType = tableConfig.getString(HoodieTableConfig.KEY_GENERATOR_TYPE);
    if (keyGeneratorType != null) {
      props.putIfAbsent(HoodieWriteConfig.KEYGENERATOR_TYPE.key(), keyGeneratorType);
    }
    return props;
  }

  private static KeyGenerator keyGenerator(TypedProperties props) {
    try {
      return HoodieAvroKeyGeneratorFactory.createKeyGenerator(props);
    } catch (IOException e) {
      throw new ReadException("Failed to create the key generator of the table", e);
    }
  }
}
