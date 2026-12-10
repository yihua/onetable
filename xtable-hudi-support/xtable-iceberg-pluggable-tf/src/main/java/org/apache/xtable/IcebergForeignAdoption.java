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
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;

import lombok.extern.log4j.Log4j2;

import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.avro.AvroParquetReader;
import org.apache.parquet.avro.AvroReadSupport;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.schema.MessageType;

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
import org.apache.xtable.iceberg.AdoptedForeignChanges;
import org.apache.xtable.iceberg.ConcurrentForeignCommits;
import org.apache.xtable.iceberg.DeleteFileIdentity;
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
 * A Hudi base file another writer replaced, by a copy-on-write DELETE, UPDATE or MERGE or a rewrite
 * of the data files, gives a delete of every row it still held; the replacing file's rows, read by
 * its append split, win over those deletes. The commit is published to Iceberg as a rewrite that
 * also removes the adopted data and delete files, see {@link #adoptedChanges}.
 */
@Log4j2
final class IcebergForeignAdoption implements HoodieTableFormat.ExternalChanges {
  /**
   * Extra metadata of the adoption commit: the ids of the adopted foreign snapshots, separated by
   * commas, which its Iceberg snapshot records under the same key.
   */
  static final String ADOPTED_SNAPSHOTS = ConcurrentForeignCommits.ADOPTED_SNAPSHOTS;

  private final List<HoodieTableFormat.ExternalChangeSplit> splits;
  private final Map<String, String> extraMetadata;

  private IcebergForeignAdoption(
      List<HoodieTableFormat.ExternalChangeSplit> splits, Map<String, String> extraMetadata) {
    this.splits = splits;
    this.extraMetadata = extraMetadata;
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
      Schema tableSchema = new Schema.Parser().parse(avroSchema);
      Schema readSchema = ParquetUnscaledDecimals.readSchema(tableSchema, fileSchema(storageConf));
      HoodieSchema schema = HoodieSchema.fromAvroSchema(readSchema);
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
          IndexedRecord read = rows.next();
          long current = position++;
          if (deletedPositions.contains(current)) {
            continue;
          }
          GenericRecord row =
              ParquetUnscaledDecimals.restore((GenericRecord) read, readSchema, tableSchema);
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

    private MessageType fileSchema(StorageConfiguration<?> storageConf) {
      Configuration conf = new Configuration(storageConf.unwrapAs(Configuration.class));
      try (ParquetFileReader reader =
          ParquetFileReader.open(HadoopInputFile.fromPath(new Path(path), conf))) {
        return reader.getFooter().getFileMetaData().getSchema();
      } catch (IOException e) {
        throw new ReadException(
            "Failed to read the footer of the data file of another writer " + path, e);
      }
    }
  }

  /**
   * Deletes of the rows of a Hudi base file at the positions another writer deleted, or, when
   * another writer replaced the file, of every row it held but the ones Hudi had deleted: Hudi
   * deletes a row from its base file as it moves the row's new version to another file.
   */
  private static final class DeleteSplit implements HoodieTableFormat.ExternalChangeSplit {
    private final String baseFile;
    private final Set<Long> positions;
    /** Whether {@link #positions} are the rows to keep rather than the rows to delete. */
    private final boolean allBut;

    private DeleteSplit(String baseFile, Set<Long> positions, boolean allBut) {
      this.baseFile = baseFile;
      this.positions = positions;
      this.allBut = allBut;
    }

    static DeleteSplit rowsAt(String baseFile, Set<Long> positions) {
      return new DeleteSplit(baseFile, positions, false);
    }

    static DeleteSplit rowsNotAt(String baseFile, Set<Long> positions) {
      return new DeleteSplit(baseFile, positions, true);
    }

    Iterator<HoodieRecord> read(Configuration conf) {
      List<HoodieRecord> deletes = new ArrayList<>();
      for (HoodieKey key : keysAt(conf, baseFile, positions, allBut)) {
        deletes.add(new HoodieEmptyRecord<>(key, HoodieRecord.HoodieRecordType.AVRO));
      }
      return deletes.iterator();
    }
  }

  /**
   * @param table the table as the write starts, whose current snapshot the plan is computed against
   * @param pending the foreign snapshots to adopt, oldest first
   */
  static IcebergForeignAdoption plan(
      Table table,
      HoodieTableMetaClient metaClient,
      TypedProperties writeProps,
      List<Snapshot> pending) {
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
    Map<String, List<DeleteFile>> hudiDeletesRemoved =
        hudiDeletesRemovedBy(table, pending, liveFiles.keySet(), foreignDeletePaths);
    newlyDeletedPositions(
            table, conf, pending, liveFiles, appendedPaths, foreignDeletePaths, hudiDeletesRemoved)
        .forEach((baseFile, positions) -> splits.add(DeleteSplit.rowsAt(baseFile, positions)));
    replacedBaseFiles(table, conf, pending, foreignDeletePaths, hudiDeletesRemoved)
        .forEach(
            (baseFile, deletedByHudi) ->
                splits.add(DeleteSplit.rowsNotAt(baseFile, deletedByHudi)));

    List<Long> adopted = pending.stream().map(Snapshot::snapshotId).collect(Collectors.toList());
    log.info(
        "Adopting foreign Iceberg snapshots {} of table {}: {} data files appended, {} base files"
            + " with deletes",
        adopted,
        table.name(),
        appended.size(),
        splits.size() - appended.size());
    return new IcebergForeignAdoption(
        splits,
        Collections.singletonMap(
            ADOPTED_SNAPSHOTS,
            adopted.stream().map(String::valueOf).collect(Collectors.joining(","))));
  }

  /**
   * For each Hudi base file the pending snapshots replaced, the positions of the rows Hudi had
   * deleted from it as it was replaced, read from the deletes it had in the snapshot before.
   */
  private static Map<String, Set<Long>> replacedBaseFiles(
      Table table,
      Configuration conf,
      List<Snapshot> pending,
      Set<String> foreignDeletePaths,
      Map<String, List<DeleteFile>> hudiDeletesRemoved) {
    Map<String, Set<Long>> replaced = new TreeMap<>();
    for (Snapshot snapshot : pending) {
      Map<String, FileScanTask> before = null;
      for (DataFile file : snapshot.removedDataFiles(table.io())) {
        String path = file.location();
        if (!FSUtils.isBaseFile(new StoragePath(path)) || replaced.containsKey(path)) {
          continue;
        }
        if (before == null) {
          before =
              snapshot.parentId() == null ? new HashMap<>() : liveFiles(table, snapshot.parentId());
        }
        List<DeleteFile> hudiDeletes =
            new ArrayList<>(hudiDeletesRemoved.getOrDefault(path, Collections.emptyList()));
        FileScanTask task = before.get(path);
        if (task != null) {
          task.deletes().stream()
              .filter(deleteFile -> !foreignDeletePaths.contains(deleteFile.location()))
              .forEach(hudiDeletes::add);
        }
        replaced.put(path, deletedPositions(table, conf, hudiDeletes, path));
      }
    }
    return replaced;
  }

  /**
   * The delete files of Hudi that the pending snapshots removed, by the data file they delete rows
   * of: a deletion vector of another writer replaces the one Hudi wrote for the same file and
   * carries its positions over.
   */
  private static Map<String, List<DeleteFile>> hudiDeletesRemovedBy(
      Table table,
      List<Snapshot> pending,
      Set<String> liveDataFiles,
      Set<String> foreignDeletePaths) {
    Map<String, List<DeleteFile>> removed = new HashMap<>();
    for (Snapshot snapshot : pending) {
      for (DeleteFile file : snapshot.removedDeleteFiles(table.io())) {
        if (foreignDeletePaths.contains(file.location())) {
          continue;
        }
        for (String dataFile : referencedDataFiles(file, liveDataFiles)) {
          removed.computeIfAbsent(dataFile, path -> new ArrayList<>()).add(file);
        }
      }
    }
    return removed;
  }

  /**
   * The changes of the given foreign snapshots, which their adoption commit holds, as its publish
   * stages them: the data files they appended and did not remove again, of which it removes the
   * ones still live together with their live delete files, and the Hudi base files they removed,
   * which it neither removes again nor gives deletion vectors.
   */
  static AdoptedForeignChanges adoptedChanges(Table table, Set<Long> adoptedSnapshotIds) {
    Map<String, FileScanTask> liveFiles = liveFiles(table);
    Set<String> liveDeletes = new HashSet<>();
    liveFiles
        .values()
        .forEach(task -> task.deletes().forEach(f -> liveDeletes.add(DeleteFileIdentity.of(f))));
    Map<String, DataFile> appended = new LinkedHashMap<>();
    Set<String> removed = new HashSet<>();
    List<DeleteFile> deleteFiles = new ArrayList<>();
    for (Snapshot snapshot : IcebergSnapshotInstants.ancestorsOldestFirst(table)) {
      if (!adoptedSnapshotIds.contains(snapshot.snapshotId())) {
        continue;
      }
      snapshot.addedDataFiles(table.io()).forEach(file -> appended.put(file.location(), file));
      for (DataFile file : snapshot.removedDataFiles(table.io())) {
        removed.add(file.location());
        appended.remove(file.location());
      }
      for (DeleteFile file : snapshot.addedDeleteFiles(table.io())) {
        if (liveDeletes.contains(DeleteFileIdentity.of(file))) {
          deleteFiles.add(file);
        }
      }
    }
    return AdoptedForeignChanges.builder()
        .snapshotIds(adoptedSnapshotIds)
        .readDataFiles(new HashSet<>(appended.keySet()))
        .liveDataFiles(
            appended.values().stream()
                .filter(file -> liveFiles.containsKey(file.location()))
                .collect(Collectors.toList()))
        .liveDeleteFiles(deleteFiles)
        .sourceFilesRemoved(removed)
        .build();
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
      Set<String> foreignDeletePaths,
      Map<String, List<DeleteFile>> removedByPending) {
    Set<String> touched = new TreeSet<>();
    for (Snapshot snapshot : pending) {
      for (DeleteFile file : snapshot.addedDeleteFiles(table.io())) {
        touched.addAll(referencedDataFiles(file, liveFiles.keySet()));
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
    return table.currentSnapshot() == null
        ? new HashMap<>()
        : liveFiles(table, table.currentSnapshot().snapshotId());
  }

  private static Map<String, FileScanTask> liveFiles(Table table, long snapshotId) {
    Map<String, FileScanTask> liveFiles = new HashMap<>();
    try (CloseableIterable<FileScanTask> tasks =
        table.newScan().useSnapshot(snapshotId).planFiles()) {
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

  /**
   * The record keys of a Hudi base file at the given positions, or, with {@code allBut}, at every
   * other position.
   */
  private static List<HoodieKey> keysAt(
      Configuration conf, String baseFile, Set<Long> positions, boolean allBut) {
    Schema keySchema =
        SchemaBuilder.record("keys")
            .fields()
            .optionalString(HoodieRecord.RECORD_KEY_METADATA_FIELD)
            .optionalString(HoodieRecord.PARTITION_PATH_METADATA_FIELD)
            .endRecord();
    List<HoodieKey> keys = new ArrayList<>();
    long position = 0;
    for (GenericRecord row : readRows(conf, baseFile, keySchema)) {
      if (positions.contains(position++) != allBut) {
        keys.add(
            new HoodieKey(
                String.valueOf(row.get(HoodieRecord.RECORD_KEY_METADATA_FIELD)),
                String.valueOf(row.get(HoodieRecord.PARTITION_PATH_METADATA_FIELD))));
      }
    }
    if (!allBut && keys.size() != positions.size()) {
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
