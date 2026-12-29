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

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.List;

import org.apache.avro.Conversions;
import org.apache.avro.JsonProperties;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;

import org.apache.xtable.exception.ReadException;

/**
 * Decimals of another writer's Parquet file that the file keeps as an INT32 or INT64 holding the
 * unscaled value, as Iceberg and Spark write a decimal of precision up to 18. Avro has no decimal
 * backed by an int or long, so a reader that maps the file onto Avro sees a plain number there, and
 * Hudi's rewrite of it to the table's decimal would take the unscaled value for the number itself.
 * Such a column is read as the plain int or long and given its scale here; Hudi writes decimals as
 * fixed-length bytes, so its own files never need this.
 */
final class ParquetUnscaledDecimals {
  /** The scale of a decimal column read as its unscaled int or long, on the read schema's type. */
  private static final String SCALE = "xtable.unscaled-decimal.scale";

  private static final Conversions.DecimalConversion DECIMALS = new Conversions.DecimalConversion();

  private ParquetUnscaledDecimals() {}

  /**
   * The table schema with each decimal the file keeps as an unscaled INT32 or INT64 read as int or
   * long instead, or the table schema itself when the file keeps none.
   *
   * @throws ReadException for such a decimal inside a list or a map
   */
  static Schema readSchema(Schema table, GroupType file) {
    return readSchema(table, (Type) file);
  }

  /** The row read with {@code read}, with the decimals {@link #readSchema} changed restored. */
  static GenericRecord restore(GenericRecord row, Schema read, Schema table) {
    return read == table ? row : (GenericRecord) restore((Object) row, read, table);
  }

  private static Schema readSchema(Schema table, Type file) {
    Schema type = nonNull(table);
    Schema read;
    if (type.getType() == Schema.Type.RECORD && !file.isPrimitive()) {
      read = recordReadSchema(type, file.asGroupType());
    } else if (isDecimal(type) && unscaled(file)) {
      PrimitiveType primitive = file.asPrimitiveType();
      read =
          Schema.create(
              primitive.getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.INT32
                  ? Schema.Type.INT
                  : Schema.Type.LONG);
      read.addProp(
          SCALE,
          ((LogicalTypeAnnotation.DecimalLogicalTypeAnnotation)
                  primitive.getLogicalTypeAnnotation())
              .getScale());
    } else {
      if ((type.getType() == Schema.Type.ARRAY || type.getType() == Schema.Type.MAP)
          && hasUnscaledDecimal(file)) {
        throw new ReadException(
            "A decimal kept as an unscaled INT32 or INT64 inside a list or a map is not supported: "
                + file);
      }
      return table;
    }
    if (read == type) {
      return table;
    }
    if (table.getType() != Schema.Type.UNION) {
      return read;
    }
    List<Schema> branches = new ArrayList<>();
    for (Schema branch : table.getTypes()) {
      branches.add(branch == type ? read : branch);
    }
    return Schema.createUnion(branches);
  }

  private static Schema recordReadSchema(Schema record, GroupType file) {
    List<Schema.Field> fields = new ArrayList<>();
    boolean changed = false;
    for (Schema.Field field : record.getFields()) {
      Schema read =
          file.containsField(field.name())
              ? readSchema(field.schema(), file.getType(field.name()))
              : field.schema();
      if (read == field.schema()) {
        fields.add(new Schema.Field(field, field.schema()));
      } else {
        changed = true;
        // A field read as a plain number keeps only a null default.
        Object nullDefault =
            field.hasDefaultValue() && field.defaultVal() == JsonProperties.NULL_VALUE
                ? JsonProperties.NULL_VALUE
                : null;
        fields.add(new Schema.Field(field.name(), read, field.doc(), nullDefault));
      }
    }
    if (!changed) {
      return record;
    }
    return Schema.createRecord(
        record.getName(), record.getDoc(), record.getNamespace(), record.isError(), fields);
  }

  private static Object restore(Object value, Schema read, Schema table) {
    if (value == null || read == table) {
      return value;
    }
    Schema readType = nonNull(read);
    Schema type = nonNull(table);
    if (type.getType() == Schema.Type.RECORD) {
      GenericRecord in = (GenericRecord) value;
      GenericData.Record out = new GenericData.Record(type);
      for (Schema.Field field : type.getFields()) {
        Schema.Field readField = readType.getField(field.name());
        out.put(
            field.pos(),
            readField == null
                ? in.get(field.name())
                : restore(in.get(field.name()), readField.schema(), field.schema()));
      }
      return out;
    }
    LogicalTypes.Decimal decimal = (LogicalTypes.Decimal) type.getLogicalType();
    int fileScale = ((Number) readType.getObjectProp(SCALE)).intValue();
    BigDecimal number =
        BigDecimal.valueOf(((Number) value).longValue(), fileScale)
            .setScale(decimal.getScale(), RoundingMode.UNNECESSARY);
    return type.getType() == Schema.Type.FIXED
        ? DECIMALS.toFixed(number, type, decimal)
        : DECIMALS.toBytes(number, type, decimal);
  }

  private static boolean isDecimal(Schema type) {
    return (type.getType() == Schema.Type.FIXED || type.getType() == Schema.Type.BYTES)
        && type.getLogicalType() instanceof LogicalTypes.Decimal;
  }

  private static boolean unscaled(Type file) {
    if (!file.isPrimitive()
        || !(file.getLogicalTypeAnnotation()
            instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation)) {
      return false;
    }
    PrimitiveType.PrimitiveTypeName name = file.asPrimitiveType().getPrimitiveTypeName();
    return name == PrimitiveType.PrimitiveTypeName.INT32
        || name == PrimitiveType.PrimitiveTypeName.INT64;
  }

  private static boolean hasUnscaledDecimal(Type file) {
    if (file.isPrimitive()) {
      return unscaled(file);
    }
    for (Type child : file.asGroupType().getFields()) {
      if (hasUnscaledDecimal(child)) {
        return true;
      }
    }
    return false;
  }

  /** The type of a nullable union, else the schema itself. */
  private static Schema nonNull(Schema schema) {
    if (schema.getType() != Schema.Type.UNION) {
      return schema;
    }
    Schema type = null;
    for (Schema branch : schema.getTypes()) {
      if (branch.getType() != Schema.Type.NULL) {
        if (type != null) {
          return schema;
        }
        type = branch;
      }
    }
    return type == null ? schema : type;
  }
}
