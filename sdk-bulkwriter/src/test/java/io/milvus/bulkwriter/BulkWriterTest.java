/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package io.milvus.bulkwriter;

import com.google.gson.*;
import com.google.gson.reflect.TypeToken;
import io.milvus.bulkwriter.common.clientenum.BulkFileType;
import io.milvus.bulkwriter.common.utils.GeneratorUtils;
import io.milvus.bulkwriter.common.utils.ParquetReaderUtils;
import io.milvus.bulkwriter.common.utils.V2AdapterUtils;
import io.milvus.common.utils.Float16Utils;
import io.milvus.common.utils.JsonUtils;
import io.milvus.exception.MilvusException;
import io.milvus.param.Constant;
import io.milvus.param.collection.CollectionSchemaParam;
import io.milvus.param.collection.FieldType;
import io.milvus.v2.common.DataType;
import io.milvus.v2.service.collection.request.AddFieldReq;
import io.milvus.v2.service.collection.request.CreateCollectionReq;
import org.apache.avro.generic.GenericData;
import org.apache.avro.util.Utf8;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.Reader;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.*;

@Tag("unit")
public class BulkWriterTest {
    private static final int DIMENSION = 32;
    private static final List<String> NULLABLE_VECTOR_FIELDS = Arrays.asList(
            "float_vector",
            "binary_vector",
            "sparse_vector",
            "float16_vector",
            "bfloat16_vector",
            "int8_vector"
    );
    private static final TestUtils utils = new TestUtils(DIMENSION);

    private static CollectionSchemaParam buildV1Schema(boolean enableDynamicField) {
        List<FieldType> fieldsSchema = new ArrayList<>();
        fieldsSchema.add(FieldType.newBuilder()
                .withPrimaryKey(true)
                .withAutoID(false)
                .withDataType(io.milvus.grpc.DataType.Int64)
                .withName("id")
                .withDescription("id")
                .build());

        fieldsSchema.add(FieldType.newBuilder()
                .withDataType(io.milvus.grpc.DataType.FloatVector)
                .withName("float_vector")
                .withDescription("float_vector")
                .withDimension(DIMENSION)
                .build());

        fieldsSchema.add(FieldType.newBuilder()
                .withDataType(io.milvus.grpc.DataType.SparseFloatVector)
                .withName("sparse_vector")
                .withDescription("sparse_vector")
                .build());

        fieldsSchema.add(FieldType.newBuilder()
                .withDataType(io.milvus.grpc.DataType.Bool)
                .withName("bool")
                .withDescription("bool")
                .build());

        fieldsSchema.add(FieldType.newBuilder()
                .withDataType(io.milvus.grpc.DataType.Double)
                .withName("double")
                .withDescription("double")
                .build());

        fieldsSchema.add(FieldType.newBuilder()
                .withDataType(io.milvus.grpc.DataType.VarChar)
                .withName("varchar")
                .withDescription("varchar")
                .withMaxLength(100)
                .build());

        fieldsSchema.add(FieldType.newBuilder()
                .withDataType(io.milvus.grpc.DataType.Int8)
                .withName("int8")
                .withDescription("int8")
                .build());

        fieldsSchema.add(FieldType.newBuilder()
                .withDataType(io.milvus.grpc.DataType.Array)
                .withElementType(io.milvus.grpc.DataType.VarChar)
                .withName("array")
                .withDescription("array")
                .withMaxLength(200)
                .withMaxCapacity(20)
                .build());

        return CollectionSchemaParam.newBuilder()
                .withEnableDynamicField(enableDynamicField)
                .withFieldTypes(fieldsSchema)
                .build();
    }

    private static CreateCollectionReq.CollectionSchema buildV2Schema(boolean enableDynamicField, boolean autoID) {
        CreateCollectionReq.CollectionSchema schemaV2 = CreateCollectionReq.CollectionSchema.builder()
                .enableDynamicField(enableDynamicField)
                .build();
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("id")
                .dataType(DataType.Int64)
                .isPrimaryKey(true)
                .autoID(autoID)
                .build());
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("bool_field")
                .dataType(DataType.Bool)
                .isNullable(true)
                .build());
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("int8_field")
                .dataType(DataType.Int8)
                .defaultValue((short) 8)
                .build());
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("int16_field")
                .dataType(DataType.Int16)
                .build());
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("int32_field")
                .dataType(DataType.Int32)
                .isNullable(true)
                .build());
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("int64_field")
                .dataType(DataType.Int64)
                .isNullable(true)
                .defaultValue(null)
                .build());
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("float_field")
                .dataType(DataType.Float)
                .isNullable(true)
                .defaultValue(0.618)
                .build());
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("double_field")
                .dataType(DataType.Double)
                .defaultValue(3.141592657)
                .build());
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("varchar_field")
                .dataType(DataType.VarChar)
                .maxLength(100)
                .isNullable(true)
                .defaultValue("default")
                .build());
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("json_field")
                .dataType(DataType.JSON)
                .isNullable(true)
                .build());
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("arr_int32_field")
                .dataType(DataType.Array)
                .maxCapacity(20)
                .elementType(DataType.Int32)
                .build());
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("arr_float_field")
                .dataType(DataType.Array)
                .maxCapacity(10)
                .elementType(DataType.Float)
                .isNullable(true)
                .build());
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("arr_varchar_field")
                .dataType(DataType.Array)
                .maxLength(50)
                .maxCapacity(5)
                .elementType(DataType.VarChar)
                .isNullable(true)
                .build());
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("float_vector_field")
                .dataType(DataType.FloatVector)
                .dimension(DIMENSION)
                .build());
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("binary_vector_field")
                .dataType(DataType.BinaryVector)
                .dimension(DIMENSION)
                .build());
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("sparse_vector_field")
                .dataType(DataType.SparseFloatVector)
                .build());
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("int8_vector_field")
                .dataType(DataType.Int8Vector)
                .dimension(DIMENSION)
                .build());
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("struct_field")
                .dataType(DataType.Array)
                .elementType(DataType.Struct)
                .maxCapacity(100)
                .addStructField(AddFieldReq.builder()
                        .fieldName("st_bool")
                        .dataType(DataType.Bool)
                        .build())
                .addStructField(AddFieldReq.builder()
                        .fieldName("st_int8")
                        .dataType(DataType.Int8)
                        .build())
                .addStructField(AddFieldReq.builder()
                        .fieldName("st_int16")
                        .dataType(DataType.Int16)
                        .build())
                .addStructField(AddFieldReq.builder()
                        .fieldName("st_int32")
                        .dataType(DataType.Int32)
                        .build())
                .addStructField(AddFieldReq.builder()
                        .fieldName("st_int64")
                        .dataType(DataType.Int64)
                        .build())
                .addStructField(AddFieldReq.builder()
                        .fieldName("st_float")
                        .dataType(DataType.Float)
                        .build())
                .addStructField(AddFieldReq.builder()
                        .fieldName("st_double")
                        .dataType(DataType.Double)
                        .build())
                .addStructField(AddFieldReq.builder()
                        .fieldName("st_string")
                        .dataType(DataType.VarChar)
                        .maxLength(100)
                        .build())
                .addStructField(AddFieldReq.builder()
                        .fieldName("st_float_vector")
                        .dataType(DataType.FloatVector)
                        .dimension(DIMENSION)
                        .build())
                .addStructField(AddFieldReq.builder()
                        .fieldName("st_binary_vector")
                        .dataType(DataType.BinaryVector)
                        .dimension(DIMENSION)
                        .build())
                .addStructField(AddFieldReq.builder()
                        .fieldName("st_float16_vector")
                        .dataType(DataType.Float16Vector)
                        .dimension(DIMENSION)
                        .build())
                .addStructField(AddFieldReq.builder()
                        .fieldName("st_bfloat16_vector")
                        .dataType(DataType.BFloat16Vector)
                        .dimension(DIMENSION)
                        .build())
                .addStructField(AddFieldReq.builder()
                        .fieldName("st_int8_vector")
                        .dataType(DataType.Int8Vector)
                        .dimension(DIMENSION)
                        .build())
                .build());
        return schemaV2;
    }

    private static List<JsonObject> buildData(int rowCount, boolean isEnableDynamicField, boolean autoID) {
        Random random = new Random();
        List<JsonObject> rows = new ArrayList<>();
        for (int i = 0; i < rowCount; ++i) {
            JsonObject rowObject = new JsonObject();
            if (!autoID) {
                rowObject.addProperty("id", i);
            }

            // some rows contains null values
            if (i % 5 == 0) {
                // scalar field
//                rowObject.addProperty("bool_field", true); // nullable, no need to provide
//                rowObject.add("int8_field", null); // has default value, no need to provide
                rowObject.addProperty("int16_field", i % 1000); // not nullable, no default value, must provide
//                rowObject.add("int32_field", null); // nullable, no need to provide
//                rowObject.add("int64_field", null); // nullable, default value is null, no need to provide
//                rowObject.add("float_field", null); // nullable, has default value, no need to provide
//                rowObject.add("double_field", null); // has default value, no need to provide
//                rowObject.add("varchar_field", null); // nullable, has default value, no need to provide
//                rowObject.add("json_field", null); // nullable, no need to provide

                // array field
                rowObject.add("arr_int32_field", JsonUtils.toJsonTree(GeneratorUtils.generatorInt32Value(random.nextInt(4)))); // not nullable, must provide
//                rowObject.add("arr_float_field", null); // nullable, no need to provide
                rowObject.add("arr_varchar_field", JsonUtils.toJsonTree(new ArrayList<>())); //empty array
            } else if (i % 3 == 0) {
                // scalar field
                rowObject.add("bool_field", null); // nullable, set null is ok
                rowObject.add("int8_field", null); // has default value, set null to get default
                rowObject.addProperty("int16_field", i % 1000); // not nullable, no default value, must provide
                rowObject.add("int32_field", null); // nullable, set null is ok
                rowObject.add("int64_field", null); // nullable, set null is ok
                rowObject.add("float_field", null); // nullable, has default value, set null is ok
                rowObject.add("double_field", null); // has default value, set null is ok
                rowObject.add("varchar_field", null); // nullable, has default value, set null is ok
                rowObject.add("json_field", null); // nullable, set null is ok

                // array field
                rowObject.add("arr_int32_field", JsonUtils.toJsonTree(GeneratorUtils.generatorInt32Value(random.nextInt(3)))); // not nullable, must provide
                rowObject.add("arr_float_field", null); // nullable, set null is ok
                rowObject.add("arr_varchar_field", null); // nullable, set null is ok
            } else {
                // scalar field
                rowObject.addProperty("bool_field", i % 2 == 0);
                rowObject.addProperty("int8_field", i % 128);
                rowObject.addProperty("int16_field", i % 1000);
                rowObject.addProperty("int32_field", i % 100000);
                rowObject.addProperty("int64_field", i);
                rowObject.addProperty("float_field", i / 3);
                rowObject.addProperty("double_field", i / 7);
                rowObject.addProperty("varchar_field", "varchar_" + i);
                rowObject.addProperty("json_field", String.format("{\"dummy\": %s, \"ok\": \"name_%s\"}", i, i));

                // array field
                rowObject.add("arr_int32_field", JsonUtils.toJsonTree(GeneratorUtils.generatorInt32Value(random.nextInt(5))));
                rowObject.add("arr_float_field", JsonUtils.toJsonTree(GeneratorUtils.generatorFloatValue(random.nextInt(4))));
                rowObject.add("arr_varchar_field", JsonUtils.toJsonTree(GeneratorUtils.generatorVarcharValue(random.nextInt(3), 5)));

                // dynamic fields
                if (isEnableDynamicField) {
                    rowObject.addProperty("dynamic", "dynamic_" + i);
                }
            }

            // vector field
            rowObject.add("float_vector_field", JsonUtils.toJsonTree(utils.generateFloatVector()));
            rowObject.add("binary_vector_field", JsonUtils.toJsonTree(utils.generateBinaryVector().array()));
            rowObject.add("sparse_vector_field", JsonUtils.toJsonTree(utils.generateSparseVector()));
            rowObject.add("int8_vector_field", JsonUtils.toJsonTree(utils.generateInt8Vector().array()));

            // struct field
            List<JsonObject> structList = new ArrayList<>();
            for (int k = 0; k < i % 4 + 1; k++) {
                JsonObject st = new JsonObject();
                st.addProperty("st_bool", (i + k) % 3 == 0);
                st.addProperty("st_int8", (i + k) % 128);
                st.addProperty("st_int16", (i + k) % 16384);
                st.addProperty("st_int32", (i + k) % 65536);
                st.addProperty("st_int64", i + k);
                st.addProperty("st_float", (float) (i + k) / 4);
                st.addProperty("st_double", (i + k) / 3);
                st.addProperty("st_string", String.format("dummy_%d", i + k));
                st.add("st_float_vector", JsonUtils.toJsonTree(utils.generateFloatVector()));
                st.add("st_binary_vector", JsonUtils.toJsonTree(utils.generateBinaryVector().array()));
                st.add("st_float16_vector", JsonUtils.toJsonTree(Float16Utils.f32VectorToFp16Buffer(utils.generateFloatVector()).array()));
                st.add("st_bfloat16_vector", JsonUtils.toJsonTree(Float16Utils.f32VectorToBf16Buffer(utils.generateFloatVector()).array()));
                st.add("st_int8_vector", JsonUtils.toJsonTree(utils.generateInt8Vector().array()));
                structList.add(st);
            }
            rowObject.add("struct_field", JsonUtils.toJsonTree(structList));

            rows.add(rowObject);
        }
        return rows;
    }

    private static void writeData(BulkWriter writer, List<JsonObject> rows) throws IOException, InterruptedException {
        for (JsonObject row : rows) {
            writer.appendRow(row);
        }
    }

    private static JsonElement constructJsonPrimitive(Object obj) {
        if (obj == null) {
            return JsonNull.INSTANCE;
        } else if (obj instanceof Boolean) {
            return new JsonPrimitive((Boolean) obj);
        } else if (obj instanceof Short || obj instanceof Integer || obj instanceof Long ||
                obj instanceof Float || obj instanceof Double) {
            return new JsonPrimitive((Number) obj);
        } else if (obj instanceof String) {
            return new JsonPrimitive((String) obj);
        }

        Assertions.fail("Default value is illegal");
        return null;
    }

    @Test
    void testV2AdapterUtils() {
        CollectionSchemaParam schemaV1 = buildV1Schema(true);
        CreateCollectionReq.CollectionSchema schemaV2 = V2AdapterUtils.convertV1Schema(schemaV1);
        Assertions.assertEquals(schemaV2.isEnableDynamicField(), schemaV1.isEnableDynamicField());

        List<CreateCollectionReq.FieldSchema> fieldSchemaListV2 = schemaV2.getFieldSchemaList();
        Map<String, CreateCollectionReq.FieldSchema> fieldSchemaMapV2 = new HashMap<>();
        for (CreateCollectionReq.FieldSchema field : fieldSchemaListV2) {
            fieldSchemaMapV2.put(field.getName(), field);
        }

        List<FieldType> fieldSchemaListV1 = schemaV1.getFieldTypes();
        for (FieldType fieldSchemaV1 : fieldSchemaListV1) {
            Assertions.assertTrue(fieldSchemaMapV2.containsKey(fieldSchemaV1.getName()));
            CreateCollectionReq.FieldSchema fieldSchemaV2 = fieldSchemaMapV2.get(fieldSchemaV1.getName());
            Assertions.assertEquals(fieldSchemaV2.getDescription(), fieldSchemaV1.getDescription());
            Assertions.assertEquals(fieldSchemaV2.getDataType().name(), fieldSchemaV1.getDataType().name());
            Assertions.assertEquals(fieldSchemaV2.getIsPrimaryKey(), fieldSchemaV1.isPrimaryKey());
            Assertions.assertEquals(fieldSchemaV2.getIsPartitionKey(), fieldSchemaV1.isPartitionKey());
            Assertions.assertEquals(fieldSchemaV2.getIsClusteringKey(), fieldSchemaV1.isClusteringKey());
            Assertions.assertEquals(fieldSchemaV2.getAutoID(), fieldSchemaV1.isAutoID());

            if (fieldSchemaV2.getDimension() != null) {
                Assertions.assertEquals(fieldSchemaV2.getDimension(), fieldSchemaV1.getDimension());
            }
            if (fieldSchemaV2.getDataType() == DataType.VarChar) {
                Assertions.assertEquals(fieldSchemaV2.getMaxLength(), fieldSchemaV1.getMaxLength());
            }

            if (fieldSchemaV2.getDataType() == DataType.Array) {
                Assertions.assertEquals(fieldSchemaV2.getMaxCapacity(), fieldSchemaV1.getMaxCapacity());
                Assertions.assertEquals(fieldSchemaV2.getElementType().name(), fieldSchemaV1.getElementType().name());
                if (fieldSchemaV2.getElementType() == DataType.VarChar) {
                    Assertions.assertEquals(fieldSchemaV2.getMaxLength(), fieldSchemaV1.getMaxLength());
                }
            }
        }
    }

    @Test
    void testAppend() {
        boolean autoID = true;
        boolean enableDynamicField = true;
        List<BulkFileType> fileTypes = Arrays.asList(BulkFileType.PARQUET, BulkFileType.CSV, BulkFileType.JSON);
        for (BulkFileType fileType : fileTypes) {
            CreateCollectionReq.CollectionSchema schemaV2 = buildV2Schema(enableDynamicField, autoID);
            LocalBulkWriterParam bulkWriterParam = LocalBulkWriterParam.newBuilder()
                    .withCollectionSchema(schemaV2)
                    .withLocalPath("/tmp/bulk_writer")
                    .withFileType(fileType)
                    .build();
            try (LocalBulkWriter localBulkWriter = new LocalBulkWriter(bulkWriterParam)) {
                JsonObject rowObject = new JsonObject();
                rowObject.addProperty("bool_field", true);
                rowObject.addProperty("int8_field", 1);
//            rowObject.addProperty("int16_field", 2); // a field missed
                rowObject.addProperty("int32_field", 3);
                rowObject.addProperty("int64_field", 4);
                rowObject.addProperty("float_field", 5);
                rowObject.addProperty("double_field", 6);
                rowObject.addProperty("varchar_field", "dummy");
                rowObject.addProperty("json_field", "{}");
                rowObject.add("float_vector_field", JsonUtils.toJsonTree(utils.generateFloatVector()));
                rowObject.add("binary_vector_field", JsonUtils.toJsonTree(utils.generateBinaryVector().array()));
                rowObject.add("sparse_vector_field", JsonUtils.toJsonTree(utils.generateSparseVector()));
                rowObject.add("int8_vector_field", JsonUtils.toJsonTree(utils.generateInt8Vector().array()));
                rowObject.add("arr_int32_field", JsonUtils.toJsonTree(GeneratorUtils.generatorInt32Value(2)));
                rowObject.add("arr_float_field", JsonUtils.toJsonTree(GeneratorUtils.generatorFloatValue(3)));
                rowObject.add("arr_varchar_field", JsonUtils.toJsonTree(GeneratorUtils.generatorVarcharValue(4, 5)));
                rowObject.add("struct_field", JsonUtils.toJsonTree(new ArrayList<>()));

                // a field missed, expect throwing an exception
//            localBulkWriter.appendRow(rowObject);
                Assertions.assertThrows(MilvusException.class, () -> localBulkWriter.appendRow(rowObject));

                // id is auto_id, no need to input, expect throwing an exception
                rowObject.addProperty("id", 1);
                rowObject.addProperty("int16_field", 2);
//            localBulkWriter.appendRow(rowObject);
                Assertions.assertThrows(MilvusException.class, () -> localBulkWriter.appendRow(rowObject));

                // set null value for non-nullable field, expect throwing an exception
                rowObject.remove("id");
                rowObject.add("int16_field", null);
//            localBulkWriter.appendRow(rowObject);
                Assertions.assertThrows(MilvusException.class, () -> localBulkWriter.appendRow(rowObject));

                // set valid value for dynamic field
                rowObject.addProperty("int16_field", 16);
                JsonObject dy = new JsonObject();
                dy.addProperty("dummy", 2);
                rowObject.add("$meta", dy);
                localBulkWriter.appendRow(rowObject);

                // set invalid value for dynamic field, expect throwing an exception
                rowObject.addProperty("$meta", 6);
//            localBulkWriter.appendRow(rowObject);
                Assertions.assertThrows(MilvusException.class, () -> localBulkWriter.appendRow(rowObject));

                // set incorrect dimension vector, expect throwing an exception
                rowObject.remove("$meta");
                rowObject.add("float_vector_field", JsonUtils.toJsonTree(utils.generateFloatVector(DIMENSION - 1)));
//                localBulkWriter.appendRow(rowObject);
                Assertions.assertThrows(MilvusException.class, () -> localBulkWriter.appendRow(rowObject));

                // set incorrect sparse vector, expect throwing an exception
                rowObject.add("float_vector_field", JsonUtils.toJsonTree(utils.generateFloatVector()));
                rowObject.add("sparse_vector_field", JsonUtils.toJsonTree(utils.generateFloatVector()));
//                localBulkWriter.appendRow(rowObject);
                Assertions.assertThrows(MilvusException.class, () -> localBulkWriter.appendRow(rowObject));

                // set incorrect value type for scalar field, expect throwing an exception
                rowObject.add("sparse_vector_field", JsonUtils.toJsonTree(utils.generateSparseVector()));
                rowObject.addProperty("float_field", Boolean.TRUE);
//                localBulkWriter.appendRow(rowObject);
                Assertions.assertThrows(MilvusException.class, () -> localBulkWriter.appendRow(rowObject));

                // set incorrect type for varchar field, expect throwing an exception
                rowObject.addProperty("float_field", 2.5);
                rowObject.addProperty("varchar_field", 2.5);
//                localBulkWriter.appendRow(rowObject);
                Assertions.assertThrows(MilvusException.class, () -> localBulkWriter.appendRow(rowObject));

                // set incorrect value type for int8 vector field, expect throwing an exception
                rowObject.addProperty("varchar_field", "dummy");
                rowObject.addProperty("int8_vector_field", Boolean.TRUE);
//                localBulkWriter.appendRow(rowObject);
                Assertions.assertThrows(MilvusException.class, () -> localBulkWriter.appendRow(rowObject));
            } catch (Exception e) {
                Assertions.fail(e.getMessage());
            }
        }
    }

    @Test
    void testWriteTextFields() {
        CreateCollectionReq.CollectionSchema schema = CreateCollectionReq.CollectionSchema.builder().build();
        schema.addField(AddFieldReq.builder()
                .fieldName("id")
                .dataType(DataType.Int64)
                .isPrimaryKey(true)
                .build());
        schema.addField(AddFieldReq.builder()
                .fieldName("body")
                .dataType(DataType.Text)
                .maxLength(1)
                .build());
        String longText = String.join("", Collections.nCopies(1024, "text"));
        JsonObject row = new JsonObject();
        row.addProperty("id", 1L);
        row.addProperty("body", longText);

        for (BulkFileType fileType : Arrays.asList(BulkFileType.JSON, BulkFileType.CSV, BulkFileType.PARQUET)) {
            LocalBulkWriterParam param = LocalBulkWriterParam.newBuilder()
                    .withCollectionSchema(schema)
                    .withLocalPath("/tmp/bulk_writer_text")
                    .withFileType(fileType)
                    .build();
            try (LocalBulkWriter writer = new LocalBulkWriter(param)) {
                writer.appendRow(row);
                writer.commit(false);
                List<List<String>> batchFiles = writer.getBatchFiles();
                Assertions.assertFalse(batchFiles.isEmpty());
                String filePath = batchFiles.get(0).get(0);
                if (fileType == BulkFileType.JSON) {
                    try (Reader reader = Files.newBufferedReader(Paths.get(filePath), StandardCharsets.UTF_8)) {
                        List<JsonObject> rows = new Gson().fromJson(reader,
                                new TypeToken<List<JsonObject>>() {
                                }.getType());
                        Assertions.assertEquals(1, rows.size());
                        Assertions.assertEquals(longText, rows.get(0).get("body").getAsString());
                    }
                } else if (fileType == BulkFileType.CSV) {
                    List<String> lines = Files.readAllLines(Paths.get(filePath), StandardCharsets.UTF_8);
                    Assertions.assertEquals(2, lines.size());
                    List<String> header = Arrays.asList(lines.get(0).split(",", -1));
                    String[] values = lines.get(1).split(",", -1);
                    String body = values[header.indexOf("body")];
                    Assertions.assertEquals(longText, body.substring(1, body.length() - 1));
                } else {
                    final int[] rowsRead = {0};
                    new ParquetReaderUtils() {
                        @Override
                        public void readRecord(GenericData.Record record) {
                            rowsRead[0]++;
                            Assertions.assertEquals(longText, record.get("body").toString());
                        }
                    }.readParquet(filePath);
                    Assertions.assertEquals(1, rowsRead[0]);
                }
            } catch (Exception e) {
                Assertions.fail(e.getMessage());
            }
        }
    }

    @Test
    void testWriteTextFieldsEncodeAsUtf8() {
        CreateCollectionReq.CollectionSchema schema = CreateCollectionReq.CollectionSchema.builder().build();
        schema.addField(AddFieldReq.builder()
                .fieldName("id")
                .dataType(DataType.Int64)
                .isPrimaryKey(true)
                .build());
        schema.addField(AddFieldReq.builder()
                .fieldName("body")
                .dataType(DataType.VarChar)
                .maxLength(128)
                .build());
        String unicodeText = "中文分词 café 🌍";
        JsonObject row = new JsonObject();
        row.addProperty("id", 1L);
        row.addProperty("body", unicodeText);

        for (BulkFileType fileType : Arrays.asList(BulkFileType.JSON, BulkFileType.CSV)) {
            LocalBulkWriterParam param = LocalBulkWriterParam.newBuilder()
                    .withCollectionSchema(schema)
                    .withLocalPath("/tmp/bulk_writer_utf8")
                    .withFileType(fileType)
                    .build();
            try (LocalBulkWriter writer = new LocalBulkWriter(param)) {
                writer.appendRow(row);
                writer.commit(false);
                List<List<String>> batchFiles = writer.getBatchFiles();
                Assertions.assertFalse(batchFiles.isEmpty());
                String filePath = batchFiles.get(0).get(0);
                byte[] fileBytes = java.nio.file.Files.readAllBytes(Paths.get(filePath));
                Assertions.assertTrue(new String(fileBytes, StandardCharsets.UTF_8).contains(unicodeText),
                        "Exported " + fileType + " file must be UTF-8 encoded");
            } catch (Exception e) {
                Assertions.fail(e.getMessage());
            }
        }
    }

    @Test
    void testWriteTextFieldsWithV1Schema() {
        CollectionSchemaParam schema = CollectionSchemaParam.newBuilder()
                .withFieldTypes(Arrays.asList(
                        FieldType.newBuilder()
                                .withName("id")
                                .withDataType(io.milvus.grpc.DataType.Int64)
                                .withPrimaryKey(true)
                                .build(),
                        FieldType.newBuilder()
                                .withName("body")
                                .withDataType(io.milvus.grpc.DataType.Text)
                                .build()))
                .build();
        LocalBulkWriterParam param = LocalBulkWriterParam.newBuilder()
                .withCollectionSchema(schema)
                .withLocalPath("/tmp/bulk_writer_text_v1")
                .withFileType(BulkFileType.JSON)
                .build();

        String longText = String.join("", Collections.nCopies(1024, "text"));
        JsonObject row = new JsonObject();
        row.addProperty("id", 1L);
        row.addProperty("body", longText);

        try (LocalBulkWriter writer = new LocalBulkWriter(param)) {
            writer.appendRow(row);
            writer.commit(false);
            String filePath = writer.getBatchFiles().get(0).get(0);
            try (Reader reader = Files.newBufferedReader(Paths.get(filePath), StandardCharsets.UTF_8)) {
                List<JsonObject> rows = new Gson().fromJson(reader,
                        new TypeToken<List<JsonObject>>() {
                        }.getType());
                Assertions.assertEquals(1, rows.size());
                Assertions.assertEquals(longText, rows.get(0).get("body").getAsString());
            }
        } catch (Exception e) {
            Assertions.fail(e.getMessage());
        }
    }

    private static void compareJsonArray(JsonElement j1, JsonElement j2, DataType dt) {
        if (j1.isJsonNull()) {
            Assertions.assertTrue(j2.isJsonNull());
            return;
        }
        Assertions.assertTrue(j1.isJsonArray());
        Assertions.assertTrue(j2.isJsonArray());
        List<JsonElement> a1 = j1.getAsJsonArray().asList();
        List<JsonElement> a2 = j2.getAsJsonArray().asList();
        Assertions.assertEquals(a1.size(), a2.size());
        for (int i = 0; i < a1.size(); i++) {
            switch (dt) {
                case Bool:
                    Assertions.assertEquals(a1.get(i).getAsBoolean(), a2.get(i).getAsBoolean());
                    break;
                case Int8:
                case Int16:
                case Int32:
                    Assertions.assertEquals(a1.get(i).getAsInt(), a2.get(i).getAsInt());
                    break;
                case Float:
                    Assertions.assertEquals(a1.get(i).getAsFloat(), a2.get(i).getAsFloat());
                    break;
                case Double:
                    Assertions.assertEquals(a1.get(i).getAsDouble(), a2.get(i).getAsDouble());
                    break;
                case VarChar:
                case Text:
                    Assertions.assertEquals(a1.get(i).getAsString(), a2.get(i).getAsString());
                default:
                    Assertions.assertEquals(a1.get(i), a2.get(i));
                    break;
            }
        }
    }

    private static DataType structVectorElementType(String fieldName) {
        switch (fieldName) {
            case "st_float_vector":
                return DataType.Float;
            case "st_binary_vector":
            case "st_int8_vector":
                return DataType.Int32;
            default:
                return null;
        }
    }

    private static List<Float> decodeFloat16JsonArray(JsonElement element, boolean bfloat16) {
        List<JsonElement> values = element.getAsJsonArray().asList();
        ByteBuffer buffer = ByteBuffer.allocate(values.size()).order(ByteOrder.LITTLE_ENDIAN);
        for (JsonElement value : values) {
            buffer.put((byte) value.getAsInt());
        }
        return bfloat16 ? Float16Utils.bf16BufferToVector(buffer) : Float16Utils.fp16BufferToVector(buffer);
    }

    private static int expectedParquetByteValue(JsonElement element, boolean signed) {
        int value = element.getAsInt();
        return (byte) value;
    }

    private static void verifyParquetVectorElements(JsonElement expectedElement, Object readValue, DataType vectorType) {
        Assertions.assertInstanceOf(List.class, readValue);
        List<?> readArr = (List<?>) readValue;
        List<JsonElement> expectedArr = expectedElement.getAsJsonArray().asList();
        Assertions.assertEquals(expectedArr.size(), readArr.size());
        for (int i = 0; i < readArr.size(); i++) {
            Object element = ((GenericData.Record) readArr.get(i)).get("element");
            switch (vectorType) {
                case FloatVector:
                    Assertions.assertEquals(expectedArr.get(i).getAsFloat(), element);
                    break;
                case BinaryVector:
                case Float16Vector:
                case BFloat16Vector:
                    Assertions.assertEquals(expectedParquetByteValue(expectedArr.get(i), false), ((Number) element).intValue());
                    break;
                case Int8Vector:
                    Assertions.assertEquals(expectedParquetByteValue(expectedArr.get(i), true), ((Number) element).intValue());
                    break;
                default:
                    Assertions.fail("Unsupported vector type for parquet verification");
                    break;
            }
        }
    }

    private static void compareStructVectorJson(JsonElement expected, JsonElement actual, String fieldName) {
        if (fieldName.equals("st_float16_vector")) {
            compareFloatLists(decodeFloat16JsonArray(expected, false), actual.getAsJsonArray().asList());
            return;
        }
        if (fieldName.equals("st_bfloat16_vector")) {
            compareFloatLists(decodeFloat16JsonArray(expected, true), actual.getAsJsonArray().asList());
            return;
        }
        DataType elementType = structVectorElementType(fieldName);
        if (elementType == null) {
            Assertions.fail("Unsupported struct vector field");
        }
        compareJsonArray(expected, actual, elementType);
    }

    private static void compareFloatLists(List<Float> expected, List<JsonElement> actual) {
        Assertions.assertEquals(expected.size(), actual.size());
        for (int i = 0; i < expected.size(); i++) {
            Assertions.assertEquals(expected.get(i), actual.get(i).getAsFloat());
        }
    }

    private static void compareFloatLists(List<Float> expected, JsonArray actual) {
        compareFloatLists(expected, actual.asList());
    }

    private static void compareFloatLists(List<Float> expected, JsonElement actual) {
        compareFloatLists(expected, actual.getAsJsonArray());
    }

    private static void compareStructVectorCsv(JsonElement expected, JsonElement actual, String fieldName) {
        if (fieldName.equals("st_float16_vector")) {
            compareFloatLists(decodeFloat16JsonArray(expected, false), actual.getAsJsonArray());
            return;
        }
        if (fieldName.equals("st_bfloat16_vector")) {
            compareFloatLists(decodeFloat16JsonArray(expected, true), actual.getAsJsonArray());
            return;
        }
        compareStructVectorJson(expected, actual, fieldName);
    }

    @Test
    void testWriteJson() {
        try {
            final boolean autoID = true;
            final boolean enableDynamicField = true;
            final int row_count = 10;
            CreateCollectionReq.CollectionSchema schemaV2 = buildV2Schema(enableDynamicField, autoID);
            LocalBulkWriterParam bulkWriterParam = LocalBulkWriterParam.newBuilder()
                    .withCollectionSchema(schemaV2)
                    .withLocalPath("/tmp/bulk_writer")
                    .withFileType(BulkFileType.JSON)
                    .build();
            LocalBulkWriter localBulkWriter = new LocalBulkWriter(bulkWriterParam);
            List<JsonObject> rows = buildData(row_count, enableDynamicField, autoID);
            writeData(localBulkWriter, rows);

            System.out.printf("%s rows appends%n", localBulkWriter.getTotalRowCount());
            localBulkWriter.commit(false);
            List<List<String>> filePaths = localBulkWriter.getBatchFiles();
            System.out.println(filePaths);
            Assertions.assertEquals(1, filePaths.size());
            Assertions.assertEquals(1, filePaths.get(0).size());

            Gson gson = new Gson();
            Reader reader = Files.newBufferedReader(Paths.get(filePaths.get(0).get(0)), StandardCharsets.UTF_8);
            List<JsonObject> lines = gson.fromJson(reader, new TypeToken<List<JsonObject>>() {
            }.getType());
            Assertions.assertEquals(row_count, lines.size());
            for (int i = 0; i < lines.size(); i++) {
                JsonObject expectedDict = rows.get(i);
                JsonObject readDict = lines.get(i);
                Assertions.assertTrue(readDict.has(Constant.DYNAMIC_FIELD_NAME));
                Assertions.assertTrue(expectedDict.keySet().size() == readDict.keySet().size() ||
                        expectedDict.keySet().size() + 1 == readDict.keySet().size());
                for (String key : readDict.keySet()) {
                    if (key.equals(Constant.DYNAMIC_FIELD_NAME)) {
                        continue;
                    }

                    JsonElement expectVal = expectedDict.get(key);
                    JsonElement readVal = readDict.get(key);
                    if (key.equals("sparse_vector_field")) {
                        JsonObject expectSparse = (JsonObject) expectVal;
                        JsonObject readSparse = (JsonObject) readVal;
                        Assertions.assertEquals(expectSparse.keySet().size(), readSparse.keySet().size());
                        for (String id : expectSparse.keySet()) {
                            Assertions.assertTrue(readSparse.has(id));
                            Assertions.assertEquals(expectSparse.get(id).getAsFloat(), readSparse.get(id).getAsFloat());
                        }
                    } else if (key.equals("float_vector_field") || key.equals("arr_float_field")) {
                        compareJsonArray(expectVal, readVal, DataType.Float);
                    } else if (key.equals("json_field")) {
                        if (expectVal.isJsonNull()) {
                            Assertions.assertTrue(readVal.isJsonNull());
                        } else {
                            String str = expectVal.toString();
                            Assertions.assertEquals(str, readVal.getAsString());
                        }
                    } else if (key.equals("arr_varchar_field")) {
                        compareJsonArray(expectVal, readVal, DataType.VarChar);
                    } else if (key.equals("struct_field")) {
                        JsonArray expectStructs = (JsonArray) expectVal;
                        JsonArray readStructs = (JsonArray) readVal;
                        Assertions.assertEquals(expectStructs.size(), readStructs.size());
                        for (int k = 0; k < expectStructs.size(); k++) {
                            JsonObject expectStruct = (JsonObject) expectStructs.get(k);
                            JsonObject readStruct = (JsonObject) readStructs.get(k);
                            Assertions.assertEquals(expectStruct.keySet().size(), readStruct.keySet().size());
                            for (String id : expectStruct.keySet()) {
                                Assertions.assertTrue(readStruct.has(id));
                                if (id.startsWith("st_") && id.endsWith("_vector")) {
                                    compareStructVectorJson(expectStruct.get(id), readStruct.get(id), id);
                                } else {
                                    Assertions.assertEquals(expectStruct.get(id), readStruct.get(id));
                                }
                            }
                        }
                    } else {
                        Assertions.assertEquals(expectVal, readVal);
                    }
                }
            }
        } catch (Exception e) {
            Assertions.fail(e.getMessage());
        }
    }

    @Test
    void testWriteCSV() {
        try {
            final boolean autoID = true;
            final boolean enableDynamicField = true;
            final int row_count = 10;
            final String nullKey = "XXX";
            CreateCollectionReq.CollectionSchema schemaV2 = buildV2Schema(enableDynamicField, autoID);
            LocalBulkWriterParam bulkWriterParam = LocalBulkWriterParam.newBuilder()
                    .withCollectionSchema(schemaV2)
                    .withLocalPath("/tmp/bulk_writer")
                    .withFileType(BulkFileType.CSV)
                    .withConfig("sep", "|")
                    .withConfig("nullkey", nullKey)
                    .build();
            LocalBulkWriter localBulkWriter = new LocalBulkWriter(bulkWriterParam);
            List<JsonObject> rows = buildData(row_count, enableDynamicField, autoID);
            writeData(localBulkWriter, rows);

            System.out.printf("%s rows appends%n", localBulkWriter.getTotalRowCount());
            localBulkWriter.commit(false);
            List<List<String>> filePaths = localBulkWriter.getBatchFiles();
            System.out.println(filePaths);
            Assertions.assertEquals(1, filePaths.size());
            Assertions.assertEquals(1, filePaths.get(0).size());

            try (BufferedReader br = Files.newBufferedReader(Paths.get(filePaths.get(0).get(0)), StandardCharsets.UTF_8)) {
                String line;
                List<String> header = new ArrayList<>();
                int num_line = 0;
                while ((line = br.readLine()) != null) {
                    if (header.isEmpty()) {
                        header = Arrays.asList(line.split("\\|"));
                        Assertions.assertTrue(header.contains(Constant.DYNAMIC_FIELD_NAME));
                        continue;
                    }
                    JsonObject expectedRow = rows.get(num_line++);
                    String[] values = line.split("\\|");
                    Assertions.assertTrue(values.length == expectedRow.size() || values.length == expectedRow.size() + 1);
                    for (int i = 0; i < header.size(); i++) {
                        String field = header.get(i);
                        if (field.equals(Constant.DYNAMIC_FIELD_NAME)) {
                            continue;
                        }

                        Assertions.assertTrue(expectedRow.has(field));
                        JsonElement expectEle = expectedRow.get(field);
                        String readStr = values[i];
                        if (expectEle.isJsonNull()) {
                            Assertions.assertEquals(String.format("\"%s\"", nullKey), readStr);
                        } else if (expectEle.isJsonArray()) {
                            if (field.equals("struct_field")) {
                                Gson gson = new Gson();
                                readStr = readStr.substring(1, readStr.length() - 1);
                                readStr = readStr.replace("\"\"", "\"");
                                List<JsonObject> readStructs = gson.fromJson(readStr, new TypeToken<List<JsonObject>>() {
                                }.getType());
                                List<JsonElement> expectStructs = expectEle.getAsJsonArray().asList();
                                Assertions.assertEquals(expectStructs.size(), readStructs.size());
                                for (int k = 0; k < expectStructs.size(); k++) {
                                    JsonObject expectStruct = expectStructs.get(k).getAsJsonObject();
                                    JsonObject readStruct = readStructs.get(k);
                                    for (String key : expectStruct.keySet()) {
                                        Assertions.assertTrue(readStruct.has(key));
                                        if (expectStruct.get(key).isJsonArray()) {
                                            Assertions.assertTrue(readStruct.get(key).isJsonArray());
                                            if (key.startsWith("st_") && key.endsWith("_vector")) {
                                                compareStructVectorCsv(expectStruct.get(key), readStruct.get(key), key);
                                            } else {
                                                Assertions.assertEquals(expectStruct.get(key), readStruct.get(key));
                                            }
                                        } else {
                                            Assertions.assertEquals(expectStruct.get(key), readStruct.get(key));
                                        }
                                    }
                                }
                            } else {
                                String expectStr = String.format("\"%s\"", expectEle.getAsJsonArray().toString());
                                readStr = readStr.replace(" ", "");
                                readStr = readStr.replace("\"\"", "\"");
                                Assertions.assertEquals(expectStr, readStr);
                            }
                        } else if (expectEle.isJsonObject()) {
                            String expectStr = String.format("\"%s\"", expectEle.getAsJsonObject().toString());
                            expectStr = expectStr.replace("\"", "\"\"");
                            readStr = String.format("\"%s\"", readStr);
                            Assertions.assertEquals(expectStr, readStr);
                        }
                    }
                }
            } catch (IOException e) {
                e.printStackTrace();
            }
        } catch (Exception e) {
            Assertions.fail(e.getMessage());
        }
    }

    @Test
    void testWriteCSVNullableVectorsUseDefaultNullKey() {
        try {
            LocalBulkWriter localBulkWriter = newNullableVectorCsvWriter(null);
            JsonObject nullRow = buildNullableVectorRow(1, true);
            JsonObject valueRow = buildNullableVectorRow(2, false);
            localBulkWriter.appendRow(nullRow);
            localBulkWriter.appendRow(valueRow);
            localBulkWriter.commit(false);

            List<String> lines = Files.readAllLines(Paths.get(localBulkWriter.getBatchFiles().get(0).get(0)), StandardCharsets.UTF_8);
            Assertions.assertEquals(3, lines.size());
            Map<String, String> nullValues = readPipeDelimitedRow(lines.get(0), lines.get(1));
            Map<String, String> valueValues = readPipeDelimitedRow(lines.get(0), lines.get(2));

            for (String field : NULLABLE_VECTOR_FIELDS) {
                Assertions.assertEquals("", nullValues.get(field));
                Assertions.assertNotEquals("null", stripCsvQuotes(valueValues.get(field)));
                Assertions.assertNotEquals("\"null\"", valueValues.get(field));
            }
            Assertions.assertEquals("[1.0,2.0,3.0,4.0]", stripCsvQuotes(valueValues.get("float_vector")));
            Assertions.assertEquals("[1]", stripCsvQuotes(valueValues.get("binary_vector")));
            Assertions.assertEquals("{\"1\":0.5}", stripCsvQuotes(valueValues.get("sparse_vector")));
            Assertions.assertEquals("[1.0,2.0,3.0,4.0]", stripCsvQuotes(valueValues.get("float16_vector")));
            Assertions.assertEquals("[1.0,2.0,3.0,4.0]", stripCsvQuotes(valueValues.get("bfloat16_vector")));
            Assertions.assertEquals("[1,2,3,4]", stripCsvQuotes(valueValues.get("int8_vector")));
        } catch (Exception e) {
            Assertions.fail(e.getMessage());
        }
    }

    @Test
    void testWriteCSVNullableVectorsUseCustomNullKey() {
        try {
            final String nullKey = "NULL";
            LocalBulkWriter localBulkWriter = newNullableVectorCsvWriter(nullKey);
            localBulkWriter.appendRow(buildNullableVectorRow(1, true));
            localBulkWriter.commit(false);

            List<String> lines = Files.readAllLines(Paths.get(localBulkWriter.getBatchFiles().get(0).get(0)), StandardCharsets.UTF_8);
            Assertions.assertEquals(2, lines.size());
            Map<String, String> nullValues = readPipeDelimitedRow(lines.get(0), lines.get(1));

            for (String field : NULLABLE_VECTOR_FIELDS) {
                Assertions.assertEquals(String.format("\"%s\"", nullKey), nullValues.get(field));
            }
        } catch (Exception e) {
            Assertions.fail(e.getMessage());
        }
    }

    @Test
    void testWriteCSVKeepsQuotesInValues() {
        CreateCollectionReq.CollectionSchema schema = CreateCollectionReq.CollectionSchema.builder()
                .build();
        schema.addField(AddFieldReq.builder()
                .fieldName("id")
                .dataType(DataType.Int64)
                .isPrimaryKey(true)
                .build());
        schema.addField(AddFieldReq.builder()
                .fieldName("text")
                .dataType(DataType.VarChar)
                .maxLength(64)
                .build());
        schema.addField(AddFieldReq.builder()
                .fieldName("meta")
                .dataType(DataType.JSON)
                .build());

        List<String> texts = Arrays.asList("\"quoted\"", "back\\\"slash");
        List<JsonElement> metas = Arrays.asList(
                JsonParser.parseString("{\"key\":\"a\\\"b\"}"),
                new JsonPrimitive("plain"));

        LocalBulkWriterParam param = LocalBulkWriterParam.newBuilder()
                .withCollectionSchema(schema)
                .withLocalPath("/tmp/bulk_writer_csv_quotes")
                .withFileType(BulkFileType.CSV)
                .withConfig("sep", "|")
                .build();
        try (LocalBulkWriter writer = new LocalBulkWriter(param)) {
            for (int i = 0; i < texts.size(); i++) {
                JsonObject row = new JsonObject();
                row.addProperty("id", i);
                row.addProperty("text", texts.get(i));
                row.add("meta", metas.get(i));
                writer.appendRow(row);
            }
            writer.commit(false);

            List<String> lines = Files.readAllLines(Paths.get(writer.getBatchFiles().get(0).get(0)), StandardCharsets.UTF_8);
            Assertions.assertEquals(3, lines.size());
            for (int i = 0; i < texts.size(); i++) {
                Map<String, String> values = readPipeDelimitedRow(lines.get(0), lines.get(i + 1));
                Assertions.assertEquals(texts.get(i), stripCsvQuotes(values.get("text")));
                Assertions.assertEquals(metas.get(i), JsonParser.parseString(stripCsvQuotes(values.get("meta"))));
            }
        } catch (Exception e) {
            Assertions.fail(e.getMessage());
        }
    }

    private static LocalBulkWriter newNullableVectorCsvWriter(String nullKey) throws IOException {
        LocalBulkWriterParam.Builder builder = LocalBulkWriterParam.newBuilder()
                .withCollectionSchema(buildNullableVectorSchema())
                .withLocalPath("/tmp/bulk_writer")
                .withFileType(BulkFileType.CSV)
                .withConfig("sep", "|");
        if (nullKey != null) {
            builder.withConfig("nullkey", nullKey);
        }
        return new LocalBulkWriter(builder.build());
    }

    private static CreateCollectionReq.CollectionSchema buildNullableVectorSchema() {
        CreateCollectionReq.CollectionSchema schema = CreateCollectionReq.CollectionSchema.builder()
                .build();
        schema.addField(AddFieldReq.builder()
                .fieldName("id")
                .dataType(DataType.Int64)
                .isPrimaryKey(true)
                .build());
        schema.addField(AddFieldReq.builder()
                .fieldName("float_vector")
                .dataType(DataType.FloatVector)
                .dimension(4)
                .isNullable(true)
                .build());
        schema.addField(AddFieldReq.builder()
                .fieldName("binary_vector")
                .dataType(DataType.BinaryVector)
                .dimension(8)
                .isNullable(true)
                .build());
        schema.addField(AddFieldReq.builder()
                .fieldName("sparse_vector")
                .dataType(DataType.SparseFloatVector)
                .isNullable(true)
                .build());
        schema.addField(AddFieldReq.builder()
                .fieldName("float16_vector")
                .dataType(DataType.Float16Vector)
                .dimension(4)
                .isNullable(true)
                .build());
        schema.addField(AddFieldReq.builder()
                .fieldName("bfloat16_vector")
                .dataType(DataType.BFloat16Vector)
                .dimension(4)
                .isNullable(true)
                .build());
        schema.addField(AddFieldReq.builder()
                .fieldName("int8_vector")
                .dataType(DataType.Int8Vector)
                .dimension(4)
                .isNullable(true)
                .build());
        return schema;
    }

    private static JsonObject buildNullableVectorRow(long id, boolean allNull) {
        JsonObject row = new JsonObject();
        row.addProperty("id", id);
        if (allNull) {
            for (String field : NULLABLE_VECTOR_FIELDS) {
                row.add(field, JsonNull.INSTANCE);
            }
            return row;
        }

        List<Float> vector = Arrays.asList(1.0f, 2.0f, 3.0f, 4.0f);
        SortedMap<Long, Float> sparse = new TreeMap<>();
        sparse.put(1L, 0.5f);
        row.add("float_vector", JsonUtils.toJsonTree(vector));
        row.add("binary_vector", JsonUtils.toJsonTree(new byte[]{1}));
        row.add("sparse_vector", JsonUtils.toJsonTree(sparse));
        row.add("float16_vector", JsonUtils.toJsonTree(Float16Utils.f32VectorToFp16Buffer(vector).array()));
        row.add("bfloat16_vector", JsonUtils.toJsonTree(Float16Utils.f32VectorToBf16Buffer(vector).array()));
        row.add("int8_vector", JsonUtils.toJsonTree(new byte[]{1, 2, 3, 4}));
        return row;
    }

    private static Map<String, String> readPipeDelimitedRow(String headerLine, String rowLine) {
        String[] headers = headerLine.split("\\|", -1);
        String[] values = rowLine.split("\\|", -1);
        Assertions.assertEquals(headers.length, values.length);

        Map<String, String> row = new HashMap<>();
        for (int i = 0; i < headers.length; i++) {
            row.put(headers[i], values[i]);
        }
        return row;
    }

    private static String stripCsvQuotes(String value) {
        if (value.startsWith("\"") && value.endsWith("\"")) {
            return value.substring(1, value.length() - 1).replace("\"\"", "\"");
        }
        return value;
    }

    private static void verifyJsonString(String s1, String s2) {
        String ss1 = s1.replace("\\\"", "\"").replaceAll("^\"|\"$", "");
        String ss2 = s2.replace("\\\"", "\"").replaceAll("^\"|\"$", "");
        Assertions.assertEquals(ss1, ss2);
    }

    private static void verifyElement(DataType dtype, JsonElement element, Object obj) {
        switch (dtype) {
            case Bool:
                Assertions.assertEquals(element.getAsBoolean(), obj);
                break;
            case Int8:
            case Int16:
            case Int32:
                Assertions.assertEquals(element.getAsInt(), obj);
                break;
            case Int64:
                Assertions.assertEquals(element.getAsLong(), obj);
                break;
            case Float:
                Assertions.assertEquals(element.getAsFloat(), obj);
                break;
            case Double:
                Assertions.assertEquals(element.getAsDouble(), obj);
                break;
            case VarChar:
            case Geometry:
            case Timestamptz:
            case JSON:
                verifyJsonString(element.getAsString(), ((Utf8) obj).toString());
                break;
            case SparseFloatVector:
                verifyJsonString(element.toString(), ((Utf8) obj).toString());
                break;
            default:
                break;
        }
    }

    private static void verifyParquetRow(CreateCollectionReq.CollectionSchema schema, List<JsonObject> originalData, GenericData.Record readRow) {
        long id = (long) readRow.get("id");
        JsonObject expectedRow = originalData.get((int) id);
        List<CreateCollectionReq.FieldSchema> fieldsList = schema.getFieldSchemaList();
        for (CreateCollectionReq.FieldSchema field : fieldsList) {
            String fieldName = field.getName();
            Object readValue = readRow.get(fieldName);
            JsonElement expectedEle = expectedRow.get(fieldName);
            if (readValue == null) {
                if (field.getIsNullable()) {
                    Assertions.assertTrue(expectedEle.isJsonNull());
                    continue;
                }
            } else if (expectedEle.isJsonNull()) {
                if (field.getDefaultValue() != null) {
                    expectedEle = constructJsonPrimitive(field.getDefaultValue());
                }
            }

            DataType dtype = field.getDataType();
            switch (dtype) {
                case Array:
                    if (!(readValue instanceof List)) {
                        Assertions.fail("Array field type unmatched");
                    }
                    List<JsonElement> jsonArr = expectedEle.getAsJsonArray().asList();
                    List<GenericData.Record> objArr = (List<GenericData.Record>) readValue;
                    if (jsonArr.size() != objArr.size()) {
                        Assertions.fail("Array field length unmatched");
                    }
                    DataType elementType = field.getElementType();
                    for (int i = 0; i < jsonArr.size(); i++) {
                        GenericData.Record value = objArr.get(i);
                        verifyElement(elementType, jsonArr.get(i), value.get("element"));
                    }
                    break;
                case FloatVector:
                case BinaryVector:
                case Float16Vector:
                case BFloat16Vector:
                case Int8Vector:
                    verifyParquetVectorElements(expectedEle, readValue, dtype);
                    break;
                default:
                    verifyElement(dtype, expectedEle, readValue);
                    break;
            }
        }

        List<CreateCollectionReq.StructFieldSchema> structList = schema.getStructFields();
        for (CreateCollectionReq.StructFieldSchema struct : structList) {
            String fieldName = struct.getName();
            Object readValue = readRow.get(fieldName);
            Assertions.assertInstanceOf(List.class, readValue);
            List<?> readStructs = (List<?>) readValue;
            JsonElement expectedEle = expectedRow.get(fieldName);
            Assertions.assertNotNull(expectedEle);
            JsonArray jsonArr = expectedEle.getAsJsonArray();
            Assertions.assertNotNull(jsonArr);
            List<JsonElement> jsonList = jsonArr.asList();
            Assertions.assertEquals(jsonList.size(), readStructs.size());

            for (int i = 0; i < jsonList.size(); i++) {
                JsonObject expectedDict = (JsonObject) jsonList.get(i);
                GenericData.Record readDict = (GenericData.Record) readStructs.get(i);
                readDict = (GenericData.Record) readDict.get("element");
                for (String key : expectedDict.keySet()) {
                    Assertions.assertTrue(readDict.hasField(key));
                }

                Object expectedVal = expectedDict.get("st_bool").getAsBoolean();
                Object readVal = readDict.get("st_bool");
                Assertions.assertEquals(expectedVal, readVal);

                expectedVal = expectedDict.get("st_int8").getAsInt();
                readVal = readDict.get("st_int8");
                Assertions.assertEquals(expectedVal, readVal);

                expectedVal = expectedDict.get("st_int16").getAsInt();
                readVal = readDict.get("st_int16");
                Assertions.assertEquals(expectedVal, readVal);

                expectedVal = expectedDict.get("st_int32").getAsInt();
                readVal = readDict.get("st_int32");
                Assertions.assertEquals(expectedVal, readVal);

                expectedVal = expectedDict.get("st_int64").getAsLong();
                readVal = readDict.get("st_int64");
                Assertions.assertEquals(expectedVal, readVal);

                expectedVal = expectedDict.get("st_float").getAsFloat();
                readVal = readDict.get("st_float");
                Assertions.assertEquals(expectedVal, readVal);

                expectedVal = expectedDict.get("st_double").getAsDouble();
                readVal = readDict.get("st_double");
                Assertions.assertEquals(expectedVal, readVal);

                expectedVal = expectedDict.get("st_string").getAsString();
                Utf8 utf = (Utf8) readDict.get("st_string");
                String decodedString = new String(utf.getBytes(), StandardCharsets.UTF_8);
                Assertions.assertEquals(expectedVal, decodedString);

                verifyParquetVectorElements(expectedDict.get("st_float_vector"), readDict.get("st_float_vector"), DataType.FloatVector);
                verifyParquetVectorElements(expectedDict.get("st_binary_vector"), readDict.get("st_binary_vector"), DataType.BinaryVector);
                verifyParquetVectorElements(expectedDict.get("st_float16_vector"), readDict.get("st_float16_vector"), DataType.Float16Vector);
                verifyParquetVectorElements(expectedDict.get("st_bfloat16_vector"), readDict.get("st_bfloat16_vector"), DataType.BFloat16Vector);
                verifyParquetVectorElements(expectedDict.get("st_int8_vector"), readDict.get("st_int8_vector"), DataType.Int8Vector);
            }
        }
        System.out.printf("The row of id=%d is correct%n", id);
    }

    @Test
    public void testWriteParquet() {
        // collection schema
        final boolean autoID = false;
        final boolean enableDynamicField = false;
        final int rowCount = 10;
        CreateCollectionReq.CollectionSchema schemaV2 = buildV2Schema(enableDynamicField, autoID);

        // local bulkwriter
        LocalBulkWriterParam writerParam = LocalBulkWriterParam.newBuilder()
                .withCollectionSchema(schemaV2)
                .withLocalPath("/tmp/bulk_writer")
                .withFileType(BulkFileType.PARQUET)
                .withChunkSize(100 * 1024)
                .build();

        List<JsonObject> originalData = new ArrayList<>();
        List<List<String>> batchFiles = new ArrayList<>();
        try (LocalBulkWriter bulkWriter = new LocalBulkWriter(writerParam)) {
            originalData = buildData(rowCount, enableDynamicField, autoID);
            writeData(bulkWriter, originalData);

            bulkWriter.commit(false);
            List<List<String>> files = bulkWriter.getBatchFiles();
            System.out.printf("LocalBulkWriter done! output local files: %s%n", files);
            Assertions.assertEquals(1, files.size());
            Assertions.assertEquals(1, files.get(0).size());
            batchFiles.addAll(files);
        } catch (Exception e) {
            System.out.println("LocalBulkWriter catch exception: " + e);
            e.printStackTrace();
            Assertions.fail();
        }

        // verify data from the parquet file
        try {
            final int[] counter = {0};
            for (List<String> files : batchFiles) {
                List<JsonObject> finalOriginalData = originalData;
                new ParquetReaderUtils() {
                    @Override
                    public void readRecord(GenericData.Record record) {
                        counter[0]++;
                        verifyParquetRow(schemaV2, finalOriginalData, record);
                    }
                }.readParquet(files.get(0));
            }
            Assertions.assertEquals(rowCount, counter[0]);
        } catch (Exception e) {
            System.out.println("Verify parquet file catch exception: " + e);
            Assertions.fail();
        }
    }

    @Test
    void testWriteParquetNullStructRowRoundTrip() {
        // write a null struct row to Parquet and verify the file can be read back without
        // corrupting the payload index; the null row is written as an absent list value
        CreateCollectionReq.CollectionSchema schemaV2 = CreateCollectionReq.CollectionSchema.builder()
                .enableDynamicField(false)
                .build();
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("id")
                .dataType(DataType.Int64)
                .isPrimaryKey(true)
                .build());
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("clips")
                .dataType(DataType.Array)
                .elementType(DataType.Struct)
                .maxCapacity(10)
                .addStructField(AddFieldReq.builder()
                        .fieldName("score")
                        .dataType(DataType.Int64)
                        .build())
                .build());
        schemaV2.getStructFields().get(0).setNullable(true);

        LocalBulkWriterParam writerParam = LocalBulkWriterParam.newBuilder()
                .withCollectionSchema(schemaV2)
                .withLocalPath("/tmp/bulk_writer_parquet_null_struct")
                .withFileType(BulkFileType.PARQUET)
                .build();

        JsonObject nullRow = new JsonObject();
        nullRow.addProperty("id", 1L);
        nullRow.add("clips", JsonNull.INSTANCE);

        List<List<String>> batchFiles = new ArrayList<>();
        try (LocalBulkWriter bulkWriter = new LocalBulkWriter(writerParam)) {
            bulkWriter.appendRow(nullRow);
            bulkWriter.commit(false);
            batchFiles.addAll(bulkWriter.getBatchFiles());
        } catch (Exception e) {
            Assertions.fail(e.getMessage());
        }
        Assertions.assertEquals(1, batchFiles.size());
        Assertions.assertEquals(1, batchFiles.get(0).size());

        // reading the Parquet file back must succeed and preserve the row
        try {
            final int[] counter = {0};
            new ParquetReaderUtils() {
                @Override
                public void readRecord(GenericData.Record record) {
                    counter[0]++;
                    Assertions.assertEquals(1L, ((Long) record.get("id")));
                    // the null struct row is written as an absent list value and must read
                    // back as a null clips field
                    Assertions.assertNull(record.get("clips"));
                }
            }.readParquet(batchFiles.get(0).get(0));
            Assertions.assertEquals(1, counter[0]);
        } catch (Exception e) {
            Assertions.fail("read back failed: " + e.getMessage());
        }
    }

    @Test
    void testWriteParquetStructArrayPreservesEmptyNullAndVectorElements() throws Exception {
        for (boolean nullable : Arrays.asList(false, true)) {
            CreateCollectionReq.CollectionSchema schema = CreateCollectionReq.CollectionSchema.builder()
                    .enableDynamicField(false).build();
            schema.addField(AddFieldReq.builder().fieldName("id").dataType(DataType.Int64)
                    .isPrimaryKey(true).build());
            schema.addField(AddFieldReq.builder().fieldName("objects").dataType(DataType.Array)
                    .elementType(DataType.Struct).maxCapacity(8)
                    .addStructField(AddFieldReq.builder().fieldName("embedding")
                            .dataType(DataType.FloatVector).dimension(2).isNullable(true).build())
                    .build());
            schema.getStructFields().get(0).setNullable(nullable);
            List<JsonObject> rows = new ArrayList<>();
            if (nullable) {
                rows.add(JsonParser.parseString("{\"id\":1,\"objects\":null}").getAsJsonObject());
            }
            rows.add(JsonParser.parseString("{\"id\":2,\"objects\":[]}").getAsJsonObject());
            rows.add(JsonParser.parseString("{\"id\":3,\"objects\":[{\"embedding\":[1,2]}]}").getAsJsonObject());
            rows.add(JsonParser.parseString("{\"id\":4,\"objects\":[{\"embedding\":null}]}").getAsJsonObject());
            rows.add(JsonParser.parseString("{\"id\":5,\"objects\":[{\"embedding\":[1,2]},"
                    + "{\"embedding\":null},{\"embedding\":[3,4]}]}").getAsJsonObject());
            rows.add(JsonParser.parseString("{\"id\":6,\"objects\":[{}]}").getAsJsonObject());
            Map<Long, JsonObject> expected = new HashMap<>();
            for (JsonObject row : rows) {
                expected.put(row.get("id").getAsLong(), row);
            }
            LocalBulkWriterParam param = LocalBulkWriterParam.newBuilder().withCollectionSchema(schema)
                    .withLocalPath("/tmp/bulk_writer_parquet_struct_empty")
                    .withFileType(BulkFileType.PARQUET).build();
            List<List<String>> files = new ArrayList<>();
            try (LocalBulkWriter writer = new LocalBulkWriter(param)) {
                for (JsonObject row : rows) {
                    writer.appendRow(row);
                }
                writer.commit(false);
                files.addAll(writer.getBatchFiles());
            }
            Assertions.assertEquals(1, files.size());
            final int[] count = {0};
            new ParquetReaderUtils() {
                @Override
                public void readRecord(GenericData.Record record) {
                    count[0]++;
                    JsonElement input = expected.get((Long) record.get("id")).get("objects");
                    if (input.isJsonNull()) {
                        Assertions.assertNull(record.get("objects"));
                        return;
                    }
                    List<?> actual = (List<?>) record.get("objects");
                    Assertions.assertNotNull(actual);
                    Assertions.assertEquals(input.getAsJsonArray().size(), actual.size(),
                            "An empty Struct array must not become a one-element null array");
                    for (int i = 0; i < actual.size(); i++) {
                        GenericData.Record element = (GenericData.Record)
                                ((GenericData.Record) actual.get(i)).get("element");
                        Assertions.assertNotNull(element, "Nullable children must not null out the Struct element");
                        JsonElement vector = input.getAsJsonArray().get(i).getAsJsonObject().get("embedding");
                        if (vector == null || vector.isJsonNull()) {
                            Assertions.assertNull(element.get("embedding"));
                        } else {
                            List<?> values = (List<?>) element.get("embedding");
                            Assertions.assertEquals(vector.getAsJsonArray().size(), values.size());
                            for (int j = 0; j < values.size(); j++) {
                                Assertions.assertEquals(vector.getAsJsonArray().get(j).getAsFloat(),
                                        ((GenericData.Record) values.get(j)).get("element"));
                            }
                        }
                    }
                }
            }.readParquet(files.get(0).get(0));
            Assertions.assertEquals(rows.size(), count[0]);
        }
    }

    @Test
    void testWriteParquetNullElementsAndNullableSubFieldRoundTrip() {
        // a struct element with a null nullable sub-field and a nested array holding a null
        // element ([1, null, 2]); the Parquet encoding must preserve the array length and
        // element positions so the read-back matches the input
        CreateCollectionReq.CollectionSchema schemaV2 = CreateCollectionReq.CollectionSchema.builder()
                .enableDynamicField(false)
                .build();
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("id")
                .dataType(DataType.Int64)
                .isPrimaryKey(true)
                .build());
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("clips")
                .dataType(DataType.Array)
                .elementType(DataType.Struct)
                .maxCapacity(10)
                .addStructField(AddFieldReq.builder()
                        .fieldName("score")
                        .dataType(DataType.Int64)
                        .isNullable(true)
                        .build())
                .addStructField(AddFieldReq.builder()
                        .fieldName("marks")
                        .dataType(DataType.Array)
                        .elementType(DataType.Int64)
                        .maxCapacity(8)
                        .isNullable(true)
                        .elementNullable(true)
                        .build())
                .build());

        LocalBulkWriterParam writerParam = LocalBulkWriterParam.newBuilder()
                .withCollectionSchema(schemaV2)
                .withLocalPath("/tmp/bulk_writer_parquet_null_elements")
                .withFileType(BulkFileType.PARQUET)
                .build();

        JsonObject row = new JsonObject();
        row.addProperty("id", 1L);
        JsonArray clipsArray = new JsonArray();
        JsonObject struct = new JsonObject();
        struct.add("score", JsonNull.INSTANCE);
        JsonArray marks = new JsonArray();
        marks.add(1L);
        marks.add(JsonNull.INSTANCE);
        marks.add(2L);
        struct.add("marks", marks);
        clipsArray.add(struct);
        row.add("clips", clipsArray);

        List<List<String>> batchFiles = new ArrayList<>();
        try (LocalBulkWriter bulkWriter = new LocalBulkWriter(writerParam)) {
            bulkWriter.appendRow(row);
            bulkWriter.commit(false);
            batchFiles.addAll(bulkWriter.getBatchFiles());
        } catch (Exception e) {
            Assertions.fail(e.getMessage());
        }
        Assertions.assertEquals(1, batchFiles.size());
        Assertions.assertEquals(1, batchFiles.get(0).size());

        try {
            final int[] counter = {0};
            new ParquetReaderUtils() {
                @Override
                public void readRecord(GenericData.Record record) {
                    counter[0]++;
                    Assertions.assertEquals(1L, ((Long) record.get("id")));
                    List<?> clips = (List<?>) record.get("clips");
                    Assertions.assertEquals(1, clips.size());
                    GenericData.Record structRec =
                            (GenericData.Record) ((GenericData.Record) clips.get(0)).get("element");
                    // the nullable sub-field was explicit null and must read back as null
                    Assertions.assertNull(structRec.get("score"));
                    // [1, null, 2] must preserve length and the null element position; array
                    // cells read back as records with an "element" field (SDK parquet convention)
                    List<?> marks = (List<?>) structRec.get("marks");
                    Assertions.assertEquals(3, marks.size());
                    Assertions.assertEquals(1L, ((GenericData.Record) marks.get(0)).get("element"));
                    Object marks1 = marks.get(1);
                    Object marks1Value = marks1 == null ? null : ((GenericData.Record) marks1).get("element");
                    Assertions.assertNull(marks1Value);
                    Assertions.assertEquals(2L, ((GenericData.Record) marks.get(2)).get("element"));
                }
            }.readParquet(batchFiles.get(0).get(0));
            Assertions.assertEquals(1, counter[0]);
        } catch (Exception e) {
            Assertions.fail("read back failed: " + e.getMessage());
        }
    }

    @Test
    void testAppendLockReleasedWhenCommitThrows() throws Exception {
        CreateCollectionReq.CollectionSchema schema = CreateCollectionReq.CollectionSchema.builder()
                .build();
        schema.addField(AddFieldReq.builder()
                .fieldName("id")
                .dataType(DataType.Int64)
                .isPrimaryKey(true)
                .build());

        LocalBulkWriter writer = new LocalBulkWriter(schema, 1, BulkFileType.JSON,
                "/tmp/bulk_writer_lock_release", new HashMap<>()) {
            @Override
            protected List<String> commitIfFileReady(boolean createNewFile) {
                if (createNewFile) {
                    throw new IllegalStateException("chunk upload failed");
                }
                return super.commitIfFileReady(false);
            }
        };
        JsonObject row = new JsonObject();
        row.addProperty("id", 1L);

        Throwable first = appendRowOnNewThread(writer, row);
        Assertions.assertInstanceOf(IllegalStateException.class, first);
        Assertions.assertEquals("chunk upload failed", first.getMessage());
        Assertions.assertFalse(writer.appendLock.isLocked());

        Throwable second = appendRowOnNewThread(writer, row);
        Assertions.assertInstanceOf(IllegalStateException.class, second);
        Assertions.assertEquals("chunk upload failed", second.getMessage());
        Assertions.assertFalse(writer.appendLock.isLocked());

        writer.close();
    }

    private static Throwable appendRowOnNewThread(BulkWriter writer, JsonObject row) throws InterruptedException {
        Throwable[] thrown = new Throwable[1];
        Thread thread = new Thread(() -> {
            try {
                writer.appendRow(row);
            } catch (Throwable t) {
                thrown[0] = t;
            }
        });
        thread.start();
        thread.join();
        return thrown[0];
    }

    @Test
    void testWriteStructWithNullableSubFieldsAndNestedArray() {
        CreateCollectionReq.CollectionSchema schemaV2 = CreateCollectionReq.CollectionSchema.builder()
                .enableDynamicField(false)
                .build();
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("id")
                .dataType(DataType.Int64)
                .isPrimaryKey(true)
                .build());
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("clips")
                .dataType(DataType.Array)
                .elementType(DataType.Struct)
                .maxCapacity(10)
                .addStructField(AddFieldReq.builder()
                        .fieldName("score")
                        .dataType(DataType.Int64)
                        .build())
                .addStructField(AddFieldReq.builder()
                        .fieldName("lang")
                        .dataType(DataType.VarChar)
                        .maxLength(16)
                        .isNullable(true)
                        .build())
                .addStructField(AddFieldReq.builder()
                        .fieldName("emb")
                        .dataType(DataType.FloatVector)
                        .dimension(2)
                        .isNullable(true)
                        .build())
                .addStructField(AddFieldReq.builder()
                        .fieldName("tags")
                        .dataType(DataType.Array)
                        .elementType(DataType.VarChar)
                        .maxCapacity(8)
                        .maxLength(16)
                        .isNullable(true)
                        .elementNullable(true)
                        .build())
                .build());
        schemaV2.getStructFields().get(0).setNullable(true);

        LocalBulkWriterParam param = LocalBulkWriterParam.newBuilder()
                .withCollectionSchema(schemaV2)
                .withLocalPath("/tmp/bulk_writer_struct_null")
                .withFileType(BulkFileType.JSON)
                .build();

        JsonObject row = new JsonObject();
        row.addProperty("id", 1L);
        JsonArray clips = new JsonArray();
        JsonObject s1 = new JsonObject();
        s1.addProperty("score", 1L);
        s1.add("lang", JsonNull.INSTANCE);
        s1.add("emb", JsonNull.INSTANCE);
        JsonArray tags1 = new JsonArray();
        tags1.add("a");
        tags1.add(JsonNull.INSTANCE);
        s1.add("tags", tags1);
        JsonObject s2 = new JsonObject();
        s2.addProperty("score", 2L);
        s2.add("tags", JsonNull.INSTANCE);
        clips.add(s1);
        clips.add(s2);
        row.add("clips", clips);

        try (LocalBulkWriter writer = new LocalBulkWriter(param)) {
            writer.appendRow(row);
            writer.commit(false);
            String filePath = writer.getBatchFiles().get(0).get(0);
            try (Reader reader = Files.newBufferedReader(Paths.get(filePath), StandardCharsets.UTF_8)) {
                List<JsonObject> rows = new Gson().fromJson(reader,
                        new TypeToken<List<JsonObject>>() {
                        }.getType());
                Assertions.assertEquals(1, rows.size());
                JsonArray writtenClips = rows.get(0).getAsJsonArray("clips");
                Assertions.assertEquals(2, writtenClips.size());
                JsonObject w1 = writtenClips.get(0).getAsJsonObject();
                Assertions.assertEquals(1L, w1.get("score").getAsLong());
                Assertions.assertTrue(w1.get("lang").isJsonNull());
                Assertions.assertTrue(w1.get("emb").isJsonNull());
                JsonArray wTags1 = w1.getAsJsonArray("tags");
                Assertions.assertEquals(2, wTags1.size());
                Assertions.assertEquals("a", wTags1.get(0).getAsString());
                Assertions.assertTrue(wTags1.get(1).isJsonNull());
                JsonObject w2 = writtenClips.get(1).getAsJsonObject();
                Assertions.assertEquals(2L, w2.get("score").getAsLong());
                Assertions.assertTrue(w2.get("tags").isJsonNull());
            }
        } catch (Exception e) {
            Assertions.fail(e.getMessage());
        }
    }

    @Test
    void testWriteStructAcceptsOmittedNullableSubFieldAndNullStructRow() {
        CreateCollectionReq.CollectionSchema schemaV2 = CreateCollectionReq.CollectionSchema.builder()
                .enableDynamicField(false)
                .build();
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("id")
                .dataType(DataType.Int64)
                .isPrimaryKey(true)
                .build());
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("clips")
                .dataType(DataType.Array)
                .elementType(DataType.Struct)
                .maxCapacity(10)
                .addStructField(AddFieldReq.builder()
                        .fieldName("score")
                        .dataType(DataType.Int64)
                        .build())
                .addStructField(AddFieldReq.builder()
                        .fieldName("lang")
                        .dataType(DataType.VarChar)
                        .maxLength(16)
                        .isNullable(true)
                        .build())
                .build());
        schemaV2.getStructFields().get(0).setNullable(true);

        LocalBulkWriterParam param = LocalBulkWriterParam.newBuilder()
                .withCollectionSchema(schemaV2)
                .withLocalPath("/tmp/bulk_writer_struct_omit")
                .withFileType(BulkFileType.JSON)
                .build();

        JsonObject row = new JsonObject();
        row.addProperty("id", 1L);
        JsonArray clips = new JsonArray();
        JsonObject s1 = new JsonObject();
        s1.addProperty("score", 1L); // lang omitted
        clips.add(s1);
        row.add("clips", clips);

        try (LocalBulkWriter writer = new LocalBulkWriter(param)) {
            writer.appendRow(row);
            writer.commit(false);
            String filePath = writer.getBatchFiles().get(0).get(0);
            try (Reader reader = Files.newBufferedReader(Paths.get(filePath), StandardCharsets.UTF_8)) {
                List<JsonObject> rows = new Gson().fromJson(reader,
                        new TypeToken<List<JsonObject>>() {
                        }.getType());
                JsonArray writtenClips = rows.get(0).getAsJsonArray("clips");
                Assertions.assertEquals(1, writtenClips.size());
                Assertions.assertTrue(writtenClips.get(0).getAsJsonObject().get("lang").isJsonNull());
            }
        } catch (Exception e) {
            Assertions.fail(e.getMessage());
        }

        // a null struct row is accepted when the struct is nullable
        JsonObject nullRow = new JsonObject();
        nullRow.addProperty("id", 2L);
        nullRow.add("clips", JsonNull.INSTANCE);
        try (LocalBulkWriter writer = new LocalBulkWriter(param)) {
            writer.appendRow(nullRow);
            writer.commit(false);
            String filePath = writer.getBatchFiles().get(0).get(0);
            try (Reader reader = Files.newBufferedReader(Paths.get(filePath), StandardCharsets.UTF_8)) {
                List<JsonObject> rows = new Gson().fromJson(reader,
                        new TypeToken<List<JsonObject>>() {
                        }.getType());
                Assertions.assertTrue(rows.get(0).get("clips").isJsonNull());
            }
        } catch (Exception e) {
            Assertions.fail(e.getMessage());
        }
    }

    @Test
    void testArrayStructSubFieldRejectsNullElementWhenElementNonNullable() {
        CreateCollectionReq.CollectionSchema schemaV2 = CreateCollectionReq.CollectionSchema.builder()
                .enableDynamicField(false)
                .build();
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("id")
                .dataType(DataType.Int64)
                .isPrimaryKey(true)
                .build());
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("clips")
                .dataType(DataType.Array)
                .elementType(DataType.Struct)
                .maxCapacity(10)
                .addStructField(AddFieldReq.builder()
                        .fieldName("tags")
                        .dataType(DataType.Array)
                        .elementType(DataType.Int64)
                        .maxCapacity(8)
                        .isNullable(true)
                        .elementNullable(false)
                        .build())
                .build());

        LocalBulkWriterParam param = LocalBulkWriterParam.newBuilder()
                .withCollectionSchema(schemaV2)
                .withLocalPath("/tmp/bulk_writer_array_nonnullable_element")
                .withFileType(BulkFileType.JSON)
                .build();

        JsonObject row = new JsonObject();
        row.addProperty("id", 1L);
        JsonArray clips = new JsonArray();
        JsonObject s1 = new JsonObject();
        JsonArray tags = new JsonArray();
        tags.add(1L);
        tags.add(JsonNull.INSTANCE); // elementNullable=false must reject this
        s1.add("tags", tags);
        clips.add(s1);
        row.add("clips", clips);

        try (LocalBulkWriter writer = new LocalBulkWriter(param)) {
            Assertions.assertThrows(MilvusException.class, () -> writer.appendRow(row));
        } catch (Exception e) {
            Assertions.fail(e.getMessage());
        }
    }

    @Test
    void testNonNullableScalarStructSubFieldRejectsExplicitNull() {
        CreateCollectionReq.CollectionSchema schemaV2 = CreateCollectionReq.CollectionSchema.builder()
                .enableDynamicField(false)
                .build();
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("id")
                .dataType(DataType.Int64)
                .isPrimaryKey(true)
                .build());
        schemaV2.addField(AddFieldReq.builder()
                .fieldName("clips")
                .dataType(DataType.Array)
                .elementType(DataType.Struct)
                .maxCapacity(10)
                .addStructField(AddFieldReq.builder()
                        .fieldName("score")
                        .dataType(DataType.Int64)
                        .isNullable(false)
                        .build())
                .build());

        LocalBulkWriterParam param = LocalBulkWriterParam.newBuilder()
                .withCollectionSchema(schemaV2)
                .withLocalPath("/tmp/bulk_writer_nonnullable_child_null")
                .withFileType(BulkFileType.JSON)
                .build();

        JsonObject row = new JsonObject();
        row.addProperty("id", 1L);
        JsonArray clips = new JsonArray();
        JsonObject s1 = new JsonObject();
        s1.add("score", JsonNull.INSTANCE); // explicit null on a non-nullable child
        clips.add(s1);
        row.add("clips", clips);

        try (LocalBulkWriter writer = new LocalBulkWriter(param)) {
            Assertions.assertThrows(MilvusException.class, () -> writer.appendRow(row));
        } catch (Exception e) {
            Assertions.fail(e.getMessage());
        }
    }
}
