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

package io.milvus.unit.v2.utils;

import com.google.gson.JsonObject;
import io.milvus.common.utils.JsonUtils;
import io.milvus.grpc.UpsertRequest;
import io.milvus.v2.common.DataType;
import io.milvus.v2.exception.DataNotMatchException;
import io.milvus.v2.exception.ErrorCode;
import io.milvus.v2.exception.MilvusClientException;
import io.milvus.v2.service.collection.request.CreateCollectionReq;
import io.milvus.v2.service.collection.response.DescribeCollectionResp;
import io.milvus.v2.service.vector.request.UpsertReq;
import io.milvus.v2.utils.DataUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

@Tag("unit")
class DataUtilsWriteConditionTest {

    @Test
    void testWriteConditionConvertedOnWire() {
        DescribeCollectionResp collection = describeCollection();
        JsonObject row = row(1L, 5L);
        UpsertReq req = UpsertReq.builder()
                .collectionName("test")
                .data(Collections.singletonList(row))
                .writeCondition(UpsertReq.WriteCondition.builder()
                        .field("version")
                        .op(UpsertReq.WriteCondition.Op.GT)
                        .build())
                .build();

        UpsertRequest request = new DataUtils.InsertBuilderWrapper().convertGrpcUpsertRequest(req, collection);

        Assertions.assertTrue(request.getPartialUpdate());
        Assertions.assertTrue(request.hasWriteCondition());
        Assertions.assertEquals("version", request.getWriteCondition().getField());
        Assertions.assertEquals(io.milvus.grpc.WriteCondition.Op.GT, request.getWriteCondition().getOp());
        // on_missing defaults to INSERT_IF_MISSING
        Assertions.assertEquals(io.milvus.grpc.WriteCondition.MissingRowPolicy.INSERT_IF_MISSING,
                request.getWriteCondition().getOnMissing());
    }

    @Test
    void testWriteConditionConvertsErrorIfMissing() {
        DescribeCollectionResp collection = describeCollection();
        JsonObject row = row(1L, 5L);
        UpsertReq req = UpsertReq.builder()
                .collectionName("test")
                .data(Collections.singletonList(row))
                .writeCondition(UpsertReq.WriteCondition.builder()
                        .field("version")
                        .op(UpsertReq.WriteCondition.Op.GTE)
                        .onMissing(UpsertReq.WriteCondition.MissingRowPolicy.ERROR_IF_MISSING)
                        .build())
                .build();

        UpsertRequest request = new DataUtils.InsertBuilderWrapper().convertGrpcUpsertRequest(req, collection);

        Assertions.assertEquals(io.milvus.grpc.WriteCondition.Op.GTE, request.getWriteCondition().getOp());
        Assertions.assertEquals(io.milvus.grpc.WriteCondition.MissingRowPolicy.ERROR_IF_MISSING,
                request.getWriteCondition().getOnMissing());
    }

    @Test
    void testWriteConditionRejectsEmptyField() {
        DescribeCollectionResp collection = describeCollection();
        JsonObject row = row(1L, 5L);
        UpsertReq req = UpsertReq.builder()
                .collectionName("test")
                .data(Collections.singletonList(row))
                .writeCondition(UpsertReq.WriteCondition.builder()
                        .field("")
                        .op(UpsertReq.WriteCondition.Op.GT)
                        .build())
                .build();

        MilvusClientException ex = Assertions.assertThrows(MilvusClientException.class,
                () -> new DataUtils.InsertBuilderWrapper().convertGrpcUpsertRequest(req, collection));
        Assertions.assertEquals(ErrorCode.INVALID_PARAMS, ex.getErrorCode());
        Assertions.assertTrue(ex.getMessage().contains("nonempty field name"));
    }

    @Test
    void testWriteConditionRejectsMissingOp() {
        DescribeCollectionResp collection = describeCollection();
        JsonObject row = row(1L, 5L);
        // op() is omitted; the builder no longer defaults it to GT
        UpsertReq req = UpsertReq.builder()
                .collectionName("test")
                .data(Collections.singletonList(row))
                .writeCondition(UpsertReq.WriteCondition.builder()
                        .field("version")
                        .build())
                .build();

        MilvusClientException ex = Assertions.assertThrows(MilvusClientException.class,
                () -> new DataUtils.InsertBuilderWrapper().convertGrpcUpsertRequest(req, collection));
        Assertions.assertEquals(ErrorCode.INVALID_PARAMS, ex.getErrorCode());
        Assertions.assertTrue(ex.getMessage().contains("op must be gt or gte"));
    }

    @Test
    void testWriteConditionRejectsUnspecifiedOp() {
        DescribeCollectionResp collection = describeCollection();
        JsonObject row = row(1L, 5L);
        UpsertReq req = UpsertReq.builder()
                .collectionName("test")
                .data(Collections.singletonList(row))
                .writeCondition(UpsertReq.WriteCondition.builder()
                        .field("version")
                        .op(UpsertReq.WriteCondition.Op.UNSPECIFIED)
                        .build())
                .build();

        MilvusClientException ex = Assertions.assertThrows(MilvusClientException.class,
                () -> new DataUtils.InsertBuilderWrapper().convertGrpcUpsertRequest(req, collection));
        Assertions.assertEquals(ErrorCode.INVALID_PARAMS, ex.getErrorCode());
        Assertions.assertTrue(ex.getMessage().contains("op must be gt or gte"));
    }

    @Test
    void testWriteConditionRejectsMissingVersionColumn() {
        DescribeCollectionResp collection = describeCollection();
        JsonObject row = new JsonObject();
        row.addProperty("id", 1L);
        row.add("vector", JsonUtils.toJsonTree(Arrays.asList(1.0f, 2.0f)));
        UpsertReq req = UpsertReq.builder()
                .collectionName("test")
                .data(Collections.singletonList(row))
                .writeCondition(UpsertReq.WriteCondition.builder()
                        .field("version")
                        .op(UpsertReq.WriteCondition.Op.GT)
                        .build())
                .build();

        MilvusClientException ex = Assertions.assertThrows(MilvusClientException.class,
                () -> new DataUtils.InsertBuilderWrapper().convertGrpcUpsertRequest(req, collection));
        Assertions.assertEquals(ErrorCode.INVALID_PARAMS, ex.getErrorCode());
        Assertions.assertTrue(ex.getMessage().contains("version column must be supplied"));
    }

    @Test
    void testWriteConditionRejectsNonReplaceOpOnVersionField() {
        DescribeCollectionResp collection = describeCollection();
        JsonObject row = row(1L, 5L);
        UpsertReq req = UpsertReq.builder()
                .collectionName("test")
                .data(Collections.singletonList(row))
                .fieldOps(Collections.singletonList(UpsertReq.FieldPartialUpdateOp.builder()
                        .fieldName("version")
                        .opType(UpsertReq.FieldPartialUpdateOp.OpType.ARRAY_APPEND)
                        .build()))
                .writeCondition(UpsertReq.WriteCondition.builder()
                        .field("version")
                        .op(UpsertReq.WriteCondition.Op.GT)
                        .build())
                .build();

        MilvusClientException ex = Assertions.assertThrows(MilvusClientException.class,
                () -> new DataUtils.InsertBuilderWrapper().convertGrpcUpsertRequest(req, collection));
        Assertions.assertEquals(ErrorCode.INVALID_PARAMS, ex.getErrorCode());
        Assertions.assertTrue(ex.getMessage().contains("incompatible with field_ops"));
    }

    @Test
    void testWriteConditionGteRejectsNonReplaceOpOnAnyField() {
        DescribeCollectionResp collection = describeCollection();
        JsonObject row = row(1L, 5L);
        UpsertReq req = UpsertReq.builder()
                .collectionName("test")
                .data(Collections.singletonList(row))
                .fieldOps(Collections.singletonList(UpsertReq.FieldPartialUpdateOp.builder()
                        .fieldName("vector")
                        .opType(UpsertReq.FieldPartialUpdateOp.OpType.ARRAY_APPEND)
                        .build()))
                .writeCondition(UpsertReq.WriteCondition.builder()
                        .field("version")
                        .op(UpsertReq.WriteCondition.Op.GTE)
                        .build())
                .build();

        MilvusClientException ex = Assertions.assertThrows(MilvusClientException.class,
                () -> new DataUtils.InsertBuilderWrapper().convertGrpcUpsertRequest(req, collection));
        Assertions.assertEquals(ErrorCode.INVALID_PARAMS, ex.getErrorCode());
        Assertions.assertTrue(ex.getMessage().contains("incompatible with field_ops"));
    }

    @Test
    void testWriteConditionGtPermitsNonReplaceOpOnOtherField() {
        DescribeCollectionResp collection = describeCollection();
        JsonObject row = row(1L, 5L);
        UpsertReq req = UpsertReq.builder()
                .collectionName("test")
                .data(Collections.singletonList(row))
                .fieldOps(Collections.singletonList(UpsertReq.FieldPartialUpdateOp.builder()
                        .fieldName("vector")
                        .opType(UpsertReq.FieldPartialUpdateOp.OpType.ARRAY_APPEND)
                        .build()))
                .writeCondition(UpsertReq.WriteCondition.builder()
                        .field("version")
                        .op(UpsertReq.WriteCondition.Op.GT)
                        .build())
                .build();

        UpsertRequest request = new DataUtils.InsertBuilderWrapper().convertGrpcUpsertRequest(req, collection);
        Assertions.assertTrue(request.hasWriteCondition());
        Assertions.assertEquals(io.milvus.grpc.WriteCondition.Op.GT, request.getWriteCondition().getOp());
    }

    @Test
    void testWriteConditionPermitsReplaceOpOnVersionFieldWithGt() {
        DescribeCollectionResp collection = describeCollection();
        JsonObject row = row(1L, 5L);
        UpsertReq req = UpsertReq.builder()
                .collectionName("test")
                .data(Collections.singletonList(row))
                .fieldOps(Collections.singletonList(UpsertReq.FieldPartialUpdateOp.builder()
                        .fieldName("version")
                        .opType(UpsertReq.FieldPartialUpdateOp.OpType.REPLACE)
                        .build()))
                .writeCondition(UpsertReq.WriteCondition.builder()
                        .field("version")
                        .op(UpsertReq.WriteCondition.Op.GT)
                        .build())
                .build();

        UpsertRequest request = new DataUtils.InsertBuilderWrapper().convertGrpcUpsertRequest(req, collection);
        Assertions.assertTrue(request.hasWriteCondition());
        Assertions.assertEquals(io.milvus.grpc.WriteCondition.Op.GT, request.getWriteCondition().getOp());
    }

    @Test
    void testWriteConditionGtePermitsReplaceOpOnOtherField() {
        DescribeCollectionResp collection = describeCollection();
        JsonObject row = row(1L, 5L);
        UpsertReq req = UpsertReq.builder()
                .collectionName("test")
                .data(Collections.singletonList(row))
                .fieldOps(Collections.singletonList(UpsertReq.FieldPartialUpdateOp.builder()
                        .fieldName("vector")
                        .opType(UpsertReq.FieldPartialUpdateOp.OpType.REPLACE)
                        .build()))
                .writeCondition(UpsertReq.WriteCondition.builder()
                        .field("version")
                        .op(UpsertReq.WriteCondition.Op.GTE)
                        .build())
                .build();

        UpsertRequest request = new DataUtils.InsertBuilderWrapper().convertGrpcUpsertRequest(req, collection);
        Assertions.assertTrue(request.hasWriteCondition());
        Assertions.assertEquals(io.milvus.grpc.WriteCondition.Op.GTE, request.getWriteCondition().getOp());
    }

    @Test
    void testWriteConditionRejectsAbsentSchemaField() {
        DescribeCollectionResp collection = describeCollection();
        JsonObject row = row(1L, 5L);
        UpsertReq req = UpsertReq.builder()
                .collectionName("test")
                .data(Collections.singletonList(row))
                .writeCondition(UpsertReq.WriteCondition.builder()
                        .field("missing")
                        .op(UpsertReq.WriteCondition.Op.GT)
                        .build())
                .build();

        MilvusClientException ex = Assertions.assertThrows(MilvusClientException.class,
                () -> new DataUtils.InsertBuilderWrapper().convertGrpcUpsertRequest(req, collection));
        // DataNotMatchException (not a plain MilvusClientException) so the upsert
        // schema-refresh retry can fire on a stale cache
        Assertions.assertTrue(ex instanceof DataNotMatchException);
        Assertions.assertEquals(ErrorCode.INVALID_PARAMS, ex.getErrorCode());
        Assertions.assertTrue(ex.getMessage().contains("absent from the collection schema"));
    }

    @Test
    void testWriteConditionRejectsPrimaryKeyField() {
        DescribeCollectionResp collection = describeCollection();
        JsonObject row = row(1L, 5L);
        UpsertReq req = UpsertReq.builder()
                .collectionName("test")
                .data(Collections.singletonList(row))
                .writeCondition(UpsertReq.WriteCondition.builder()
                        .field("id")
                        .op(UpsertReq.WriteCondition.Op.GT)
                        .build())
                .build();

        MilvusClientException ex = Assertions.assertThrows(MilvusClientException.class,
                () -> new DataUtils.InsertBuilderWrapper().convertGrpcUpsertRequest(req, collection));
        Assertions.assertEquals(ErrorCode.INVALID_PARAMS, ex.getErrorCode());
        Assertions.assertTrue(ex.getMessage().contains("primary/partition/clustering key"));
    }

    @Test
    void testWriteConditionRejectsNonIntegerField() {
        DescribeCollectionResp collection = describeCollection();
        JsonObject row = row(1L, 5L);
        UpsertReq req = UpsertReq.builder()
                .collectionName("test")
                .data(Collections.singletonList(row))
                .writeCondition(UpsertReq.WriteCondition.builder()
                        .field("vector")
                        .op(UpsertReq.WriteCondition.Op.GT)
                        .build())
                .build();

        MilvusClientException ex = Assertions.assertThrows(MilvusClientException.class,
                () -> new DataUtils.InsertBuilderWrapper().convertGrpcUpsertRequest(req, collection));
        Assertions.assertEquals(ErrorCode.INVALID_PARAMS, ex.getErrorCode());
        Assertions.assertTrue(ex.getMessage().contains("must be an integer scalar column"));
    }

    private static DescribeCollectionResp describeCollection() {
        CreateCollectionReq.FieldSchema id = CreateCollectionReq.FieldSchema.builder()
                .name("id")
                .dataType(DataType.Int64)
                .isPrimaryKey(true)
                .build();
        CreateCollectionReq.FieldSchema vector = CreateCollectionReq.FieldSchema.builder()
                .name("vector")
                .dataType(DataType.FloatVector)
                .dimension(2)
                .build();
        CreateCollectionReq.FieldSchema version = CreateCollectionReq.FieldSchema.builder()
                .name("version")
                .dataType(DataType.Int64)
                .build();
        return DescribeCollectionResp.builder()
                .collectionName("test")
                .collectionSchema(CreateCollectionReq.CollectionSchema.builder()
                        .fieldSchemaList(Arrays.asList(id, vector, version))
                        .enableDynamicField(false)
                        .build())
                .build();
    }

    private static JsonObject row(Long id, Long version) {
        JsonObject row = new JsonObject();
        if (id != null) {
            row.addProperty("id", id);
        }
        row.add("vector", JsonUtils.toJsonTree(Arrays.asList(1.0f, 2.0f)));
        if (version != null) {
            row.addProperty("version", version);
        }
        return row;
    }
}
