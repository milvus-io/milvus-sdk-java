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

package io.milvus.integration.v2.service.collection;

import io.milvus.grpc.CollectionSchema;
import io.milvus.grpc.DataType;
import io.milvus.grpc.DescribeCollectionResponse;
import io.milvus.grpc.FieldSchema;
import io.milvus.grpc.KeyValuePair;
import io.milvus.grpc.Status;
import io.milvus.grpc.TypeSchema;
import io.milvus.support.v2.BaseTest;
import io.milvus.v2.service.collection.request.*;
import io.milvus.v2.service.collection.response.DescribeCollectionResp;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

@Tag("integration")
class CollectionDescribeTest extends BaseTest {
    Logger logger = LoggerFactory.getLogger(CollectionDescribeTest.class);

    @Test
    void testDescribeCollectionPreservesNestedArraySchema() {
        TypeSchema typeSchema = TypeSchema.newBuilder()
                .setArrayElement(TypeSchema.newBuilder()
                        .setArrayElement(TypeSchema.newBuilder().setLeafType(DataType.Double).setNullable(true))
                        .addTypeParams(KeyValuePair.newBuilder().setKey("max_capacity").setValue("4")))
                .addTypeParams(KeyValuePair.newBuilder().setKey("max_capacity").setValue("16"))
                .build();
        when(blockingStub.describeCollection(any())).thenReturn(DescribeCollectionResponse.newBuilder()
                .setStatus(Status.newBuilder().setCode(0))
                .setSchema(CollectionSchema.newBuilder().setName("nested_arrays")
                        .addFields(FieldSchema.newBuilder().setName("id")
                                .setDataType(DataType.Int64).setIsPrimaryKey(true))
                        .addFields(FieldSchema.newBuilder().setName("bounding_box")
                                .setDataType(DataType.Array).setElementType(DataType.Array)
                                .setTypeSchema(typeSchema)
                                .addTypeParams(KeyValuePair.newBuilder().setKey("max_capacity").setValue("16"))))
                .build());
        DescribeCollectionResp response = client_v2.describeCollection(DescribeCollectionReq.builder()
                .collectionName("nested_arrays").build());
        Assertions.assertEquals(typeSchema,
                response.getCollectionSchema().getFieldSchemaList().stream()
                        .filter(field -> "bounding_box".equals(field.getName())).findFirst().get().getTypeSchema());
    }

    @Test
    void testDescribeCollection() {
        DescribeCollectionReq req = DescribeCollectionReq.builder()
                .collectionName("test2")
                .build();
        DescribeCollectionResp resp = client_v2.describeCollection(req);
        logger.info("resp: {}", resp);
    }

    @Test
    void testDescribeCollectionById() {
        DescribeCollectionReq req = DescribeCollectionReq.builder()
                .collectionId(123456L)
                .build();
        DescribeCollectionResp resp = client_v2.describeCollection(req);
        logger.info("resp: {}", resp);
    }

    @Test
    void testDescribeCollectionByNameAndId() {
        DescribeCollectionReq req = DescribeCollectionReq.builder()
                .collectionName("test2")
                .collectionId(123456L)
                .build();
        DescribeCollectionResp resp = client_v2.describeCollection(req);
        logger.info("resp: {}", resp);
    }

    @Test
    void testBatchDescribeCollectionsByNames() {
        BatchDescribeCollectionReq req = BatchDescribeCollectionReq.builder()
                .collectionNames(Arrays.asList("test", "test2"))
                .build();
        List<DescribeCollectionResp> resps = client_v2.batchDescribeCollection(req);
        logger.info("resp: {}", resps);
    }

    @Test
    void testBatchDescribeCollectionsByIds() {
        BatchDescribeCollectionReq req = BatchDescribeCollectionReq.builder()
                .collectionIds(Arrays.asList(123456L, 789012L))
                .build();
        List<DescribeCollectionResp> resps = client_v2.batchDescribeCollection(req);
        logger.info("resp: {}", resps);
    }

    @Test
    void testBatchDescribeCollectionsByNamesAndIds() {
        BatchDescribeCollectionReq req = BatchDescribeCollectionReq.builder()
                .collectionNames(Collections.singletonList("test"))
                .collectionIds(Collections.singletonList(789012L))
                .build();
        List<DescribeCollectionResp> resps = client_v2.batchDescribeCollection(req);
        logger.info("resp: {}", resps);
    }
}
