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

package io.milvus.unit.v2.service.vector.request;

import io.milvus.v2.common.ConsistencyLevel;
import io.milvus.v2.service.vector.request.GrepReq;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("unit")
class GrepReqTest {

    @Test
    void builderSetsAllFields() {
        Map<String, Object> templateValues = new HashMap<>();
        templateValues.put("age", 3);
        Map<String, Object> queryParams = new HashMap<>();
        queryParams.put("timezone", "UTC");
        GrepReq req = GrepReq.builder()
                .collectionName("col")
                .databaseName("db")
                .textField("content")
                .args("-i -e 'timeout'")
                .filter("id > 0")
                .outputFields(Arrays.asList("id", "content"))
                .limit(50)
                .offset(10)
                .partitionNames(Arrays.asList("p0", "p1"))
                .matchField("matches")
                .ignoreGrowing(true)
                .consistencyLevel(ConsistencyLevel.STRONG)
                .timezone("UTC")
                .filterTemplateValues(templateValues)
                .queryParams(queryParams)
                .rlsPrincipal("rls")
                .skipRls(true)
                .build();

        assertEquals("col", req.getCollectionName());
        assertEquals("db", req.getDatabaseName());
        assertEquals("content", req.getTextField());
        assertEquals("-i -e 'timeout'", req.getArgs());
        assertEquals("id > 0", req.getFilter());
        assertEquals(Arrays.asList("id", "content"), req.getOutputFields());
        assertEquals(50, req.getLimit());
        assertEquals(10, req.getOffset());
        assertEquals(Arrays.asList("p0", "p1"), req.getPartitionNames());
        assertEquals("matches", req.getMatchField());
        assertTrue(req.isIgnoreGrowing());
        assertEquals(ConsistencyLevel.STRONG, req.getConsistencyLevel());
        assertEquals("UTC", req.getTimezone());
        assertEquals(3, req.getFilterTemplateValues().get("age"));
        assertEquals("UTC", req.getQueryParams().get("timezone"));
        assertEquals("rls", req.getRlsPrincipal());
        assertTrue(req.getSkipRls());
    }

    @Test
    void builderDefaults() {
        GrepReq req = GrepReq.builder().build();

        assertEquals("", req.getFilter());
        assertEquals(Arrays.asList("*"), req.getOutputFields());
        assertEquals(100, req.getLimit());
        assertEquals(0, req.getOffset());
        assertEquals("matches", req.getMatchField());
        assertTrue(req.toString().contains("GrepReq"));
    }
}
