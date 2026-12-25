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

package io.milvus.unit.v1.response;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import io.milvus.exception.IllegalResponseException;
import io.milvus.response.FieldDataWrapper;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

@Tag("unit")
class FieldDataWrapperUtf8Test {

    @Test
    void parseJsonObjectDecodesUtf8Bytes() {
        JsonObject json = new JsonObject();
        json.addProperty("name", "中文分词 café 🌍");
        byte[] utf8Bytes = json.toString().getBytes(StandardCharsets.UTF_8);

        JsonElement parsed = FieldDataWrapper.ParseJSONObject(utf8Bytes);
        assertEquals(json.get("name").getAsString(), parsed.getAsJsonObject().get("name").getAsString());
    }

    @Test
    void parseJsonObjectHandlesNullAndIllegalTypes() {
        assertThrows(IllegalResponseException.class, () -> FieldDataWrapper.ParseJSONObject(null));
        assertThrows(IllegalResponseException.class, () -> FieldDataWrapper.ParseJSONObject(42));
    }
}
