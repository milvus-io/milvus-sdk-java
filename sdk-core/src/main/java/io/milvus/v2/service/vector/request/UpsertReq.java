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

package io.milvus.v2.service.vector.request;

import com.google.gson.JsonObject;

import java.util.List;

/**
 * Request parameters for the {@code upsert} API.
 */


public class UpsertReq {
    /**
     * Sets the row data to upsert.
     * <p>
     * Internal class for upsert data.
     * If dataType is Bool/Int8/Int16/Int32/Int64/Float/Double/Varchar/Text/Geometry/Timestamptz, use JsonObject.addProperty(key, value) to input;
     * If dataType is FloatVector, use JsonObject.add(key, gson.toJsonTree(List[Float])) to input;
     * If dataType is BinaryVector/Float16Vector/BFloat16Vector, use JsonObject.add(key, gson.toJsonTree(byte[])) to input;
     * If dataType is SparseFloatVector, use JsonObject.add(key, gson.toJsonTree(SortedMap[Long, Float])) to input;
     * If dataType is Array, use JsonObject.add(key, gson.toJsonTree(List of Boolean/Integer/Short/Long/Float/Double/String)) to input;
     * If dataType is Array and elementType is Struct, use JsonObject.add(key, JsonArray) to input, ensure the JsonArray is a list of JsonObject;
     * If dataType is JSON, use JsonObject.add(key, JsonElement) to input;
     * <p>
     * Note:
     * 1. For scalar numeric values, value will be cut according to the type of the field.
     * For example:
     * An Int8 field named "XX", you set the value to be 128 by JsonObject.add("XX", 128), the value 128 is cut to -128.
     * An Int64 field named "XX", you set the value to be 3.9 by JsonObject.add("XX", 3.9), the value 3.9 is cut to 3.
     * <p>
     * 2. String value can be parsed to numeric/boolean type if the value is valid.
     * For example:
     * A Bool field named "XX", you set the value to be "TRUE" by JsonObject.add("XX", "TRUE"), the string "TRUE" is parsed as true.
     * A Float field named "XX", you set the value to be "3.5" by JsonObject.add("XX", "3.5"), the string "3.5" is parsed as 3.5.
     *
     */
    private List<JsonObject> data;
    private String databaseName;
    private String collectionName;
    private String partitionName;
    private boolean partialUpdate;
    private List<FieldPartialUpdateOp> fieldOps;
    private WriteCondition writeCondition;

    private String rlsPrincipal;
    private Boolean skipRls;

    private UpsertReq(UpsertReqBuilder builder) {
        this.data = builder.data;
        this.databaseName = builder.databaseName;
        this.collectionName = builder.collectionName;
        this.partitionName = builder.partitionName;
        this.partialUpdate = builder.partialUpdate;
        this.fieldOps = builder.fieldOps;
        this.writeCondition = builder.writeCondition;
        this.rlsPrincipal = builder.rlsPrincipal;
        this.skipRls = builder.skipRls;

    }

    /**
     * Creates a new {@code UpsertReq} builder.
     *
     * @return the builder
     */


    public static UpsertReqBuilder builder() {
        return new UpsertReqBuilder();
    }

    /**
     * Returns the row data to upsert.
     *
     * @return the row data
     */


    public List<JsonObject> getData() {
        return data;
    }

    /**
     * Sets the row data to upsert.
     *
     * @param data the row data
     */


    public void setData(List<JsonObject> data) {
        this.data = data;
    }

    /**
     * Returns the database name.
     *
     * @return the database name
     */


    public String getDatabaseName() {
        return databaseName;
    }

    /**
     * Sets the database name.
     *
     * @param databaseName the database name
     */


    public void setDatabaseName(String databaseName) {
        this.databaseName = databaseName;
    }

    /**
     * Returns the collection name.
     *
     * @return the collection name
     */


    public String getCollectionName() {
        return collectionName;
    }

    /**
     * Sets the collection name.
     *
     * @param collectionName the collection name
     */


    public void setCollectionName(String collectionName) {
        this.collectionName = collectionName;
    }

    /**
     * Returns the partition name to upsert into.
     *
     * @return the partition name
     */


    public String getPartitionName() {
        return partitionName;
    }

    /**
     * Sets the partition name to upsert into.
     *
     * @param partitionName the partition name
     */


    public void setPartitionName(String partitionName) {
        this.partitionName = partitionName;
    }

    /**
     * Returns whether the upsert performs a partial update.
     *
     * @return {@code true} if the upsert performs a partial update
     */


    public boolean isPartialUpdate() {
        if (writeCondition != null) {
            return true;
        }
        if (partialUpdate || fieldOps == null) {
            return partialUpdate;
        }
        for (FieldPartialUpdateOp fieldOp : fieldOps) {
            if (fieldOp != null && fieldOp.getOpType() != null
                    && fieldOp.getOpType() != FieldPartialUpdateOp.OpType.REPLACE) {
                return true;
            }
        }
        return partialUpdate;
    }

    /**
     * Sets whether the upsert performs a partial update.
     *
     * @param partialUpdate {@code true} if the upsert performs a partial update
     */


    public void setPartialUpdate(boolean partialUpdate) {
        this.partialUpdate = partialUpdate;
    }

    /**
     * Returns the per-field update operations for a partial update.
     *
     * @return the field update operations
     */


    public List<FieldPartialUpdateOp> getFieldOps() {
        return fieldOps;
    }

    /**
     * Sets the per-field update operations for a partial update.
     *
     * @param fieldOps the field update operations
     */


    public void setFieldOps(List<FieldPartialUpdateOp> fieldOps) {
        this.fieldOps = fieldOps;
    }

    /**
     * Returns the write condition for a conditional upsert.
     *
     * @return the write condition, or {@code null} for an ordinary upsert
     */


    public WriteCondition getWriteCondition() {
        return writeCondition;
    }

    /**
     * Sets the write condition for a conditional upsert. Setting a condition
     * implies {@code partialUpdate=true}.
     *
     * @param writeCondition the write condition, or {@code null} for an ordinary upsert
     */


    public void setWriteCondition(WriteCondition writeCondition) {
        this.writeCondition = writeCondition;
    }

    /**
     * Returns the row-level security (RLS) principal for the operation.
     *
     * @return the RLS principal
     */


    public String getRlsPrincipal() {
        return rlsPrincipal;
    }

    /**
     * Sets the row-level security (RLS) principal for the operation.
     *
     * @param rlsPrincipal the RLS principal
     */


    public void setRlsPrincipal(String rlsPrincipal) {
        this.rlsPrincipal = rlsPrincipal;
    }

    /**
     * Returns whether the operation should skip row-level security (RLS) enforcement.
     *
     * @return {@code true} to skip RLS, {@code null} for the server default
     */


    public Boolean getSkipRls() {
        return skipRls;
    }

    /**
     * Sets whether the operation should skip row-level security (RLS) enforcement.
     *
     * @param skipRls {@code true} to skip RLS, {@code null} for the server default
     */


    public void setSkipRls(Boolean skipRls) {
        this.skipRls = skipRls;
    }
    @Override
    public String toString() {
        return "UpsertReq{" +
                "data=" + data +
                ", databaseName='" + databaseName + '\'' +
                ", collectionName='" + collectionName + '\'' +
                ", partitionName='" + partitionName + '\'' +
                ", partialUpdate=" + isPartialUpdate() +
                ", fieldOps=" + fieldOps +
                ", writeCondition=" + writeCondition +
                ", rlsPrincipal='" + rlsPrincipal + '\'' +
                ", skipRls=" + skipRls +
                '}';
    }

    /**
     * Builder for {@link UpsertReq} class.
     */


    public static class UpsertReqBuilder {
        private List<JsonObject> data;
        private String databaseName = "";
        private String collectionName;
        private String partitionName = "";
        private boolean partialUpdate = false; // default value
        private List<FieldPartialUpdateOp> fieldOps = null;
        private WriteCondition writeCondition;

        private String rlsPrincipal;
        private Boolean skipRls;

        /**
         * Sets the row data to upsert.
         *
         * @param data the row data
         * @return this builder
         */


        public UpsertReqBuilder data(List<JsonObject> data) {
            this.data = data;
            return this;
        }

        /**
         * Sets the database name.
         *
         * @param databaseName the database name
         * @return this builder
         */


        public UpsertReqBuilder databaseName(String databaseName) {
            this.databaseName = databaseName;
            return this;
        }

        /**
         * Sets the collection name.
         *
         * @param collectionName the collection name
         * @return this builder
         */


        public UpsertReqBuilder collectionName(String collectionName) {
            this.collectionName = collectionName;
            return this;
        }

        /**
         * Sets the partition name to upsert into.
         *
         * @param partitionName the partition name
         * @return this builder
         */


        public UpsertReqBuilder partitionName(String partitionName) {
            this.partitionName = partitionName;
            return this;
        }

        /**
         * Sets whether the upsert performs a partial update.
         *
         * @param partialUpdate {@code true} if the upsert performs a partial update
         * @return this builder
         */


        public UpsertReqBuilder partialUpdate(boolean partialUpdate) {
            this.partialUpdate = partialUpdate;
            return this;
        }

        /**
         * Sets the per-field update operations for a partial update.
         *
         * @param fieldOps the field update operations
         * @return this builder
         */


        public UpsertReqBuilder fieldOps(List<FieldPartialUpdateOp> fieldOps) {
            this.fieldOps = fieldOps;
            return this;
        }

        /**
         * Sets the write condition for a conditional upsert. Setting a condition
         * implies {@code partialUpdate=true}.
         *
         * @param writeCondition the write condition, or {@code null} for an ordinary upsert
         * @return this builder
         */


        public UpsertReqBuilder writeCondition(WriteCondition writeCondition) {
            this.writeCondition = writeCondition;
            return this;
        }

        /**
         * Sets the row-level security (RLS) principal for the operation.
         *
         * @param rlsPrincipal the RLS principal
         * @return this builder
         */


        public UpsertReqBuilder rlsPrincipal(String rlsPrincipal) {
            this.rlsPrincipal = rlsPrincipal;
            return this;
        }

        /**
         * Sets whether the operation should skip row-level security (RLS) enforcement.
         *
         * @param skipRls {@code true} to skip RLS, {@code null} for the server default
         * @return this builder
         */


        public UpsertReqBuilder skipRls(Boolean skipRls) {
            this.skipRls = skipRls;
            return this;
        }

        /**
         * Builds the {@link UpsertReq}.
         *
         * @return the request
         */


        public UpsertReq build() {
            return new UpsertReq(this);
        }
    }

    /**
     * Describes a per-field update operation applied during a partial update.
     */


    public static class FieldPartialUpdateOp {
        private String fieldName;
        private OpType opType;
        private String path;

        private FieldPartialUpdateOp(FieldPartialUpdateOpBuilder builder) {
            this.fieldName = builder.fieldName;
            this.opType = builder.opType;
            this.path = builder.path;
        }

        /**
         * Creates a new {@code FieldPartialUpdateOp} builder.
         *
         * @return the builder
         */


        public static FieldPartialUpdateOpBuilder builder() {
            return new FieldPartialUpdateOpBuilder();
        }

        /**
         * Returns the name of the field to update.
         *
         * @return the field name
         */


        public String getFieldName() {
            return fieldName;
        }

        /**
         * Sets the name of the field to update.
         *
         * @param fieldName the field name
         */


        public void setFieldName(String fieldName) {
            this.fieldName = fieldName;
        }

        /**
         * Returns the update operation type.
         *
         * @return the operation type
         */


        public OpType getOpType() {
            return opType;
        }

        /**
         * Sets the update operation type.
         *
         * @param opType the operation type
         */


        public void setOpType(OpType opType) {
            this.opType = opType;
        }

        /**
         * Returns the path for a {@link OpType#PATH_REPLACE} operation. The path is
         * relative to the parent field and uses {@code [index]} to replace one complete
         * struct element or {@code [index][child]} to replace one child.
         *
         * @return the path, or {@code null} for non-path operations
         */


        public String getPath() {
            return path;
        }

        /**
         * Sets the path for a {@link OpType#PATH_REPLACE} operation.
         *
         * @param path the path
         */


        public void setPath(String path) {
            this.path = path;
        }

        @Override
        public String toString() {
            return "FieldPartialUpdateOp{" +
                    "fieldName='" + fieldName + '\'' +
                    ", opType=" + opType +
                    ", path='" + path + '\'' +
                    '}';
        }

        /**
         * The type of operation applied to a field during a partial update.
         */


        public enum OpType {
            REPLACE,
            ARRAY_APPEND,
            ARRAY_REMOVE,
            PATH_REPLACE
        }

        /**
         * Builder for {@link UpsertReq.FieldPartialUpdateOp} class.
         */


        public static class FieldPartialUpdateOpBuilder {
            private String fieldName;
            private OpType opType = OpType.REPLACE;
            private String path;

            /**
             * Sets the name of the field to update.
             *
             * @param fieldName the field name
             * @return this builder
             */


            public FieldPartialUpdateOpBuilder fieldName(String fieldName) {
                this.fieldName = fieldName;
                return this;
            }

            /**
             * Sets the update operation type.
             *
             * @param opType the operation type
             * @return this builder
             */


            public FieldPartialUpdateOpBuilder opType(OpType opType) {
                this.opType = opType;
                return this;
            }

            /**
             * Sets the path for a {@link OpType#PATH_REPLACE} operation.
             *
             * @param path the path
             * @return this builder
             */


            public FieldPartialUpdateOpBuilder path(String path) {
                this.path = path;
                return this;
            }

            /**
             * Builds the {@link FieldPartialUpdateOp}.
             *
             * @return the field update operation
             */


            public FieldPartialUpdateOp build() {
                return new FieldPartialUpdateOp(this);
            }
        }
    }

    /**
     * A row-level version comparison used for a conditional upsert.
     * <p>
     * The condition compares the supplied value of an integer {@code field} against
     * the stored value; only matching rows are written. Setting a condition implies
     * {@code partialUpdate=true}. The version field itself permits only
     * {@link FieldPartialUpdateOp.OpType#REPLACE}; {@link Op#GTE} permits only
     * {@code REPLACE} operations on every field.
     */


    public static class WriteCondition {
        private final String field;
        private final Op op;
        private final MissingRowPolicy onMissing;

        private WriteCondition(WriteConditionBuilder builder) {
            this.field = builder.field;
            this.op = builder.op;
            this.onMissing = builder.onMissing;
        }

        /**
         * Creates a new {@code WriteCondition} builder.
         *
         * @return the builder
         */


        public static WriteConditionBuilder builder() {
            return new WriteConditionBuilder();
        }

        /**
         * Returns the integer field name compared by this condition.
         *
         * @return the version field name
         */


        public String getField() {
            return field;
        }

        /**
         * Returns the comparison operator.
         *
         * @return the comparison operator
         */


        public Op getOp() {
            return op;
        }

        /**
         * Returns the policy applied when the row is missing.
         *
         * @return the missing-row policy
         */


        public MissingRowPolicy getOnMissing() {
            return onMissing;
        }

        @Override
        public String toString() {
            return "WriteCondition{" +
                    "field='" + field + '\'' +
                    ", op=" + op +
                    ", onMissing=" + onMissing +
                    '}';
        }

        /**
         * The comparison operator of a {@link WriteCondition}.
         */


        public enum Op {
            /**
             * The operator is unspecified or not applicable.
             */
            UNSPECIFIED,
            /**
             * Write only when the incoming value is greater than the stored value.
             */
            GT,
            /**
             * Write only when the incoming value is greater than or equal to the stored value.
             */
            GTE
        }

        /**
         * The policy applied when the version row is missing.
         */


        public enum MissingRowPolicy {
            /**
             * Insert the row when it is missing (the default).
             */
            INSERT_IF_MISSING,
            /**
             * Skip the row when it is missing.
             */
            SKIP_IF_MISSING,
            /**
             * Reject the row when it is missing.
             */
            ERROR_IF_MISSING
        }

        /**
         * Builder for {@link WriteCondition}.
         */


        public static class WriteConditionBuilder {
            private String field;
            private Op op;
            private MissingRowPolicy onMissing = MissingRowPolicy.INSERT_IF_MISSING;

            /**
             * Sets the integer field name compared by this condition.
             *
             * @param field the version field name
             * @return this builder
             */


            public WriteConditionBuilder field(String field) {
                this.field = field;
                return this;
            }

            /**
             * Sets the comparison operator.
             *
             * @param op the comparison operator
             * @return this builder
             */


            public WriteConditionBuilder op(Op op) {
                this.op = op;
                return this;
            }

            /**
             * Sets the policy applied when the row is missing.
             *
             * @param onMissing the missing-row policy
             * @return this builder
             */


            public WriteConditionBuilder onMissing(MissingRowPolicy onMissing) {
                this.onMissing = onMissing;
                return this;
            }

            /**
             * Builds the {@link WriteCondition}.
             *
             * @return the write condition
             */


            public WriteCondition build() {
                return new WriteCondition(this);
            }
        }
    }
}
