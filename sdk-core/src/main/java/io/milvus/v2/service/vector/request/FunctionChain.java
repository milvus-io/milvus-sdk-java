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

import io.milvus.v2.exception.ErrorCode;
import io.milvus.v2.exception.MilvusClientException;

import java.util.ArrayList;
import java.util.List;

/**
 * A function chain applied to search or query results. Mirrors PyMilvus's
 * {@code FunctionChain}: a fluent builder that composes {@code map}, {@code sort}, and
 * {@code limit} operations for rerank/refine, and a {@code grep} operation for
 * {@link FunctionChainStage#QUERY_SCAN} queries. The {@link #getOutputColumns()} projection
 * is only supported on named {@link FunctionChainStage#QUERY_SCAN} chains. The chain is
 * serialized to the gRPC {@code FunctionChain} message.
 *
 * <pre>{@code
 * FunctionChain chain = FunctionChain.builder()
 *         .stage(FunctionChainStage.L2_RERANK)
 *         .name("fresh_popular_rerank")
 *         .map("$score", FunctionChainExpr.builder()
 *                 .name("num_combine")
 *                 .arg(FunctionChainArg.col("$score"))
 *                 .arg(FunctionChainArg.col("freshness"))
 *                 .param("mode", "weighted")
 *                 .param("weights", Arrays.asList(0.7, 0.2, 0.1))
 *                 .build())
 *         .sort("$score", true, "$id")
 *         .limit(10)
 *         .build();
 * }</pre>
 */


public class FunctionChain {
    private final FunctionChainStage stage;
    private final String name;
    private final List<FunctionChainOp> ops;
    private final List<String> outputColumns;

    private FunctionChain(FunctionChainBuilder builder) {
        this.stage = builder.stage;
        this.name = builder.name;
        this.ops = new ArrayList<>(builder.ops);
        this.outputColumns = new ArrayList<>(builder.outputColumns);
    }

    /**
     * Creates a new builder for {@link FunctionChain}.
     *
     * @return a new builder
     */


    public static FunctionChainBuilder builder() {
        return new FunctionChainBuilder();
    }

    /**
     * Returns the execution stage where this function chain runs.
     *
     * @return the execution stage
     */


    public FunctionChainStage getStage() {
        return stage;
    }

    /**
     * Returns the name of this function chain.
     *
     * @return the chain name
     */


    public String getName() {
        return name;
    }

    /**
     * Returns the ordered list of operations of this function chain.
     *
     * @return the chain operations
     */


    public List<FunctionChainOp> getOps() {
        return ops;
    }

    /**
     * Returns the columns exported into the query results by this chain.
     *
     * @return the exported output columns
     */


    public List<String> getOutputColumns() {
        return outputColumns;
    }

    /**
     * Converts this function chain into the gRPC {@code FunctionChain} message.
     *
     * @return the gRPC function chain
     */


    public io.milvus.grpc.FunctionChain toGrpc() {
        io.milvus.grpc.FunctionChain.Builder builder = io.milvus.grpc.FunctionChain.newBuilder()
                .setName(name)
                .setStage(stage.toGrpc())
                .addAllOutputColumns(outputColumns);
        ops.forEach(op -> builder.addOps(op.toGrpc()));
        return builder.build();
    }

    @Override
    public String toString() {
        return "FunctionChain{" +
                "stage=" + stage +
                ", name='" + name + '\'' +
                ", ops=" + ops +
                ", outputColumns=" + outputColumns +
                '}';
    }

    /**
     * Builder for {@link FunctionChain}.
     */


    public static class FunctionChainBuilder {
        private FunctionChainStage stage = FunctionChainStage.UNSPECIFIED;
        private String name = "";
        private final List<FunctionChainOp> ops = new ArrayList<>();
        private final List<String> outputColumns = new ArrayList<>();

        private FunctionChainBuilder() {
        }

        /**
         * Sets the execution stage where this function chain runs.
         *
         * @param stage the execution stage
         * @return this builder
         * @throws MilvusClientException if the stage is {@code null}
         */


        public FunctionChainBuilder stage(FunctionChainStage stage) {
            if (stage == null) {
                throw new MilvusClientException(ErrorCode.INVALID_PARAMS,
                        "Function chain stage must not be null");
            }
            this.stage = stage;
            return this;
        }

        /**
         * Sets the name of this function chain.
         *
         * @param name the chain name
         * @return this builder
         */


        public FunctionChainBuilder name(String name) {
            this.name = name == null ? "" : name;
            return this;
        }

        /**
         * Adds a {@code map} operation that computes a new output column from an
         * expression.
         *
         * @param output the name of the output column produced by the expression
         * @param expr   the expression to evaluate
         * @return this builder
         */


        public FunctionChainBuilder map(String output, FunctionChainExpr expr) {
            this.ops.add(FunctionChainOp.map(output, expr));
            return this;
        }

        /**
         * Adds a {@code sort} operation that sorts the results by the given column.
         *
         * @param by           the column to sort by
         * @param desc         {@code true} to sort in descending order
         * @param tieBreakCol  the column used to break ties, or {@code null} to omit it
         * @return this builder
         */


        public FunctionChainBuilder sort(String by, boolean desc, String tieBreakCol) {
            this.ops.add(FunctionChainOp.sort(by, desc, tieBreakCol));
            return this;
        }

        /**
         * Adds a {@code limit} operation that keeps only the given number of results,
         * starting from the beginning.
         *
         * @param limit the maximum number of results to keep
         * @return this builder
         */


        public FunctionChainBuilder limit(int limit) {
            this.ops.add(FunctionChainOp.limit(limit, 0));
            return this;
        }

        /**
         * Adds a {@code limit} operation that keeps only the given number of results,
         * skipping the given number of leading results.
         *
         * @param limit  the maximum number of results to keep
         * @param offset the number of results to skip
         * @return this builder
         */


        public FunctionChainBuilder limit(int limit, int offset) {
            this.ops.add(FunctionChainOp.limit(limit, offset));
            return this;
        }

        /**
         * Sets the columns exported into the query results by this chain. A non-empty
         * projection requires a named {@link FunctionChainStage#QUERY_SCAN} chain.
         *
         * @param outputColumns the output columns to export
         * @return this builder
         * @throws MilvusClientException if the column list is {@code null}
         */


        public FunctionChainBuilder outputColumns(List<String> outputColumns) {
            if (outputColumns == null) {
                throw new MilvusClientException(ErrorCode.INVALID_PARAMS,
                        "Function chain output columns must not be null");
            }
            this.outputColumns.clear();
            this.outputColumns.addAll(outputColumns);
            return this;
        }

        /**
         * Adds a {@code grep} operation that filters query candidates by matching a
         * VarChar/Text field with rg-style arguments. Requires a
         * {@link FunctionChainStage#QUERY_SCAN} stage.
         *
         * @param input     the text field to match
         * @param arguments the rg-style arguments, for example {@code "-i -e 'timeout'"}
         * @param output    the output column carrying the matching-line details
         * @return this builder
         */


        public FunctionChainBuilder grep(String input, String arguments, String output) {
            this.ops.add(FunctionChainOp.grep(input, arguments, output));
            return this;
        }

        /**
         * Builds the {@link FunctionChain}.
         *
         * @return the built function chain
         * @throws MilvusClientException if a {@code grep} op is set on a chain whose stage is
         *                               not {@link FunctionChainStage#QUERY_SCAN}; or if a
         *                               non-empty projection is set on a chain that is not a
         *                               named {@link FunctionChainStage#QUERY_SCAN} chain;
         *                               or if an output column is null/empty, duplicated, or
         *                               the reserved name {@code _original_idx}
         */


        public FunctionChain build() {
            // a grep op requires a QUERY_SCAN stage; deferred to build() so fluent callers
            // may chain .grep() before .stage(QUERY_SCAN) without an ordering trap
            boolean hasGrep = ops.stream().anyMatch(op -> FunctionChainOp.OP_GREP.equals(op.getOp()));
            if (hasGrep && stage != FunctionChainStage.QUERY_SCAN) {
                throw new MilvusClientException(ErrorCode.INVALID_PARAMS,
                        "grep requires a QUERY_SCAN stage");
            }
            if (!outputColumns.isEmpty()) {
                if (stage != FunctionChainStage.QUERY_SCAN || name.isEmpty()) {
                    throw new MilvusClientException(ErrorCode.INVALID_PARAMS,
                            "output_columns requires a named QUERY_SCAN function chain");
                }
                for (String column : outputColumns) {
                    if (column == null || column.isEmpty()) {
                        throw new MilvusClientException(ErrorCode.INVALID_PARAMS,
                                "output_columns must not contain null or empty elements");
                    }
                }
                if (new java.util.HashSet<>(outputColumns).size() != outputColumns.size()) {
                    throw new MilvusClientException(ErrorCode.INVALID_PARAMS,
                            "output_columns must be unique");
                }
                if (outputColumns.contains("_original_idx")) {
                    throw new MilvusClientException(ErrorCode.INVALID_PARAMS,
                            "output_columns contains reserved name: _original_idx");
                }
            }
            return new FunctionChain(this);
        }
    }
}
