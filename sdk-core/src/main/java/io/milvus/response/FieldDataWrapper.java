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

package io.milvus.response;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;
import com.google.protobuf.ByteString;
import com.google.protobuf.ProtocolStringList;
import io.milvus.exception.IllegalResponseException;
import io.milvus.exception.ParamException;
import io.milvus.grpc.*;
import io.milvus.param.ParamUtils;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.stream.Collectors;

import static io.milvus.grpc.DataType.JSON;

/**
 * Utility class to wrap response of <code>query/search</code> interface.
 */


public class FieldDataWrapper {
    private final FieldData fieldData;
    private List<?> cacheData = null;

    /**
     * Wraps the given field data of a query/search result.
     *
     * @param fieldData the gRPC {@code FieldData}, must not be {@code null}
     */


    public FieldDataWrapper(FieldData fieldData) {
        if (fieldData == null) {
            throw new IllegalArgumentException("FieldData cannot be null");
        }
        this.fieldData = fieldData;
    }

    /**
     * Returns whether this field holds vector data.
     *
     * @return {@code true} if the field is a vector field
     */


    public boolean isVectorField() {
        return ParamUtils.isVectorDataType(fieldData.getType());
    }

    /**
     * Returns whether this field holds JSON data.
     *
     * @return {@code true} if the field type is {@code JSON}
     */


    public boolean isJsonField() {
        return fieldData.getType() == JSON;
    }

    /**
     * Returns whether this field is the dynamic field of the collection.
     *
     * @return {@code true} if the field is a dynamic JSON field
     */


    public boolean isDynamicField() {
        return fieldData.getType() == JSON && fieldData.getIsDynamic();
    }

    /**
     * Gets the dimension value of a vector field.
     * Throw {@link IllegalResponseException} if the field is not a vector filed.
     *
     * @return <code>int</code> dimension of the vector field
     */


    public int getDim() throws IllegalResponseException {
        if (!isVectorField()) {
            throw new IllegalResponseException("Not a vector field");
        }
        return getDimInternal(fieldData.getVectors());
    }

    private int getDimInternal(VectorField vector) {
        return (int) vector.getDim();
    }

    // this method returns bytes size of each vector according to vector type
    // for binary vector, each dimension is one bit, each byte is 8 dim
    // for int8 vector, each dimension is ony byte, each byte is one dim
    // for float16 vector, each dimension 2 bytes
    private int checkDim(DataType dt, ByteString data, int dim) {
        if (dt == DataType.BinaryVector) {
            if ((data.size() * 8) % dim != 0) {
                String msg = String.format("Returned binary vector data array size %d doesn't match dimension %d",
                        data.size(), dim);
                throw new IllegalResponseException(msg);
            }
            return dim / 8;
        } else if (dt == DataType.Float16Vector || dt == DataType.BFloat16Vector) {
            if (data.size() % (dim * 2) != 0) {
                String msg = String.format("Returned float16 vector data array size %d doesn't match dimension %d",
                        data.size(), dim);
                throw new IllegalResponseException(msg);
            }
            return dim * 2;
        } else if (dt == DataType.Int8Vector) {
            if (data.size() % dim != 0) {
                String msg = String.format("Returned int8 vector data array size %d doesn't match dimension %d",
                        data.size(), dim);
                throw new IllegalResponseException(msg);
            }
            return dim;
        }

        return 0;
    }

    private ByteString getVectorBytes(VectorField vd, DataType dt) {
        ByteString data;
        if (dt == DataType.BinaryVector) {
            data = vd.getBinaryVector();
        } else if (dt == DataType.Float16Vector) {
            data = vd.getFloat16Vector();
        } else if (dt == DataType.BFloat16Vector) {
            data = vd.getBfloat16Vector();
        } else if (dt == DataType.Int8Vector) {
            data = vd.getInt8Vector();
        } else {
            String msg = String.format("Unsupported data type %s returned by FieldData", dt.name());
            throw new IllegalResponseException(msg);
        }
        return data;
    }

    /**
     * Gets the row count of a field.
     * * Throws {@link IllegalResponseException} if the field type is illegal.
     *
     * @return <code>long</code> row count of the field
     */


    public long getRowCount() throws IllegalResponseException {
        DataType dt = fieldData.getType();
        switch (dt) {
            case FloatVector: {
                List<Boolean> validData = fieldData.getValidDataList();
                if (validData != null && !validData.isEmpty()) {
                    return validData.size();
                }
                int dim = getDim();
                List<Float> data = fieldData.getVectors().getFloatVector().getDataList();
                if (data.size() % dim != 0) {
                    String msg = String.format("Returned float vector data array size %d doesn't match dimension %d",
                            data.size(), dim);
                    throw new IllegalResponseException(msg);
                }

                return data.size() / dim;
            }
            case BinaryVector:
            case Float16Vector:
            case BFloat16Vector:
            case Int8Vector: {
                List<Boolean> validData = fieldData.getValidDataList();
                if (validData != null && !validData.isEmpty()) {
                    return validData.size();
                }
                int dim = getDim();
                ByteString data = getVectorBytes(fieldData.getVectors(), dt);
                int bytePerVec = checkDim(dt, data, dim);

                return data.size() / bytePerVec;
            }
            case SparseFloatVector: {
                List<Boolean> validData = fieldData.getValidDataList();
                if (validData != null && !validData.isEmpty()) {
                    return validData.size();
                }
                // for sparse vector, each content is a vector
                return fieldData.getVectors().getSparseFloatVector().getContentsCount();
            }
            case Int64:
                return fieldData.getScalars().getLongData().getDataCount();
            case Int32:
            case Int16:
            case Int8:
                return fieldData.getScalars().getIntData().getDataCount();
            case Bool:
                return fieldData.getScalars().getBoolData().getDataCount();
            case Float:
                return fieldData.getScalars().getFloatData().getDataCount();
            case Double:
                return fieldData.getScalars().getDoubleData().getDataCount();
            case VarChar:
            case String:
            case Text:
            case Timestamptz:
                return fieldData.getScalars().getStringData().getDataCount();
            case Geometry:
                return fieldData.getScalars().getGeometryWktData().getDataCount();
            case JSON:
                return fieldData.getScalars().getJsonData().getDataCount();
            case Array:
                return fieldData.getScalars().getArrayData().getDataCount();
            case ArrayOfStruct: {
                List<FieldData> structData = fieldData.getStructArrays().getFieldsList();
                for (FieldData fd : structData) {
                    List<Boolean> subValid = fd.getValidDataList();
                    if (subValid != null && !subValid.isEmpty()) {
                        return subValid.size();
                    }
                }
                for (FieldData fd : structData) {
                    if (fd.getType() == DataType.Array) {
                        return fd.getScalars().getArrayData().getDataCount();
                    } else if (fd.getType() == DataType.ArrayOfVector) {
                        FieldDataWrapper tempWrapper = new FieldDataWrapper(fd);
                        return tempWrapper.getRowCount();
                    }
                }
            }
            case ArrayOfVector: {
                return fieldData.getVectors().getVectorArray().getDataCount();
            }
            default:
                throw new IllegalResponseException("Unsupported data type returned by FieldData");
        }
    }

    /**
     * Returns the field data according to its type:
     * FloatVector field returns List of List Float,
     * BinaryVector/Float16Vector/BFloat16Vector fields return List of ByteBuffer
     * SparseFloatVector field returns List of SortedMap[Long, Float]
     * Int64 field returns List of Long
     * Int32/Int16/Int8 fields return List of Integer
     * Bool field returns List of Boolean
     * Float field returns List of Float
     * Double field returns List of Double
     * Varchar field returns List of String
     * Text field returns List of String
     * Array field returns List of List
     * JSON field returns List of String;
     * Struct field returns List of List<Map<String, Object>>
     * etc.
     * <p>
     * Throws {@link IllegalResponseException} if the field type is illegal.
     *
     * @return <code>List</code>
     */


    public List<?> getFieldData() throws IllegalResponseException {
        if (cacheData != null) {
            return cacheData;
        }

        cacheData = getFieldDataInternal();
        return cacheData;
    }

    private List<?> getFieldDataInternal() throws IllegalResponseException {
        DataType dt = fieldData.getType();
        switch (dt) {
            case FloatVector:
            case BinaryVector:
            case Float16Vector:
            case BFloat16Vector:
            case Int8Vector:
            case SparseFloatVector:
                return getVectorData(dt, fieldData.getVectors(), fieldData.getValidDataList());
            case Array:
            case Int64:
            case Int32:
            case Int16:
            case Int8:
            case Bool:
            case Float:
            case Double:
            case VarChar:
            case String:
            case Text:
            case Geometry:
            case Timestamptz:
            case JSON:
                return getScalarData(dt, fieldData.getScalars(), fieldData.getValidDataList());
            case ArrayOfStruct:
                return getStructData(fieldData.getStructArrays(), fieldData.getFieldName());
            default:
                throw new IllegalResponseException("Unsupported data type returned by FieldData");
        }
    }

    private List<?> setNoneData(List<?> data, List<Boolean> validData) {
        if (validData != null && !validData.isEmpty()) {
            if (validData.size() == data.size()) {
                List<?> newData = new ArrayList<>(data); // copy the list since the data is come from grpc is not mutable
                for (int i = 0; i < validData.size(); i++) {
                    if (validData.get(i) == Boolean.FALSE) {
                        newData.set(i, null);
                    }
                }
                return newData;
            }
            // compacted payload: only non-null values are stored, valid_data marks the
            // logical positions so the dense array is reconstructed here
            List<Object> expanded = new ArrayList<>();
            int dataIdx = 0;
            for (Boolean valid : validData) {
                if (valid) {
                    expanded.add(dataIdx < data.size() ? data.get(dataIdx++) : null);
                } else {
                    expanded.add(null);
                }
            }
            return expanded;
        }
        return data;
    }

    private List<?> getVectorData(DataType dt, VectorField vector, List<Boolean> validData) {
        List<?> packData;
        switch (dt) {
            case FloatVector: {
                int dim = getDimInternal(vector);
                List<Float> data = vector.getFloatVector().getDataList();
                List<List<Float>> floatPackData = new ArrayList<>();
                if (dim > 0) {
                    if (data.size() % dim != 0) {
                        String msg = String.format("Returned float vector data array size %d doesn't match dimension %d",
                                data.size(), dim);
                        throw new IllegalResponseException(msg);
                    }
                    int count = data.size() / dim;
                    for (int i = 0; i < count; ++i) {
                        floatPackData.add(data.subList(i * dim, (i + 1) * dim));
                    }
                }
                packData = floatPackData;
                break;
            }
            case BinaryVector:
            case Float16Vector:
            case BFloat16Vector:
            case Int8Vector: {
                int dim = getDimInternal(vector);
                ByteString data = getVectorBytes(vector, dt);
                List<ByteBuffer> bytePackData = new ArrayList<>();
                if (dim > 0) {
                    int bytePerVec = checkDim(dt, data, dim);
                    int count = data.size() / bytePerVec;
                    for (int i = 0; i < count; ++i) {
                        ByteBuffer bf = ByteBuffer.allocate(bytePerVec);
                        // binary vector doesn't care endian since each byte is independent
                        // fp16/bf16/int8 vector is sensitive to endian because each dim occupies 1~2 bytes,
                        // milvus server stores fp16/bf16/int8 vector as little endian
                        bf.order(ByteOrder.LITTLE_ENDIAN);
                        bf.put(data.substring(i * bytePerVec, (i + 1) * bytePerVec).toByteArray());
                        bytePackData.add(bf);
                    }
                }
                packData = bytePackData;
                break;
            }
            case SparseFloatVector: {
                // in Java sdk, each sparse vector is pairs of long+float
                // in server side, each sparse vector is stored as uint+float (8 bytes)
                // don't use sparseArray.getDim() because the dim is the max index of each rows
                SparseFloatArray sparseArray = vector.getSparseFloatVector();
                List<SortedMap<Long, Float>> sparsePackData = new ArrayList<>();
                for (int i = 0; i < sparseArray.getContentsCount(); ++i) {
                    ByteString bs = sparseArray.getContents(i);
                    ByteBuffer bf = ByteBuffer.wrap(bs.toByteArray());
                    SortedMap<Long, Float> sparse = ParamUtils.decodeSparseFloatVector(bf);
                    sparsePackData.add(sparse);
                }
                packData = sparsePackData;
                break;
            }
            default:
                return new ArrayList<>();
        }

        // Handle nullable vectors - insert null values at positions where validData is false
        if (validData != null && !validData.isEmpty()) {
            List<Object> result = new ArrayList<>();
            int dataIdx = 0;
            for (Boolean valid : validData) {
                if (valid) {
                    result.add(packData.get(dataIdx++));
                } else {
                    result.add(null);
                }
            }
            return result;
        }

        return packData;
    }

    private List<?> getScalarData(DataType dt, ScalarField scalar, List<Boolean> validData) {
        switch (dt) {
            case Int64:
                return setNoneData(scalar.getLongData().getDataList(), validData);
            case Int32:
            case Int16:
            case Int8:
                return setNoneData(scalar.getIntData().getDataList(), validData);
            case Bool:
                return setNoneData(scalar.getBoolData().getDataList(), validData);
            case Float:
                return setNoneData(scalar.getFloatData().getDataList(), validData);
            case Double:
                return setNoneData(scalar.getDoubleData().getDataList(), validData);
            case VarChar:
            case String:
            case Text:
            case Timestamptz: {
                ProtocolStringList protoStrList = scalar.getStringData().getDataList();
                return setNoneData(protoStrList.subList(0, protoStrList.size()), validData);
            }
            case Geometry: {
                ProtocolStringList protoGeoList = scalar.getGeometryWktData().getDataList();
                return setNoneData(protoGeoList.subList(0, protoGeoList.size()), validData);
            }
            case JSON: {
                List<ByteString> dataList = scalar.getJsonData().getDataList();
                return setNoneData(dataList.stream().map(ByteString::toStringUtf8).collect(Collectors.toList()), validData);
            }
            case Array: {
                List<List<?>> array = new ArrayList<>();
                ArrayArray arrArray = scalar.getArrayData();
                boolean nullable = validData != null && validData.size() == arrArray.getDataCount();
                for (int i = 0; i < arrArray.getDataCount(); i++) {
                    if (nullable && validData.get(i) == Boolean.FALSE) {
                        array.add(null);
                    } else {
                        ScalarField rowData = arrArray.getData(i);
                        // nested Array sub-field: the cell's own validity describes which
                        // inner arrays are null, and each inner ScalarField carries leaf validity
                        if (arrArray.getElementType() == DataType.Array && rowData.hasArrayData()) {
                            array.add(getStructNestedArrayData(arrArray.getElementType(), rowData));
                        } else {
                            array.add(getScalarData(arrArray.getElementType(), rowData, rowData.getValidDataList()));
                        }
                    }
                }
                return array;
            }
            default:
                return new ArrayList<>();
        }
    }

    private List<?> getStructData(StructArrayField field, String fieldName) {
        List<List<Map<String, Object>>> packData = new ArrayList<>();
        if (field.getFieldsCount() == 0) {
            return packData;
        }

        // determine the total row count and the per-row valid data from any sub-field;
        // a null struct row is marked by a false entry shared by all sub-fields
        int rowCount = 0;
        List<Boolean> validData = null;
        for (FieldData fd : field.getFieldsList()) {
            List<Boolean> subValid = rowValidity(fd);
            if (validData == null && subValid != null && !subValid.isEmpty()) {
                validData = subValid;
                rowCount = subValid.size();
            }
            if (fd.getType() == DataType.Array) {
                rowCount = Math.max(rowCount, fd.getScalars().getArrayData().getDataCount());
            } else if (fd.getType() == DataType.ArrayOfVector) {
                rowCount = Math.max(rowCount, fd.getVectors().getVectorArray().getDataCount());
            }
        }

        // read column data from FieldData
        // for a struct with two sub-fields "int" and "emb", search with nq=2, topk=3
        // the column data is like this:
        //  {
        //     "int": [[x1, x2], [x1, x2, x3], [x1], [x1, x2], [x1, x2, x3], [x1]],
        //     "emb": [[emb1, emb2], [emb1, emb2, emb3], [emb1], [emb1m emb2], [emb1, emb2, emb3], [emb1]],
        //  }
        Map<String, List<?>> columnsData = new HashMap<>();
        for (FieldData fd : field.getFieldsList()) {
            List<?> column;
            if (fd.getType() == DataType.Array) {
                column = getScalarData(fd.getType(), fd.getScalars(), rowValidity(fd));
            } else if (fd.getType() == DataType.ArrayOfVector) {
                VectorArray vecArr = fd.getVectors().getVectorArray();
                List<Object> vectors = new ArrayList<>();
                List<Boolean> rowValid = rowValidity(fd);
                // dense payload: one cell per logical row including null-row placeholders;
                // compacted payload: only non-null rows are stored and valid_data marks positions
                boolean dense = rowValid != null && !rowValid.isEmpty()
                        && rowValid.size() == vecArr.getDataCount();
                int logicalRows = (rowValid != null && rowValid.size() > vecArr.getDataCount())
                        ? rowValid.size() : vecArr.getDataCount();
                int dataIdx = 0;
                for (int i = 0; i < logicalRows; i++) {
                    boolean nullRow = rowValid != null && i < rowValid.size() && rowValid.get(i) == Boolean.FALSE;
                    if (dense) {
                        // every logical row has a cell; consume one regardless of validity
                        VectorField vf = dataIdx < vecArr.getDataCount() ? vecArr.getData(dataIdx++) : null;
                        vectors.add(nullRow ? null : getVectorData(vecArr.getElementType(), vf, vf.getValidDataList()));
                        continue;
                    }
                    if (nullRow) {
                        vectors.add(null);
                        continue;
                    }
                    if (dataIdx >= vecArr.getDataCount()) {
                        vectors.add(null);
                        continue;
                    }
                    VectorField vf = vecArr.getData(dataIdx++);
                    vectors.add(getVectorData(vecArr.getElementType(), vf, vf.getValidDataList()));
                }
                column = vectors;
            } else {
                throw new IllegalResponseException("Unsupported data type returned by StructArrayField");
            }
            columnsData.put(stripStructSubFieldName(fieldName, fd.getFieldName()),
                    alignColumnData(column, rowValidity(fd), rowCount));
        }

        // convert column data into struct list, eventually, the packData is like this:
        //   [
        //      [{x1, emb1}, {x2, emb2}],
        //      [{x1, emb1}, {x2, emb2}, {x3, emb3}],
        //      [{x1, emb1}],
        //      [{x1, emb1}, {x2, emb2}],
        //      [{x1, emb1}, {x2, emb2}, {x3, emb3}],
        //      [{x1, emb1}]
        //   ]
        for (int i = 0; i < rowCount; i++) {
            boolean isNullStruct = validData != null && i < validData.size() && !validData.get(i);
            Map<String, Object> rowColumn = new HashMap<>();
            int elementCount = 0;
            for (Map.Entry<String, List<?>> entry : columnsData.entrySet()) {
                List<?> column = entry.getValue();
                Object val = i < column.size() ? column.get(i) : null;
                rowColumn.put(entry.getKey(), val);
                if (val == null) {
                    isNullStruct = true;
                    continue;
                }
                elementCount = ((List<?>) val).size();
            }

            if (isNullStruct) {
                packData.add(null);
                continue;
            }

            List<Map<String, Object>> structs = new ArrayList<>();
            for (int k = 0; k < elementCount; k++) {
                Map<String, Object> struct = new HashMap<>();
                for (Map.Entry<String, Object> e : rowColumn.entrySet()) {
                    struct.put(e.getKey(), ((List<?>) e.getValue()).get(k));
                }
                structs.add(struct);
            }
            packData.add(structs);
        }
        return packData;
    }

    /**
     * Decodes one struct row cell of a nested-Array sub-field. The cell is a ScalarField
     * whose {@code array_data} holds the inner leaf cells; the cell's own {@code valid_data}
     * marks which inner arrays are null (element-level null). Handles both dense server
     * payloads (one leaf cell per element with empty placeholders) and compacted payloads
     * (only non-null inner arrays stored).
     *
     * @param elementType the nested-Array element type ({@link DataType#Array})
     * @param rowCell the per-row cell
     * @return the decoded inner-array values, {@code null} for null inner arrays
     */
    private List<?> getStructNestedArrayData(DataType elementType, ScalarField rowCell) {
        ArrayArray innerArr = rowCell.getArrayData();
        List<Boolean> cellValidity = rowCell.getValidDataList();
        int logicalLen = innerArr.getDataCount();
        if (cellValidity != null && cellValidity.size() > logicalLen) {
            logicalLen = cellValidity.size();
        }
        boolean dense = cellValidity != null && !cellValidity.isEmpty()
                && cellValidity.size() == innerArr.getDataCount();
        List<Object> result = new ArrayList<>();
        int dataIdx = 0;
        for (int i = 0; i < logicalLen; i++) {
            boolean nullCell = cellValidity != null && i < cellValidity.size() && cellValidity.get(i) == Boolean.FALSE;
            if (dense) {
                // every logical element has a cell; consume one regardless of validity
                ScalarField leaf = dataIdx < innerArr.getDataCount() ? innerArr.getData(dataIdx++) : null;
                result.add(nullCell ? null : getScalarData(innerArr.getElementType(), leaf, leaf.getValidDataList()));
                continue;
            }
            if (nullCell) {
                result.add(null);
                continue;
            }
            if (dataIdx >= innerArr.getDataCount()) {
                result.add(null);
                continue;
            }
            ScalarField leaf = innerArr.getData(dataIdx++);
            result.add(getScalarData(innerArr.getElementType(), leaf, leaf.getValidDataList()));
        }
        return result;
    }

    /**
     * Aligns a decoded struct sub-field column to the total row count using the per-row valid
     * data. Full-length server data is returned as-is; compacted payloads (only non-null rows)
     * are re-expanded so null rows map back to their original positions.
     */
    private static List<?> alignColumnData(List<?> columnData, List<Boolean> validData, int rowCount) {
        if (validData == null || validData.isEmpty() || validData.size() == columnData.size()) {
            return columnData;
        }
        List<Object> aligned = new ArrayList<>(rowCount);
        int dataIdx = 0;
        for (int i = 0; i < rowCount; i++) {
            if (i >= validData.size() || !validData.get(i) || dataIdx >= columnData.size()) {
                aligned.add(null);
            } else {
                aligned.add(columnData.get(dataIdx++));
            }
        }
        return aligned;
    }

    /**
     * Strips the "{@code structName}[" prefix and trailing "] from a struct sub-field wire
     * name, mirroring pymilvus {@code _strip_struct_sub_field_name}. Sub-fields declared at
     * create time already use their plain names and are returned unchanged.
     *
     * @param structName the parent struct field name
     * @param fieldName the wire sub-field name (may be "{@code structName}[sub]")
     * @return the plain sub-field name
     */
    private static String stripStructSubFieldName(String structName, String fieldName) {
        String prefix = structName + "[";
        if (fieldName != null && fieldName.startsWith(prefix) && fieldName.endsWith("]")) {
            return fieldName.substring(prefix.length(), fieldName.length() - 1);
        }
        return fieldName;
    }

    /**
     * Returns the row-level validity of a struct sub-field, mirroring pymilvus
     * {@code row_validity}: {@code FieldData.valid_data} (field 7) is read first and the
     * outer scalar/vector payload validity (fields 17/9) is used as a fallback when 7 is
     * empty, so null struct rows stay aligned regardless of where the server places the mask.
     *
     * @param fd the struct sub-field {@code FieldData}
     * @return the row validity, possibly empty when neither location carries a mask
     */
    private static List<Boolean> rowValidity(FieldData fd) {
        List<Boolean> validData = fd.getValidDataList();
        if (!validData.isEmpty()) {
            return validData;
        }
        if (fd.getFieldCase() == FieldData.FieldCase.SCALARS) {
            List<Boolean> scalarValid = fd.getScalars().getValidDataList();
            if (!scalarValid.isEmpty()) {
                return scalarValid;
            }
        } else if (fd.getFieldCase() == FieldData.FieldCase.VECTORS) {
            List<Boolean> vectorValid = fd.getVectors().getValidDataList();
            if (!vectorValid.isEmpty()) {
                return vectorValid;
            }
        }
        return validData;
    }

    /**
     * Gets an integer value from a JSON field.
     *
     * @param index     which row
     * @param paramName which field
     * @return the parsed integer value, or {@code null} if the JSON value is null
     * @throws IllegalResponseException if the field is not a JSON field
     */


    public Integer getAsInt(int index, String paramName) throws IllegalResponseException {
        if (isJsonField()) {
            String result = getAsString(index, paramName);
            return result == null ? null : Integer.parseInt(result);
        }
        throw new IllegalResponseException("Only JSON type support this operation");
    }

    /**
     * Gets a string value from a JSON field.
     *
     * @param index     which row
     * @param paramName which field
     * @return the string value of the JSON field
     * @throws IllegalResponseException if the field is not a JSON field
     */


    public String getAsString(int index, String paramName) throws IllegalResponseException {
        if (isJsonField()) {
            JsonElement jsonElement = parseObjectData(index);
            if (jsonElement instanceof JsonObject) {
                return ((JsonObject) jsonElement).get(paramName).getAsString();
            } else {
                throw new IllegalResponseException("The JSON element is not a dict");
            }
        }
        throw new IllegalResponseException("Only JSON type support this operation");
    }

    /**
     * Gets a boolean value from a JSON field.
     *
     * @param index     which row
     * @param paramName which field
     * @return the parsed boolean value, or {@code null} if the JSON value is null
     * @throws IllegalResponseException if the field is not a JSON field
     */


    public Boolean getAsBool(int index, String paramName) throws IllegalResponseException {
        if (isJsonField()) {
            String result = getAsString(index, paramName);
            return result == null ? null : Boolean.parseBoolean(result);
        }
        throw new IllegalResponseException("Only JSON type support this operation");
    }

    /**
     * Gets a double value from a JSON field.
     *
     * @param index     which row
     * @param paramName which field
     * @return the parsed double value, or {@code null} if the JSON value is null
     * @throws IllegalResponseException if the field is not a JSON field
     */


    public Double getAsDouble(int index, String paramName) throws IllegalResponseException {
        if (isJsonField()) {
            String result = getAsString(index, paramName);
            return result == null ? null : Double.parseDouble(result);
        }
        throw new IllegalResponseException("Only JSON type support this operation");
    }

    /**
     * Gets a field's value by field name.
     *
     * @param index     which row
     * @param paramName which field
     * @return returns Long for integer value, returns Double for decimal value,
     * returns String for string value, returns JsonElement for JSON object and Array.
     */


    public Object get(int index, String paramName) throws IllegalResponseException {
        if (!isJsonField()) {
            throw new IllegalResponseException("Only JSON type support this operation");
        }

        JsonElement jsonElement = parseObjectData(index);
        if (!(jsonElement instanceof JsonObject)) {
            throw new IllegalResponseException("The JSON element is not a dict");
        }

        JsonElement element = ((JsonObject) jsonElement).get(paramName);
        return ValueOfJSONElement(element);
    }

    /**
     * Gets the value at the given row index of this field.
     *
     * @param index which row
     * @return the value at the index
     * @throws ParamException if the index is out of range
     */


    public Object valueByIdx(int index) throws ParamException {
        List<?> data = getFieldData();
        if (index < 0 || index >= data.size()) {
            throw new ParamException(String.format("Value index %d out of range %d", index, data.size()));
        }
        return data.get(index);
    }

    private JsonElement parseObjectData(int index) {
        Object object = valueByIdx(index);
        return ParseJSONObject(object);
    }

    /**
     * Parses the given object as a JSON element.
     *
     * @param object the object to parse, either a {@code String} or a {@code byte[]}
     * @return the parsed {@link JsonElement}
     * @throws IllegalResponseException if the object is {@code null} or of an illegal type
     */


    public static JsonElement ParseJSONObject(Object object) {
        if (object == null) {
            throw new IllegalResponseException("Object cannot be null");
        }
        if (object instanceof String) {
            return JsonParser.parseString((String) object);
        } else if (object instanceof byte[]) {
            return JsonParser.parseString(new String((byte[]) object, StandardCharsets.UTF_8));
        } else {
            throw new IllegalResponseException("Illegal type value for JSON parser");
        }
    }

    /**
     * Converts a JSON element into a Java value.
     *
     * @param element the JSON element to convert
     * @return {@code null} for null elements, {@code String}/{@code Boolean}/{@code Long}/{@code Double}
     *         for primitives, or the original element for objects and arrays
     */


    public static Object ValueOfJSONElement(JsonElement element) {
        if (element == null || element.isJsonNull()) {
            return null;
        }
        if (element.isJsonPrimitive()) {
            JsonPrimitive primitive = (JsonPrimitive) element;
            if (primitive.isString()) {
                return primitive.getAsString();
            } else if (primitive.isBoolean()) {
                return primitive.getAsBoolean();
            } else if (primitive.isNumber()) {
                if (primitive.getAsBigDecimal().scale() == 0) {
                    return primitive.getAsLong();
                } else {
                    return primitive.getAsDouble();
                }
            }
        }
        return element;
    }
}
