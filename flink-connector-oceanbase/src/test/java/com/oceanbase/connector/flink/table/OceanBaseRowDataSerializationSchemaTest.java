/*
 * Copyright 2024 OceanBase.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.oceanbase.connector.flink.table;

import com.oceanbase.connector.flink.OceanBaseConnectorOptions;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.types.RowKind;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class OceanBaseRowDataSerializationSchemaTest {

    @Test
    void insertModeAcceptsInsertRows() {
        OceanBaseRowDataSerializationSchema schema = insertModeSchema();

        DataChangeRecord record =
                (DataChangeRecord) schema.serialize(GenericRowData.ofKind(RowKind.INSERT, 1));

        assertEquals(DataChangeRecord.Type.UPSERT, record.getType());
    }

    @Test
    void insertModeRejectsNonInsertRowsAtRuntime() {
        OceanBaseRowDataSerializationSchema schema = insertModeSchema();

        for (RowKind rowKind :
                Arrays.asList(RowKind.UPDATE_AFTER, RowKind.UPDATE_BEFORE, RowKind.DELETE)) {
            assertThrows(
                    IllegalStateException.class,
                    () -> schema.serialize(GenericRowData.ofKind(rowKind, 1)),
                    () -> "Expected insert mode to reject " + rowKind);
        }
    }

    @Test
    void defaultModeKeepsUpdateAfterAsUpsert() {
        OceanBaseRowDataSerializationSchema schema =
                new OceanBaseRowDataSerializationSchema(tableInfo());

        DataChangeRecord record =
                (DataChangeRecord) schema.serialize(GenericRowData.ofKind(RowKind.UPDATE_AFTER, 1));

        assertEquals(DataChangeRecord.Type.UPSERT, record.getType());
    }

    private static OceanBaseRowDataSerializationSchema insertModeSchema() {
        return new OceanBaseRowDataSerializationSchema(
                tableInfo(), OceanBaseConnectorOptions.WriteMode.INSERT);
    }

    private static TableInfo tableInfo() {
        return new TableInfo(
                new TableId((schema, table) -> schema + "." + table, "test_schema", "test_table"),
                Collections.singletonList("id"),
                Collections.singletonList("id"),
                Collections.singletonList(DataTypes.INT().getLogicalType()),
                null);
    }
}
