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

package com.oceanbase.connector.flink.sink;

import com.oceanbase.connector.flink.OceanBaseConnectorOptions;
import com.oceanbase.connector.flink.dialect.OceanBaseMySQLDialect;
import com.oceanbase.connector.flink.table.DataChangeRecord;
import com.oceanbase.connector.flink.table.TableId;
import com.oceanbase.connector.flink.table.TableInfo;

import org.apache.flink.table.api.DataTypes;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class OceanBaseRecordFlusherTest {

    private static final OceanBaseMySQLDialect DIALECT = new OceanBaseMySQLDialect();

    @Test
    void defaultModeUsesUpsertForTableWithPrimaryKey() {
        String sql =
                OceanBaseRecordFlusher.getWriteStatement(
                        new OceanBaseConnectorOptions(Collections.emptyMap()),
                        DIALECT,
                        tableInfo(Collections.singletonList("id")));

        assertEquals(
                "INSERT INTO `test_schema`.`test_table`(`id`, `name`) VALUES (?, ?) "
                        + "ON DUPLICATE KEY UPDATE `name`=VALUES(`name`)",
                sql);
    }

    @Test
    void insertModeUsesPlainInsertForTableWithPrimaryKey() {
        String sql =
                OceanBaseRecordFlusher.getWriteStatement(
                        insertModeOptions(), DIALECT, tableInfo(Collections.singletonList("id")));

        assertEquals("INSERT INTO `test_schema`.`test_table`(`id`, `name`) VALUES (?, ?)", sql);
    }

    @Test
    void defaultModeKeepsPlainInsertForTableWithoutPrimaryKey() {
        String sql =
                OceanBaseRecordFlusher.getWriteStatement(
                        new OceanBaseConnectorOptions(Collections.emptyMap()),
                        DIALECT,
                        tableInfo(null));

        assertEquals("INSERT INTO `test_schema`.`test_table`(`id`, `name`) VALUES (?, ?)", sql);
    }

    @Test
    void insertModeRejectsDeleteRecords() {
        TableInfo tableInfo = tableInfo(Collections.singletonList("id"));
        DataChangeRecord delete =
                new DataChangeRecord(
                        tableInfo, DataChangeRecord.Type.DELETE, new Object[] {1, "Alice"});

        assertThrows(
                IllegalStateException.class,
                () ->
                        OceanBaseRecordFlusher.validateWriteMode(
                                insertModeOptions(), Collections.singletonList(delete)));
    }

    private static OceanBaseConnectorOptions insertModeOptions() {
        return new OceanBaseConnectorOptions(Collections.singletonMap("sink.write-mode", "insert"));
    }

    private static TableInfo tableInfo(java.util.List<String> primaryKey) {
        return new TableInfo(
                new TableId(DIALECT::getFullTableName, "test_schema", "test_table"),
                primaryKey,
                Arrays.asList("id", "name"),
                Arrays.asList(
                        DataTypes.INT().getLogicalType(), DataTypes.STRING().getLogicalType()),
                null);
    }
}
