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

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.UniqueConstraint;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.types.RowKind;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class OceanBaseDynamicTableSinkTest {

    @Test
    void insertModeAcceptsInsertOnlyChangelog() {
        OceanBaseDynamicTableSink sink = createSink("insert", schemaWithPrimaryKey());

        assertEquals(ChangelogMode.insertOnly(), sink.getChangelogMode(ChangelogMode.insertOnly()));
    }

    @Test
    void insertModeRejectsUpdatingChangelogEvenWithPrimaryKey() {
        OceanBaseDynamicTableSink sink = createSink("insert", schemaWithPrimaryKey());

        assertThrows(
                IllegalStateException.class, () -> sink.getChangelogMode(updatingChangelogMode()));
    }

    @Test
    void defaultUpsertModeKeepsUpdatingChangelogSupport() {
        OceanBaseDynamicTableSink sink =
                new OceanBaseDynamicTableSink(
                        schemaWithPrimaryKey(),
                        new OceanBaseConnectorOptions(Collections.emptyMap()));

        assertEquals(updatingChangelogMode(), sink.getChangelogMode(updatingChangelogMode()));
    }

    @Test
    void defaultUpsertModeStillRejectsUpdatingChangelogWithoutPrimaryKey() {
        OceanBaseDynamicTableSink sink =
                new OceanBaseDynamicTableSink(
                        ResolvedSchema.of(Column.physical("id", DataTypes.INT())),
                        new OceanBaseConnectorOptions(Collections.emptyMap()));

        assertThrows(
                IllegalStateException.class, () -> sink.getChangelogMode(updatingChangelogMode()));
    }

    private static OceanBaseDynamicTableSink createSink(
            String writeMode, ResolvedSchema resolvedSchema) {
        return new OceanBaseDynamicTableSink(
                resolvedSchema,
                new OceanBaseConnectorOptions(
                        Collections.singletonMap("sink.write-mode", writeMode)));
    }

    private static ResolvedSchema schemaWithPrimaryKey() {
        return new ResolvedSchema(
                Arrays.asList(
                        Column.physical("id", DataTypes.INT().notNull()),
                        Column.physical("name", DataTypes.STRING())),
                Collections.emptyList(),
                UniqueConstraint.primaryKey("pk", Collections.singletonList("id")));
    }

    private static ChangelogMode updatingChangelogMode() {
        return ChangelogMode.newBuilder()
                .addContainedKind(RowKind.INSERT)
                .addContainedKind(RowKind.DELETE)
                .addContainedKind(RowKind.UPDATE_AFTER)
                .build();
    }
}
