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

package com.oceanbase.connector.flink;

import com.oceanbase.connector.flink.source.OceanBaseTableSourceFactory;

import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OceanBaseConnectorOptionsTest {

    @Test
    void defaultSinkWriteModeIsUpsert() {
        OceanBaseConnectorOptions options = new OceanBaseConnectorOptions(Collections.emptyMap());

        assertEquals(OceanBaseConnectorOptions.WriteMode.UPSERT, options.getSinkWriteMode());
    }

    @Test
    void parsesSinkWriteModeCaseInsensitively() {
        OceanBaseConnectorOptions options =
                new OceanBaseConnectorOptions(
                        Collections.singletonMap("sink.write-mode", "insert"));

        assertEquals(OceanBaseConnectorOptions.WriteMode.INSERT, options.getSinkWriteMode());
    }

    @Test
    void rejectsUnsupportedSinkWriteMode() {
        OceanBaseConnectorOptions options =
                new OceanBaseConnectorOptions(
                        Collections.singletonMap("sink.write-mode", "replace"));

        assertThrows(IllegalArgumentException.class, options::getSinkWriteMode);
    }

    @Test
    void registersSinkWriteModeInBothFactories() {
        assertTrue(
                new OceanBaseDynamicTableSinkFactory()
                        .optionalOptions()
                        .contains(OceanBaseConnectorOptions.SINK_WRITE_MODE));
        assertTrue(
                new OceanBaseTableSourceFactory()
                        .optionalOptions()
                        .contains(OceanBaseConnectorOptions.SINK_WRITE_MODE));
    }
}
