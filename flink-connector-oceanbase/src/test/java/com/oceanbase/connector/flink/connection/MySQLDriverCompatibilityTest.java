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
package com.oceanbase.connector.flink.connection;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.sql.Driver;

class MySQLDriverCompatibilityTest {

    @Test
    void loadCurrentMySQLDriver() {
        assertDriverClass("com.mysql.cj.jdbc.Driver");
    }

    @Test
    void loadLegacyMySQLDriver() {
        assertDriverClass("com.mysql.jdbc.Driver");
    }

    private static void assertDriverClass(String className) {
        Class<?> driverClass = Assertions.assertDoesNotThrow(() -> Class.forName(className));

        Assertions.assertTrue(Driver.class.isAssignableFrom(driverClass));
    }
}
