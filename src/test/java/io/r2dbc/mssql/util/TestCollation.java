/*
 * Copyright 2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.r2dbc.mssql.util;

import io.r2dbc.mssql.message.type.Collation;

public final class TestCollation {

    private static final int EN_US_LCID = 0x0409;

    private static final int UTF8_FLAG = 0x04000000;

    private static final int IGNORE_CASE_KANA_WIDTH = 0x00D00000;

    private static final int NOCASE_ISO_SORT_ID = 52;

    public static final Collation EN_US_UTF8 = Collation.from(UTF8_FLAG | EN_US_LCID, 0);

    public static final Collation SQL_LATIN1_GENERAL_CP1_CI_AS = Collation.from(IGNORE_CASE_KANA_WIDTH | EN_US_LCID, NOCASE_ISO_SORT_ID);

    private TestCollation() {
    }

}
