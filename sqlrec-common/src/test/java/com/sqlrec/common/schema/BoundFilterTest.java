package com.sqlrec.common.schema;

import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.apache.calcite.sql.fun.SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR;
import static org.junit.jupiter.api.Assertions.*;

class BoundFilterTest {
    private final JavaTypeFactoryImpl types = new JavaTypeFactoryImpl();
    private final RexBuilder rex = new RexBuilder(types);

    @Test
    void distinguishesUnrestrictedFalseAndUnknown() {
        assertNull(BoundFilter.ALL.getCondition());
        assertFalse(BoundFilter.ALL.matchesNothing());
        assertFalse(new BoundFilter(rex.makeLiteral(true), new Object[0]).matchesNothing());
        assertTrue(new BoundFilter(rex.makeLiteral(false), new Object[0]).matchesNothing());
        var unknown = rex.makeNullLiteral(types.createSqlType(SqlTypeName.BOOLEAN));
        assertTrue(new BoundFilter(unknown, new Object[0]).matchesNothing());
    }

    @Test
    void resolvesSlotsAndLiteralArraysWithoutConvertingStringsOrNulls() {
        var text = types.createSqlType(SqlTypeName.VARCHAR);
        var array = rex.makeCall(ARRAY_VALUE_CONSTRUCTOR, rex.makeDynamicParam(text, 1),
                rex.makeLiteral("fixed"), rex.makeDynamicParam(text, 0));
        var filter = new BoundFilter(null, new Object[]{null, "a'b"});
        assertTrue(BoundFilter.isValue(array));
        assertEquals(Arrays.asList("a'b", "fixed", null), filter.value(array));
        assertNull(filter.value(rex.makeNullLiteral(text)));
        assertEquals(false, filter.value(rex.makeLiteral(false)));
    }

    @Test
    void preservesBoundArraysButRejectsDocumentFieldsAsValues() {
        var text = types.createSqlType(SqlTypeName.VARCHAR);
        var items = List.of("a", "b");
        var filter = new BoundFilter(null, new Object[]{items});
        assertSame(items, filter.value(rex.makeDynamicParam(types.createArrayType(text, -1), 0)));
        var field = rex.makeInputRef(text, 0);
        var array = rex.makeCall(ARRAY_VALUE_CONSTRUCTOR, rex.makeLiteral("fixed"), field);
        assertFalse(BoundFilter.isValue(field));
        assertFalse(BoundFilter.isValue(array));
        assertThrows(IllegalArgumentException.class, () -> filter.value(array));
    }
}
