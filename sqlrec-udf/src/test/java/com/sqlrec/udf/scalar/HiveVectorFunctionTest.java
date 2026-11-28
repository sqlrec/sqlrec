package com.sqlrec.udf.scalar;

import org.apache.hadoop.hive.ql.exec.UDFArgumentLengthException;
import org.apache.hadoop.hive.ql.exec.UDFArgumentTypeException;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.udf.generic.GenericUDF;
import org.apache.hadoop.hive.serde2.io.DoubleWritable;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspectorFactory;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorFactory;
import org.apache.hadoop.io.IntWritable;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class HiveVectorFunctionTest {
    private final ObjectInspector ints = ObjectInspectorFactory.getStandardListObjectInspector(
            PrimitiveObjectInspectorFactory.writableIntObjectInspector);
    private final ObjectInspector doubles = ObjectInspectorFactory.getStandardListObjectInspector(
            PrimitiveObjectInspectorFactory.writableDoubleObjectInspector);
    private final ObjectInspector scalar = PrimitiveObjectInspectorFactory.writableIntObjectInspector;

    @Test
    void innerProductReadsBothWritableListsAndPropagatesNullInputs() throws Exception {
        var function = new IpFunction();
        assertSame(PrimitiveObjectInspectorFactory.javaDoubleObjectInspector,
                function.initialize(new ObjectInspector[]{ints, doubles}));
        var left = List.of(new IntWritable(2), new IntWritable(4));
        var right = List.of(new DoubleWritable(0.5), new DoubleWritable(1.5));
        assertEquals(7.0, evaluate(function, left, right));
        assertNull(evaluate(function, null, right));
        assertNull(evaluate(function, left, null));
        assertThrows(HiveException.class, () -> evaluate(function, left, right.subList(0, 1)));
    }

    @Test
    void normalizationReturnsJavaDoublesAndReportsInvalidElementsThroughHive() throws Exception {
        var function = new L2NormFunction();
        var output = ObjectInspectorFactory.getStandardListObjectInspector(
                PrimitiveObjectInspectorFactory.javaDoubleObjectInspector);
        assertSame(output, function.initialize(new ObjectInspector[]{ints}));
        assertEquals(List.of(0.6, 0.8), evaluate(function, List.of(new IntWritable(3), new IntWritable(4))));
        assertNull(evaluate(function, (Object) null));
        assertThrows(HiveException.class, () -> evaluate(function, Arrays.asList(new IntWritable(1), null)));
    }

    @Test
    void rejectsWrongArityAndScalarArgumentsDuringHiveInitialization() {
        var innerProduct = new IpFunction();
        assertThrows(UDFArgumentLengthException.class,
                () -> innerProduct.initialize(new ObjectInspector[]{ints}));
        assertThrows(UDFArgumentTypeException.class,
                () -> innerProduct.initialize(new ObjectInspector[]{scalar, doubles}));
        assertThrows(UDFArgumentTypeException.class,
                () -> innerProduct.initialize(new ObjectInspector[]{ints, scalar}));

        var normalize = new L2NormFunction();
        assertThrows(UDFArgumentLengthException.class,
                () -> normalize.initialize(new ObjectInspector[]{ints, ints}));
        assertThrows(UDFArgumentTypeException.class,
                () -> normalize.initialize(new ObjectInspector[]{scalar}));
    }

    private static Object evaluate(GenericUDF function, Object... values) throws HiveException {
        return function.evaluate(Arrays.stream(values)
                .map(GenericUDF.DeferredJavaObject::new)
                .toArray(GenericUDF.DeferredObject[]::new));
    }
}
